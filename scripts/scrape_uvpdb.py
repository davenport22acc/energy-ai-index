"""Read the energy projects of the Austrian UVP database (Umweltbundesamt) into one JSON file.

The database is an Eclipse RAP web app without a data API, so a headless browser clicks through it:
filter "Energiewirtschaft", show 250 rows per page, open every project and read its fields.
Runs monthly in GitHub Actions (.github/workflows/uvpdb.yml); the result lands in data/raw/at_uvpdb/.

Usage:  python scripts/scrape_uvpdb.py OUT_DIR [--max N]
Source: Umweltbundesamt, UVP-Datenbank (https://secure.umweltbundesamt.at/uvpdb/public).
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from datetime import datetime, timezone

from playwright.sync_api import sync_playwright

URL = "https://secure.umweltbundesamt.at/uvpdb/public"
# The RAP app only renders for browsers it recognises, so the project tag is appended to a normal Chrome identifier.
UA = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/129.0.0.0 Safari/537.36 "
    "accilium-energy-pipeline-radar/0.3 (research)"
)
TYPE = "Energiewirtschaft"
LABELS = [
    "Titel", "Art", "Größe/Umfang", "Kapazität/Leistung", "Bundesländer", "Standortgemeinden", "Rechtsgrundlage",
    "Vorhabenstyp", "Verfahrenstyp", "Verfahrensstatus", "Verfahrensschritt", "Projektwerber",
]
# Fields kept from the detail page. Only the first line of "Projektwerber" (the company name) is kept, no addresses.
FIELDS = {
    "Titel": "title", "Art": "kind", "Größe/Umfang": "size", "Kapazität/Leistung": "capacity", "Bundesländer": "states",
    "Standortgemeinden": "municipalities", "Rechtsgrundlage": "legal_basis", "Vorhabenstyp": "project_type",
    "Verfahrenstyp": "procedure_type", "Verfahrensstatus": "procedure_status", "Verfahrensschritt": "procedure_step",
    "Projektwerber": "applicant",
}

# Reads label/value pairs by position: each value sits right of its label, between this label and the next one.
READ_DETAIL_JS = """(labels) => {
  const els = [...document.querySelectorAll('div,input,textarea')];
  const leaf = (e) => e.children.length === 0;
  const found = labels.map(l => [l, els.find(e => leaf(e) && e.textContent.trim() === l)]).filter(x => x[1]);
  found.sort((a, b) => a[1].getBoundingClientRect().top - b[1].getBoundingClientRect().top);
  const out = {};
  found.forEach(([l, lab], i) => {
    const r = lab.getBoundingClientRect();
    const next = i + 1 < found.length ? found[i + 1][1].getBoundingClientRect().top : r.bottom + 30;
    const vals = [];
    for (const e of els) {
      const b = e.getBoundingClientRect();
      if (b.left <= r.right || b.width < 40 || b.top < r.top - 4 || b.top >= next - 2) continue;
      const v = (e.tagName === 'INPUT' || e.tagName === 'TEXTAREA') ? e.value : (leaf(e) ? e.textContent : '');
      if (v && v.trim() && !vals.includes(v.trim())) vals.push(v.trim());
    }
    out[l] = vals;
  });
  return out;
}"""

# The result rows of the grid: a row has ten cells, the last one holds the project type.
ROWS_JS = """(type) => {
  return [...document.querySelectorAll('div')]
    .filter(d => d.children.length === 10 && d.children[9].textContent.trim() === type)
    .map(d => ({ title: d.children[3].textContent.trim(), legal_basis: d.children[5].textContent.trim(),
                 procedure_step: d.children[7].textContent.trim() }));
}"""

CLICK_ROW_JS = """([type, i]) => {
  const rows = [...document.querySelectorAll('div')]
    .filter(d => d.children.length === 10 && d.children[9].textContent.trim() === type);
  const cell = rows[i].children[1];
  cell.scrollIntoView({ block: 'center' });
  const b = cell.getBoundingClientRect();
  return [b.left + b.width / 2, b.top + b.height / 2];
}"""


# No persons: the applicant is kept only when it reads like an organisation. Experts, ombudsmen and addresses
# on the detail page are never stored.
ORG = re.compile(
    r"\b(GmbH|Ges\.?m\.?b\.?H|AG|KG|OG|SE|eGen|e\.?U\.?|Ltd|S\.?r\.?l|Genossenschaft|Gemeinde|Stadt|Marktgemeinde|Land |Verband|"
    r"Energie|Wind|Solar|Kraftwerk|Netz|Holding|Verwaltung|Republik|Bund|ÖBB|Verbund|EVN|Wien)\b",
    re.I,
)


def company_or_blank(name: str) -> str:
    return name if name and ORG.search(name) else ""


def section(text: str, start: str, end: str) -> str:
    i = text.find(start)
    if i < 0:
        return ""
    j = text.find(end, i + len(start))
    return text[i + len(start): j if j > 0 else None].strip()


class Blocked(RuntimeError):
    pass


def wait_text(page, text, timeout=30000):
    page.wait_for_function("(t) => document.body.innerText.includes(t)", arg=text, timeout=timeout)


def leaf_click(page, text, exact=True):
    """Click the visible leaf element with this text (RAP renders text in plain divs and inputs)."""
    box = page.evaluate(
        """([t, exact]) => {
          const els = [...document.querySelectorAll('div,input')].filter(e => {
            const s = (e.value !== undefined && e.tagName === 'INPUT') ? e.value : (e.children.length ? '' : e.textContent);
            return s && (exact ? s.trim() === t : s.trim().startsWith(t)) && e.getBoundingClientRect().width > 0;
          });
          if (!els.length) return null;
          els[0].scrollIntoView({ block: 'center' });
          const b = els[0].getBoundingClientRect();
          return [b.left + b.width / 2, b.top + b.height / 2];
        }""",
        [text, exact],
    )
    if not box:
        raise RuntimeError(f"Element not found: {text}")
    page.mouse.click(*box)


def set_page_size(page, size="250"):
    box = page.evaluate(
        """() => {
          const l = [...document.querySelectorAll('div')].find(e => e.children.length === 0 && e.textContent.trim().startsWith('Anzahl der Datensätze pro Seite'));
          const b = l.getBoundingClientRect();
          return [b.right + 45, b.top + b.height / 2];
        }"""
    )
    page.mouse.click(*box)
    time.sleep(0.8)
    leaf_click(page, size)


def scrape(max_projects: int | None):
    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport={"width": 1400, "height": 1000}, user_agent=UA)
        page.on("requestfailed", lambda r: print("REQUEST FAILED:", r.url[:120], r.failure, flush=True))
        page.on("response", lambda r: r.status >= 300 and print("HTTP", r.status, r.url[:120], flush=True))
        for attempt in range(4):
            page.goto(URL, wait_until="networkidle")
            try:
                wait_text(page, "Datensätze", timeout=45000)
                break
            except Exception:
                print(f"Search page did not load (attempt {attempt + 1}), waiting before the next try", flush=True)
                time.sleep(120 * (attempt + 1))
        else:
            browser.close()
            raise Blocked("The UVP database did not answer (HTTP 429 or empty page).")
        leaf_click(page, f"{TYPE} (", exact=False)
        wait_text(page, "gefilterte")
        set_page_size(page)
        time.sleep(2)

        listed, projects = [], []
        page_no = 1
        while True:
            rows = page.evaluate(ROWS_JS, TYPE)
            print(f"Page {page_no}: {len(rows)} rows", flush=True)
            for i, row in enumerate(rows):
                if max_projects and len(projects) >= max_projects:
                    break
                page.mouse.click(*page.evaluate(CLICK_ROW_JS, [TYPE, i]))
                wait_text(page, "Kapazität/Leistung")
                time.sleep(0.8)
                raw = page.evaluate(READ_DETAIL_JS, LABELS)
                text = page.evaluate("() => document.body.innerText")
                item = {FIELDS[k]: v for k, v in raw.items()}
                item = {k: (v[0] if k == "applicant" and v else "; ".join(v)) for k, v in item.items()}
                item["applicant"] = company_or_blank(item.get("applicant", ""))
                item["list_title"], item["list_legal_basis"], item["list_step"] = row["title"], row["legal_basis"], row["procedure_step"]
                item["filing_dates"] = re.findall(r"\d{4}-\d{2}-\d{2}", section(text, "Antrag UVE", "Gutachten"))
                item["decision_text"] = section(text, "\nEntscheidung\n", "Rechtsmittelverfahren")[:2000]
                projects.append(item)
                leaf_click(page, "Zurück zur Suche")
                wait_text(page, "gefilterte")
                time.sleep(0.5)
            listed += rows
            if max_projects and len(projects) >= max_projects:
                break
            more = page.evaluate("() => document.body.innerText.includes('Nächste')") and len(rows) == 250
            if not more:
                break
            leaf_click(page, "Nächste")
            page_no += 1
            time.sleep(2)
        browser.close()
    return projects


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("out_dir")
    ap.add_argument("--max", type=int, default=0, help="stop after N projects (test runs)")
    args = ap.parse_args()
    started = datetime.now(timezone.utc)
    try:
        projects = scrape(args.max or None)
    except Blocked as exc:
        # The running procedures are optional for the pipeline: warn and keep the last snapshot.
        print(f"WARNING: {exc} No snapshot written, the previous one stays.")
        return
    if not projects:
        sys.exit("No projects read: the page layout may have changed.")
    os.makedirs(args.out_dir, exist_ok=True)
    doc = {
        "source": "Umweltbundesamt, UVP-Datenbank",
        "url": URL,
        "filter": {"Vorhabenstyp": TYPE},
        "scraped_at": started.isoformat(timespec="seconds"),
        "count": len(projects),
        "projects": projects,
    }
    stamp = started.strftime("%Y%m%d")
    for name in (f"uvpdb_{stamp}.json", "latest.json"):
        with open(os.path.join(args.out_dir, name), "w", encoding="utf-8") as f:
            json.dump(doc, f, ensure_ascii=False, indent=1)
    print(f"{len(projects)} projects written to {args.out_dir}")


if __name__ == "__main__":
    main()
