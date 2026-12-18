/* Energy Pipeline Radar: reads the gold exports in data/ and renders the page. No build step. */
(function () {
  "use strict";

  const DATA = "data/";
  const nf = (v, d = 0) => (v == null || isNaN(v) ? "–" : Number(v).toLocaleString("de-AT", { minimumFractionDigits: d, maximumFractionDigits: d }));
  const gw = (mw) => nf(mw / 1000, 1) + " GW";
  const esc = (s) => String(s == null ? "" : s).replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
  const $ = (id) => document.getElementById(id);

  async function load(name) {
    try {
      const r = await fetch(DATA + name, { cache: "no-cache" });
      return r.ok ? await r.json() : null;
    } catch (e) {
      return null;
    }
  }

  const TECH_GROUPS = { all: null, wind: ["wind", "wind_offshore"], solar: ["solar"], storage: ["storage", "storage_pumped"] };
  const TECH_LABEL = { all: "Alle", wind: "Wind", solar: "PV", storage: "Speicher" };
  const TECH_NAME = { wind: "Wind", wind_offshore: "Wind offshore", solar: "PV", storage: "Batteriespeicher", storage_pumped: "Pumpspeicher", hydro: "Wasserkraft" };
  const COUNTRIES = [
    { key: "DE", name: "Deutschland", source: "Marktstammdatenregister, Anlagen", unit: "Anlagen",
      stages: [["permitted", "Genehmigt, noch nicht in Betrieb"], ["operating", "In Betrieb"]],
      note: "Anlagen ab Mindestgröße. Kleine Dachanlagen und Heimspeicher sind nicht enthalten." },
    { key: "AT", name: "Österreich", source: "UVP-Datenbank, Großprojekte", unit: "Projekte",
      stages: [["permitting", "In Genehmigung"], ["permitted", "UVP-genehmigt, letzte 3 Jahre"]],
      note: "Nur Projekte mit UVP-Pflicht. Batteriespeicher und kleinere Projekte brauchen meist keine UVP." },
    { key: "IT", name: "Italien", source: "Terna, Netzanschlussanträge", unit: "Anträge",
      stages: [["requested", "Anschluss beantragt"], ["grid_review", "Netzprüfung"], ["grid_approved", "Netz-Zustimmung"], ["grid_contract", "Anschlussvertrag"]],
      note: "Anträge, keine Baugenehmigungen. Italien hat heute rund 130 GW Kraftwerksleistung installiert." },
  ];
  const isPipeline = (stage) => stage !== "operating";

  function sum(rows, pred) {
    let mw = 0, n = 0;
    rows.forEach((r) => { if (pred(r)) { mw += Number(r.mw) || 0; n += Number(r.projects) || 0; } });
    return { mw, n };
  }

  // ---------- hero ----------
  function renderKpis(stages) {
    const de = (s) => sum(stages, (r) => r.country === "DE" && r.stage === s);
    const deOp = de("operating"), dePerm = de("permitted");
    const deWind = sum(stages, (r) => r.country === "DE" && r.stage === "permitted" && r.technology.startsWith("wind"));
    const at = sum(stages, (r) => r.country === "AT" && isPipeline(r.stage));
    const atWind = sum(stages, (r) => r.country === "AT" && isPipeline(r.stage) && r.technology.startsWith("wind"));
    const it = sum(stages, (r) => r.country === "IT");
    const itBat = sum(stages, (r) => r.country === "IT" && r.technology === "storage");
    const kpis = [
      ["DE · in Betrieb", gw(deOp.mw), "Wind, PV und Speicher aus dem MaStR"],
      ["DE · genehmigt, noch nicht gebaut", gw(dePerm.mw), "Davon " + gw(deWind.mw) + " Wind"],
      ["AT · UVP-Pipeline", gw(at.mw), nf(at.n) + " Großprojekte, " + nf((atWind.mw / Math.max(at.mw, 1)) * 100) + " % davon Wind"],
      ["IT · Netzanschlussanträge", gw(it.mw), nf((itBat.mw / Math.max(it.mw, 1)) * 100) + " % davon Batteriespeicher"],
    ];
    $("kpis").innerHTML = kpis.map(([l, v, n]) => `<div class="kpi"><span class="k-label">${esc(l)}</span><span class="k-value">${esc(v)}</span><span class="k-note">${esc(n)}</span></div>`).join("");
  }

  // ---------- pipeline cards ----------
  let tech = "all";
  function renderPills(stages) {
    $("tech-pills").innerHTML = Object.keys(TECH_GROUPS).map((k) => `<button type="button" data-tech="${k}" aria-pressed="${k === tech}">${TECH_LABEL[k]}</button>`).join("");
    $("tech-pills").querySelectorAll("button").forEach((b) => b.addEventListener("click", () => { tech = b.dataset.tech; renderPills(stages); renderCards(stages); }));
  }
  function renderCards(stages) {
    const pick = TECH_GROUPS[tech];
    $("country-cards").innerHTML = COUNTRIES.map((c) => {
      const rows = c.stages.map(([s, label]) => ({ label, ...sum(stages, (r) => r.country === c.key && r.stage === s && (!pick || pick.includes(r.technology))) }))
        .filter((r) => r.mw > 0);
      const max = Math.max(1, ...rows.map((r) => r.mw));
      const body = rows.length
        ? rows.map((r) => `<div><div class="row-head"><span>${esc(r.label)}</span><b>${gw(r.mw)}</b></div><div class="bar"><i style="width:${Math.max(2, Math.round((r.mw / max) * 100))}%"></i></div><span class="small">${nf(r.n)} ${c.unit}</span></div>`).join("")
        : `<p class="empty">Für diese Auswahl liegen in dieser Quelle keine Daten vor.</p>`;
      return `<article class="card"><div><h3>${c.name}</h3><span class="src">${c.source}</span></div>${body}<p class="note">${c.note}</p></article>`;
    }).join("");
  }

  // ---------- regions ----------
  const METRICS = {
    pipeline_mw: { label: "Pipeline in MW", fmt: (v) => nf(v) + " MW", help: "Leistung in allen Stufen vor dem Betrieb: genehmigt (DE, AT) bzw. Netzanschlussanträge (IT)." },
    pipeline_storage_mw: { label: "Speicher-Pipeline in MW", fmt: (v) => nf(v) + " MW", help: "Batterie- und Pumpspeicher in allen Stufen vor dem Betrieb." },
    natura_share: { label: "Anteil Natura-2000-Fläche", fmt: (v) => nf(v * 100, 1) + " %", help: "Landfläche der Natura-2000-Gebiete im Verhältnis zur Regionsfläche. Gebiete können sich überlappen, der Wert ist eine Obergrenze." },
    substations_110kv: { label: "Umspannwerke ab 110 kV", fmt: (v) => nf(v), help: "Umspannwerke mit Spannungsangabe in OpenStreetMap, höchste Spannung ab 110 kV." },
    pipeline_mw_per_substation: { label: "Pipeline-MW je Umspannwerk", fmt: (v) => nf(v, 1) + " MW", help: "Pipeline-MW geteilt durch Umspannwerke ab 110 kV. Ein grober Hinweis, wo das Netz knapp werden kann." },
  };
  const RAMP = ["#E3F1F2", "#B4DBDE", "#7CBEC4", "#3F99A4", "#00677F"];

  function breaks(values) {
    const v = values.filter((x) => x != null && !isNaN(x)).sort((a, b) => a - b);
    if (!v.length) return [];
    return [0.2, 0.4, 0.6, 0.8].map((q) => v[Math.min(v.length - 1, Math.floor(q * v.length))]);
  }
  const colour = (v, b) => (v == null || isNaN(v) ? "#F3F6F7" : RAMP[b.filter((x) => v > x).length]);

  function renderRegions(ctx, geo, stages) {
    const area = $("map-area");
    if (!ctx || !geo || !window.L) {
      $("metric-wrap").hidden = true;
      const byRegion = {};
      stages.filter((r) => r.region && isPipeline(r.stage)).forEach((r) => { const k = r.country + "|" + r.region; byRegion[k] = (byRegion[k] || 0) + Number(r.mw); });
      const top = Object.entries(byRegion).sort((a, b) => b[1] - a[1]).slice(0, 15);
      if (!top.length) {
        area.innerHTML = `<p class="empty">Die Regionsdaten (Karte, Schutzgebiete, Umspannwerke) werden mit dem nächsten Datenexport ergänzt.</p>`;
        return;
      }
      const max = top[0][1];
      area.innerHTML = `<div class="card"><h3>Regionen mit der größten Pipeline</h3>${top.map(([k, mw]) => { const [cc, name] = k.split("|"); return `<div><div class="row-head"><span>${esc(name)} (${cc})</span><b>${gw(mw)}</b></div><div class="bar"><i style="width:${Math.round((mw / max) * 100)}%"></i></div></div>`; }).join("")}<p class="note">Die Karte mit Schutzgebieten und Umspannwerken folgt mit dem nächsten Datenexport.</p></div>`;
      return;
    }
    const byKey = {};
    ctx.forEach((r) => { byKey[r.region_key] = r; });
    const sel = $("metric");
    sel.innerHTML = Object.entries(METRICS).map(([k, m]) => `<option value="${k}">${m.label}</option>`).join("");
    area.innerHTML = `<div class="map-wrap"><div id="map" role="img" aria-label="Karte der Regionen in Österreich, Deutschland und Italien"></div><div class="map-side"><div class="scale" id="scale"></div><p class="small" id="metric-help"></p><div class="region-info" id="region-info"><p class="small" style="margin:0">Region anklicken für Details.</p></div></div></div>`;
    const map = L.map("map", { zoomSnap: 0.25, attributionControl: true, scrollWheelZoom: false });
    map.attributionControl.setPrefix(false).addAttribution("Grenzen: © EuroGeographics · Umspannwerke: © OpenStreetMap contributors · Natura 2000: EEA");
    let layer;
    function info(p) {
      const r = byKey[p.region_key] || {};
      $("region-info").innerHTML = `<h3>${esc(p.name)}</h3><dl>${Object.entries(METRICS).map(([k, m]) => `<dt>${m.label}</dt><dd>${r[k] == null ? "–" : m.fmt(r[k])}</dd>`).join("")}<dt>In Betrieb (DE)</dt><dd>${r.operating_mw ? nf(r.operating_mw) + " MW" : "–"}</dd><dt>Natura-2000-Gebiete</dt><dd>${nf(r.natura_sites)}</dd></dl>`;
    }
    function draw() {
      const key = sel.value, m = METRICS[key];
      const b = breaks(ctx.map((r) => r[key]));
      if (layer) map.removeLayer(layer);
      layer = L.geoJSON(geo, {
        style: (f) => ({ color: "#ffffff", weight: 1, fillOpacity: 0.95, fillColor: colour((byKey[f.properties.region_key] || {})[key], b) }),
        onEachFeature: (f, l) => {
          const v = (byKey[f.properties.region_key] || {})[key];
          l.bindTooltip(`<b>${esc(f.properties.name)}</b><br>${v == null ? "keine Daten" : m.fmt(v)}`, { sticky: true });
          l.on("click", () => info(f.properties));
          l.on("mouseover", () => l.setStyle({ weight: 2.5, color: "#00333F" }));
          l.on("mouseout", () => layer.resetStyle(l));
        },
      }).addTo(map);
      const edges = [null, ...b];
      $("scale").innerHTML = `<b>${m.label}</b>` + RAMP.map((c, i) => `<div><i style="background:${c}"></i>${i === 0 ? "bis " + m.fmt(b[0]) : i === RAMP.length - 1 ? "über " + m.fmt(b[b.length - 1]) : m.fmt(edges[i]) + " bis " + m.fmt(b[i])}</div>`).join("") + `<div><i style="background:#F3F6F7;border-color:#DCE3E5"></i>keine Daten</div>`;
      $("metric-help").textContent = m.help;
    }
    sel.addEventListener("change", draw);
    draw();
    map.fitBounds(layer.getBounds(), { padding: [10, 10] });
  }

  // ---------- storage ----------
  function renderStorage(stages, spreads) {
    const deOp = sum(stages, (r) => r.country === "DE" && r.stage === "operating" && r.technology === "storage").mw;
    const dePerm = sum(stages, (r) => r.country === "DE" && r.stage === "permitted" && r.technology === "storage").mw;
    const itAll = sum(stages, (r) => r.country === "IT" && r.technology.startsWith("storage")).mw;
    const itContract = sum(stages, (r) => r.country === "IT" && r.stage === "grid_contract" && r.technology.startsWith("storage")).mw;
    const tiles = [
      ["Deutschland", deOp ? nf(dePerm / deOp, 1) + " ×" : "–", `So viel Batterieleistung ist genehmigt (${gw(dePerm)}) wie heute läuft (${gw(deOp)}).`],
      ["Italien", gw(itAll), `Speicher-Anträge bei Terna, davon ${gw(itContract)} mit Anschlussvertrag.`],
      ["Österreich", null, "Batteriespeicher brauchen meist keine UVP, ein öffentliches Register fehlt."],
    ];
    $("storage-tiles").innerHTML = tiles.map(([h, v, p]) => `<div class="tile"><div class="t-head">${h}</div><div class="t-value${v ? "" : " na"}">${v || "keine Daten"}</div><p>${esc(p)}</p></div>`).join("");

    const open = (spreads || []).filter((r) => /CC BY/i.test(r.license_info || ""));
    if (!open.length) {
      $("prices").innerHTML = `<div class="price-box"><h3>Preisspreads</h3><p class="empty">Tägliche Preisspreads je Preiszone folgen mit dem nächsten Datenexport.</p></div>`;
      return;
    }
    const zones = [...new Set(open.map((r) => r.zone))].sort();
    const hidden = [...new Set((spreads || []).filter((r) => !/CC BY/i.test(r.license_info || "")).map((r) => r.zone))];
    $("prices").innerHTML = `<div class="price-box"><div class="block-head" style="margin-bottom:0"><div><h3>Batterie-Marge nach Monat</h3><p class="small">Indikative Marge einer 1-MW/2-MWh-Batterie aus Day-Ahead-Preisen, in € je MW und Monat.</p></div><label class="select">Preiszone<select id="zone">${zones.map((z) => `<option>${z}</option>`).join("")}</select></label></div><div id="zone-chart"></div>${hidden.length ? `<p class="small">Nicht gezeigt, weil die Preise dieser Zonen nur intern genutzt werden dürfen: ${hidden.map(esc).join(", ")}.</p>` : ""}<p class="small">Preise: Energy-Charts (Fraunhofer ISE), CC BY 4.0.</p></div>`;
    function draw() {
      const z = $("zone").value;
      const rows = open.filter((r) => r.zone === z).sort((a, b) => a.month.localeCompare(b.month)).slice(-12);
      const max = Math.max(1, ...rows.map((r) => r.battery_2h_eur_per_mw || 0));
      $("zone-chart").innerHTML = `<div class="chart" style="--n:${rows.length}" role="img" aria-label="Batterie-Marge je Monat in ${esc(z)}">${rows.map((r) => `<div title="${r.month}: ${nf(r.battery_2h_eur_per_mw)} €/MW" style="height:${Math.round(((r.battery_2h_eur_per_mw || 0) / max) * 100)}%"></div>`).join("")}</div><div class="chart-x" style="--n:${rows.length}">${rows.map((r) => `<span>${r.month.slice(5)}/${r.month.slice(2, 4)}</span>`).join("")}</div><div class="scroll" style="margin-top:16px"><table class="t"><thead><tr><th scope="col">Monat</th><th scope="col" class="num">Ø Preis €/MWh</th><th scope="col" class="num">Ø Tagesspread €/MWh</th><th scope="col" class="num">Negative Stunden</th><th scope="col" class="num">Marge €/MW</th></tr></thead><tbody>${rows.slice().reverse().map((r) => `<tr><th scope="row">${r.month}</th><td class="num">${nf(r.avg_price_eur_mwh, 1)}</td><td class="num">${nf(r.avg_daily_spread_eur_mwh, 1)}</td><td class="num">${nf(r.negative_hours)}</td><td class="num">${nf(r.battery_2h_eur_per_mw)}</td></tr>`).join("")}</tbody></table></div>`;
    }
    $("zone").addEventListener("change", draw);
    draw();
  }

  // ---------- developers ----------
  function renderDevelopers(devs, atProjects) {
    const area = $("developers");
    if (!devs || !devs.length) {
      area.innerHTML = `<p class="empty">Die Liste der aktivsten Entwickler folgt mit dem nächsten Datenexport. Projektgesellschaften werden später über das LEI-Register (GLEIF) ihren Konzernen zugeordnet.</p>`;
      return;
    }
    const by = {};
    devs.forEach((d) => {
      const k = d.company_name;
      by[k] = by[k] || { name: k, mw: 0, units: 0, tech: {} };
      by[k].mw += Number(d.mw) || 0;
      by[k].units += Number(d.units) || 0;
      by[k].tech[d.technology] = (by[k].tech[d.technology] || 0) + (Number(d.mw) || 0);
    });
    const top = Object.values(by).sort((a, b) => b.mw - a.mw).slice(0, 15);
    area.innerHTML = `<div class="scroll"><table class="t"><thead><tr><th scope="col">Unternehmen</th><th scope="col">Technologien</th><th scope="col" class="num">Anlagen</th><th scope="col" class="num">MW genehmigt</th></tr></thead><tbody>${top.map((d) => `<tr><th scope="row">${esc(d.name)}</th><td>${Object.entries(d.tech).sort((a, b) => b[1] - a[1]).map(([t]) => TECH_NAME[t] || t).join(", ")}</td><td class="num">${nf(d.units)}</td><td class="num">${nf(d.mw)}</td></tr>`).join("")}</tbody></table></div><p class="small">Deutschland, Betreiber laut MaStR mit Anlagen in Planung, nur Unternehmen. Noch ohne Konzernzuordnung, eine Projektgesellschaft zählt einzeln. Italien veröffentlicht keine Firmen.</p>`;
  }

  // ---------- start ----------
  (async function main() {
    const [stages, meta, ctx, geo, spreads, devs] = await Promise.all([
      load("gold_pipeline_stages.json"), load("meta.json"), load("gold_region_context.json"),
      load("regions.geojson"), load("gold_price_spreads.json"), load("gold_developers.json"),
    ]);
    if (!stages) {
      document.querySelector("main").innerHTML = `<div class="wrap block"><p class="empty">Daten konnten nicht geladen werden. Die Seite muss über einen Webserver laufen (siehe website/README.md).</p></div>`;
      return;
    }
    if (meta && meta.as_of) $("asof").textContent = "Stand " + new Date(meta.as_of).toLocaleDateString("de-AT", { month: "long", year: "numeric" });
    renderKpis(stages);
    renderPills(stages);
    renderCards(stages);
    renderRegions(ctx, geo, stages);
    renderStorage(stages, spreads);
    renderDevelopers(devs);
    if (spreads) $("sources").textContent += " · Energy-Charts (Fraunhofer ISE)";
    if (ctx) $("sources").textContent += " · Natura 2000 (EEA) · OpenStreetMap · GISCO NUTS (Eurostat)";
  })();
})();
