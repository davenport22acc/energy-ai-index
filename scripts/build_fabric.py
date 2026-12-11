"""Generate Fabric notebooks from the Databricks source notebooks.

Source of truth: notebooks/*.py in Databricks source format
  - header line `# Databricks notebook source`
  - cells separated by `# COMMAND ----------`
  - markdown cells as `# MAGIC %md` lines
  - the parameters cell starts with the line `# PARAMETERS`
  - other magic cells (e.g. `# MAGIC %pip install lxml`) are Databricks-only and skipped for Fabric

Output: fabric/<name>.Notebook/notebook-content.py + .platform (logicalId kept stable).

Usage:
  python scripts/build_fabric.py           # write
  python scripts/build_fabric.py --check   # exit 1 if fabric/ is out of date (CI)
"""
from __future__ import annotations

import json
import sys
import uuid
from pathlib import Path

SRC = Path("notebooks")
OUT = Path("fabric")
SEP = "# COMMAND ----------"
STAR = " ********************"
META_NB = """# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }"""
META_CELL = """# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }"""

DESCRIPTIONS = {
    "01_bronze_mastr": "MaStR export to bronze Delta tables, 1:1, all columns as string, one partition per load_date",
    "02_silver_units": "Bronze to silver: decoded, typed units across technologies, SCD2 history, operators, permits",
    "03_gold_pipeline": "Silver to gold: pipeline by state, project list for the website, monthly status transitions",
}


def parse(text: str) -> list[tuple[str, str]]:
    body = text.split("\n", 1)[1] if text.startswith("# Databricks notebook source") else text
    cells = []
    for raw in body.split(SEP):
        cell = raw.strip("\n")
        if not cell.strip():
            continue
        lines = cell.split("\n")
        if lines[0].startswith("# MAGIC %md"):
            md = [l[len("# MAGIC"):].lstrip(" ") if l.startswith("# MAGIC") else l for l in lines]
            md[0] = md[0][len("%md"):].lstrip(" ")
            cells.append(("markdown", "\n".join(md).strip("\n")))
        elif lines[0].startswith("# MAGIC"):
            cells.append(("magic", cell))
        elif lines[0].strip() == "# PARAMETERS":
            cells.append(("params", "\n".join(lines[1:]).strip("\n")))
        else:
            cells.append(("code", cell))
    return cells


def fabric(cells: list[tuple[str, str]]) -> str:
    out = ["# Fabric notebook source", "", "# METADATA" + STAR, "", META_NB, ""]
    for kind, text in cells:
        if kind == "magic":
            continue
        if kind == "markdown":
            out += ["# MARKDOWN" + STAR, ""] + [("# " + l) if l else "#" for l in text.split("\n")] + [""]
            continue
        head = "# PARAMETERS CELL" if kind == "params" else "# CELL"
        out += [head + STAR, "", text, "", "# METADATA" + STAR, "", META_CELL, ""]
    return "\n".join(out)


def platform(name: str, existing: Path) -> str:
    logical_id = json.loads(existing.read_text())["config"]["logicalId"] if existing.exists() else str(uuid.uuid4())
    return json.dumps({
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json",
        "metadata": {"type": "Notebook", "displayName": name, "description": DESCRIPTIONS.get(name, name)},
        "config": {"version": "2.0", "logicalId": logical_id},
    }, indent=2) + "\n"


def main() -> int:
    check = "--check" in sys.argv
    stale = []
    for src in sorted(SRC.glob("*.py")):
        name = src.stem
        if name.startswith("00_"):  # Databricks-only orchestrator
            continue
        folder = OUT / f"{name}.Notebook"
        targets = {
            folder / "notebook-content.py": fabric(parse(src.read_text(encoding="utf-8"))),
            folder / ".platform": platform(name, folder / ".platform"),
        }
        for path, content in targets.items():
            current = path.read_text(encoding="utf-8") if path.exists() else None
            if current != content:
                stale.append(str(path))
                if not check:
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_text(content, encoding="utf-8")
    if check and stale:
        print("fabric/ is out of date, run: python scripts/build_fabric.py")
        print("\n".join(stale))
        return 1
    print("updated:" if stale else "up to date", *stale)
    return 0


if __name__ == "__main__":
    sys.exit(main())
