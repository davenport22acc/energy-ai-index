# Databricks notebook source
# MAGIC %md
# MAGIC # 00 Run all: every notebook in order, all countries and context layers up to gold
# MAGIC
# MAGIC One click: **Run all**. Runs 01 to 12 one after the other and stops at the first error.
# MAGIC
# MAGIC - DE: 01 Bronze, 02 Silver, 03 Gold (MaStR, full data)
# MAGIC - IT: 04 Bronze (Terna)
# MAGIC - AT: 05 Bronze (UVP database)
# MAGIC - AT and IT: 06 Silver
# MAGIC - all three countries: 07 Gold
# MAGIC - context: 08 Bronze (Natura 2000, substations, regions, OSM plants), 09 Bronze (prices), 10 Silver, 11 Gold
# MAGIC - map: 12 Gold, every plant and project as a point
# MAGIC
# MAGIC If a MaStR export zip already sits in the files volume, the newest one is reused, so the one-hour download is skipped.
# MAGIC Databricks only. In Fabric, run the notebooks one by one.

# COMMAND ----------

# PARAMETERS
SKIP_DE = False   # True = skip 01 to 03 (MaStR already loaded in full)
ONLY_CONTEXT = False  # True = run only 08 to 12 (context layers, prices, map points)

# COMMAND ----------

import glob
import os
import re
import time

catalog = spark.sql("SELECT current_catalog()").first()[0]  # noqa: F821
raw_dir = f"/Volumes/{catalog}/epr/files/raw/mastr"
zips = sorted(glob.glob(f"{raw_dir}/Gesamtdatenexport_*.zip")) if os.path.isdir(raw_dir) else []
dates = [re.search(r"_(\d{8})\.zip$", z).group(1) for z in zips if re.search(r"_(\d{8})\.zip$", z)]
mastr_date = dates[-1] if dates else ""
print("MaStR export in volume:", mastr_date or "none, 01 will download the newest one")

steps = [
    ("01_bronze_mastr", {"LOAD_DATE": mastr_date, "MAX_FILES_PER_TABLE": "0"}),
    ("02_silver_units", {"LOAD_DATE": mastr_date}),
    ("03_gold_pipeline", {}),
    ("04_bronze_it_terna", {}),
    ("05_bronze_at_uvp", {}),
    ("06_silver_at_it", {}),
    ("07_gold_countries", {}),
    ("08_bronze_context", {}),
    ("09_bronze_prices", {}),
    ("10_silver_context", {}),
    ("11_gold_context", {}),
    ("12_gold_map_points", {}),
]
if ONLY_CONTEXT:
    steps = steps[7:]
elif SKIP_DE:
    steps = steps[3:]

CORE = {"01_bronze_mastr", "02_silver_units", "03_gold_pipeline", "04_bronze_it_terna", "05_bronze_at_uvp", "06_silver_at_it", "07_gold_countries"}
failed = []
for name, args in steps:
    start = time.time()
    print(f"Start {name} {args or ''}")
    try:
        dbutils.notebook.run(f"./{name}", 0, args)  # noqa: F821 (0 = no timeout)
        print(f"Done  {name} in {(time.time() - start) / 60:.1f} min")
    except Exception as exc:  # noqa: BLE001
        msg = str(exc).strip().splitlines()
        failed.append((name, " ".join(msg[-3:])[:600]))
        print(f"FAILED {name} after {(time.time() - start) / 60:.1f} min")
        if name in CORE:
            break  # later notebooks need this one

print()
if failed:
    print("Notebooks that failed:")
    for name, msg in failed:
        print(f"  {name}: {msg}")
else:
    print("All notebooks ran.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Result

# COMMAND ----------

display(spark.sql(  # noqa: F821
    "SELECT country, stage, ROUND(SUM(mw)) AS mw, SUM(projects) AS projects "
    "FROM epr.gold_pipeline_stages GROUP BY country, stage ORDER BY country, stage"
))
