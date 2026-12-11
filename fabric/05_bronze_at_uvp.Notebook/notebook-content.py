# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # 05 Bronze: Austria, environmental impact assessments (UVP-Datenbank)
#
# Large wind parks, hydro plants and power lines in Austria need an environmental impact assessment (UVP).
# The Umweltbundesamt publishes them in the UVP database.
#
# | Part | How it is read | Table |
# | --- | --- | --- |
# | **Approved projects** | the two data addresses behind the public map UVP_maps: the project list and one info record per project | `bronze_at_uvp_approved` |
# | **Running procedures** | a monthly browser run on GitHub (`scripts/scrape_uvpdb.py`), committed as JSON to the repo; optional | `bronze_at_uvp_running` |
#
# All fields as text, one partition per `load_date`. `UVP_DIR` points to saved answers (tests).

# PARAMETERS CELL ********************

LOAD_DATE = ""         # YYYYMMDD of this load, empty = today
UVP_DIR = ""           # folder with saved answers (mapsdata.json, info/<v2id>.json, running.json), empty = live
UVP_RUNNING_JSON = ""  # path or URL of the running-procedures snapshot, empty = latest file in the GitHub repo

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# --- shared setup: identical in every notebook (checked in CI) ---
import os
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Where the data lives in Databricks (Unity Catalog).
# CATALOG empty = the workspace default catalog (Azure: usually named like the workspace, Free Edition: "workspace").
CATALOG = ""
SCHEMA = "epr"

IN_FABRIC = os.path.exists("/lakehouse/default")
IN_DATABRICKS = "DATABRICKS_RUNTIME_VERSION" in os.environ
PLATFORM = "fabric" if IN_FABRIC else "databricks" if IN_DATABRICKS else "local"

try:
    spark  # provided by Fabric and Databricks
except NameError:
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    _builder = (
        SparkSession.builder.appName("energy-pipeline-radar")
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "6g"))
        .config("spark.sql.session.timeZone", "UTC")
    )
    spark = configure_spark_with_delta_pip(_builder).getOrCreate()

from delta.tables import DeltaTable

if IN_FABRIC:
    FILES = "/lakehouse/default/Files"  # local file API path of the default lakehouse
    SPARK_FILES = "Files"                # same folder for Spark
elif IN_DATABRICKS:
    CATALOG = CATALOG or spark.sql("SELECT current_catalog()").first()[0]
    if CATALOG in ("hive_metastore", "spark_catalog"):
        raise RuntimeError(
            "Default catalog is the legacy Hive metastore. Set CATALOG in the setup cell to a Unity Catalog "
            "catalog you can write to (Catalog Explorer shows them)."
        )
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.files")
    FILES = SPARK_FILES = f"/Volumes/{CATALOG}/{SCHEMA}/files"  # Unity Catalog volume
else:
    _root = os.path.abspath(os.environ.get("LAKE_ROOT", "lake"))
    FILES = SPARK_FILES = f"{_root}/Files"
    os.makedirs(FILES, exist_ok=True)

print("platform:", PLATFORM, "| catalog:", CATALOG or "-", "| files:", FILES)


def _name(name):
    """Table address: plain name in Fabric, catalog.schema.name in Databricks, a folder locally."""
    if IN_DATABRICKS:
        return f"{CATALOG}.{SCHEMA}.{name}"
    if IN_FABRIC:
        return name
    return f"{_root}/Tables/{name}"


def table_exists(name):
    if PLATFORM == "local":
        return DeltaTable.isDeltaTable(spark, _name(name))
    return spark.catalog.tableExists(_name(name))


def read_table(name):
    if PLATFORM == "local":
        return spark.read.format("delta").load(_name(name))
    return spark.read.table(_name(name))


def delta_table(name):
    if PLATFORM == "local":
        return DeltaTable.forPath(spark, _name(name))
    return DeltaTable.forName(spark, _name(name))


def write_table(df, name, mode="overwrite", partition_by=None, replace_where=None):
    w = df.write.format("delta").mode(mode).option("mergeSchema", "true")
    if partition_by:
        w = w.partitionBy(partition_by)
    if replace_where and table_exists(name):
        w = w.option("replaceWhere", replace_where)
    elif mode == "overwrite":
        w = w.option("overwriteSchema", "true")
    if PLATFORM == "local":
        w.save(_name(name))
    else:
        w.saveAsTable(_name(name))


def bind_widgets(defaults):
    """Databricks: show parameters as widgets so Jobs can set them. Elsewhere: unchanged."""
    if not IN_DATABRICKS:
        return defaults
    out = {}
    for key, value in defaults.items():
        dbutils.widgets.text(key, str(value))  # noqa: F821 (dbutils exists in Databricks)
        raw = dbutils.widgets.get(key)  # noqa: F821
        out[key] = type(value)(raw) if raw != "" else value
    return out


def col(df, source, alias, cast=None):
    """Select a source column if present, else NULL. Keeps notebooks robust to MaStR schema changes."""
    e = F.col(source) if source in df.columns else F.lit(None).cast("string")
    return (e.cast(cast) if cast else e).alias(alias)
# --- end shared setup ---

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

globals().update(bind_widgets({"LOAD_DATE": LOAD_DATE, "UVP_DIR": UVP_DIR, "UVP_RUNNING_JSON": UVP_RUNNING_JSON}))
LOAD_DATE = LOAD_DATE or datetime.now(timezone.utc).strftime("%Y%m%d")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Approved projects (UVP_maps data)

# CELL ********************

import json
import time

import requests

BASE = "https://secure.umweltbundesamt.at/uvpdb/"
UA = {"User-Agent": "accilium-energy-pipeline-radar/0.3 (research)"}


def get_json(handler, **params):
    if UVP_DIR:
        name = "mapsdata.json" if handler == "mapsdata" else f"info/{params['v2id']}.json"
        with open(f"{UVP_DIR}/{name}", encoding="utf-8") as f:
            return json.load(f)
    for attempt in range(5):
        try:
            r = requests.get(BASE, params={"servicehandler": handler, **params}, headers=UA, timeout=60)
            if r.status_code == 429:
                raise requests.RequestException("HTTP 429, too many requests")
            r.raise_for_status()
            time.sleep(0.3)  # one record at a time, like a person clicking through the map
            return r.json()
        except requests.RequestException as exc:
            print(f"{handler} {params} attempt {attempt + 1}: {exc}")
            time.sleep(20 * (attempt + 1))
    raise RuntimeError(f"UVP database not reachable: {handler} {params}")


index = get_json("mapsdata")
print(f"{len(index)} approved projects in the map")
FIELDS = ["file_no", "v2id", "province_code", "year", "type_code", "title", "kind", "project_type", "status",
          "states", "municipalities", "legal_basis", "summary"]
rows = []
for file_no, meta in index.items():
    info = (get_json("vorhabenInfo", v2id=meta["v2id"]) or [{}])[0]
    rows.append([
        file_no, str(meta.get("v2id")), meta.get("province"), str(meta.get("year")), str(meta.get("type")),
        info.get("titel") or meta.get("title"), info.get("art"), info.get("typ"), info.get("status"),
        "; ".join(info.get("bundeslaender") or []), "; ".join(info.get("standortGemeinden") or []),
        "; ".join(info.get("rechtsGrundlagen") or []), info.get("zusammenFassung"),
    ])

approved = spark.createDataFrame(rows, ",".join(f"{k} string" for k in FIELDS)).withColumn("load_date", F.lit(LOAD_DATE))
write_table(approved, "bronze_at_uvp_approved", partition_by="load_date", replace_where=f"load_date = '{LOAD_DATE}'")
print(f"bronze_at_uvp_approved: {approved.count():,} rows for {LOAD_DATE}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Running procedures (optional snapshot from GitHub)

# CELL ********************

LATEST = "https://raw.githubusercontent.com/davenport22acc/energy-ai-index/main/data/raw/at_uvpdb/latest.json"
src = UVP_RUNNING_JSON or (f"{UVP_DIR}/running.json" if UVP_DIR else LATEST)
doc = None
try:
    if src.startswith("http"):
        r = requests.get(src, timeout=120, headers=UA)
        r.raise_for_status()
        doc = r.json()
    else:
        with open(src, encoding="utf-8") as f:
            doc = json.load(f)
except Exception as exc:  # the snapshot is optional
    print(f"No running-procedures snapshot ({exc}). Skipped.")

if doc:
    RUN_FIELDS = [
        "list_title", "title", "kind", "size", "capacity", "states", "municipalities", "legal_basis", "project_type",
        "procedure_type", "procedure_status", "procedure_step", "list_step", "applicant", "filing_dates", "decision_text",
    ]

    def text(v):
        if v is None:
            return None
        return "; ".join(map(str, v)) if isinstance(v, list) else str(v)

    running = spark.createDataFrame(
        [[text(p.get(k)) for k in RUN_FIELDS] for p in doc["projects"]], ",".join(f"{k} string" for k in RUN_FIELDS)
    ).withColumn("scraped_at", F.lit(doc["scraped_at"])).withColumn("load_date", F.lit(LOAD_DATE))
    write_table(running, "bronze_at_uvp_running", partition_by="load_date", replace_where=f"load_date = '{LOAD_DATE}'")
    print(f"bronze_at_uvp_running: {running.count():,} rows, scraped {doc['scraped_at']}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
