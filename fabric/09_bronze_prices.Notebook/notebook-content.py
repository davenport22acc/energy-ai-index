# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # 09 Bronze: day-ahead electricity prices (Energy-Charts)
#
# Day-ahead auction prices per bidding zone from the Energy-Charts API (Fraunhofer ISE), the basis for the
# price spreads that pay a battery. Austria, Germany and the seven Italian zones.
#
# The licence differs by zone: several zones are CC BY 4.0, others only for private and internal use.
# The API states it in every answer, so each row keeps it in `license_info`. Check it before anything goes on the website.
#
# The public API allows about 2 requests per minute, so the notebook waits between zones (a few minutes in all).
# One partition per `load_date`. `PRICE_DIR` points to saved answers (tests).

# PARAMETERS CELL ********************

LOAD_DATE = ""   # YYYYMMDD of this load, empty = today
PRICE_DIR = ""   # folder with saved answers (<zone>.json), empty = live
MONTHS = 13      # full months back from the current one
ZONES = ["DE-LU", "AT", "IT-North", "IT-Centre-North", "IT-Centre-South", "IT-South", "IT-Calabria", "IT-Sicily", "IT-Sardinia"]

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

globals().update(bind_widgets({"LOAD_DATE": LOAD_DATE, "PRICE_DIR": PRICE_DIR, "MONTHS": MONTHS}))
LOAD_DATE = LOAD_DATE or datetime.now(timezone.utc).strftime("%Y%m%d")

import json
import time
from datetime import date, timedelta

import requests

UA = {"User-Agent": "accilium-energy-pipeline-radar/0.4 (research)"}
today = datetime.strptime(LOAD_DATE, "%Y%m%d").date()
first = date(today.year, today.month, 1)
for _ in range(int(MONTHS)):
    first = (first - timedelta(days=1)).replace(day=1)
last = today - timedelta(days=1)
print(f"prices from {first} to {last}")


def prices(zone):
    if PRICE_DIR:
        with open(f"{PRICE_DIR}/{zone}.json", encoding="utf-8") as f:
            return json.load(f)
    url = "https://api.energy-charts.info/price"
    for attempt in range(6):
        try:
            r = requests.get(url, params={"bzn": zone, "start": first.isoformat(), "end": last.isoformat()}, headers=UA, timeout=300)
            if r.status_code == 429:
                wait = int(r.headers.get("Retry-After", "60"))
                print(f"{zone}: HTTP 429, waiting {wait}s")
                time.sleep(wait + 1)
                continue
            r.raise_for_status()
            return r.json()
        except requests.RequestException as exc:
            print(f"{zone} attempt {attempt + 1}: {exc}")
            time.sleep(40 * (attempt + 1))
    raise RuntimeError(f"Energy-Charts not reachable for {zone}")


FIELDS = ["zone", "unix_seconds", "price", "unit", "license_info"]
rows = []
for i, zone in enumerate(ZONES):
    if i and not PRICE_DIR:
        time.sleep(31)  # public limit: about 2 requests per minute
    doc = prices(zone)
    ts, px = doc.get("unix_seconds") or [], doc.get("price") or []
    licence = doc.get("license_info") or doc.get("license")
    rows += [[zone, t, p, doc.get("unit"), licence] for t, p in zip(ts, px)]
    print(f"{zone}: {len(ts):,} prices | {licence}")

df = spark.createDataFrame([[None if v is None else str(v) for v in r] for r in rows], ",".join(f"{k} string" for k in FIELDS))
df = df.withColumn("load_date", F.lit(LOAD_DATE))
write_table(df, "bronze_prices", partition_by="load_date", replace_where=f"load_date = '{LOAD_DATE}'")
print(f"bronze_prices: {df.count():,} rows for {LOAD_DATE}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
