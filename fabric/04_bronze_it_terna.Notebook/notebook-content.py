# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # 04 Bronze: Italy, grid connection requests (Terna Econnextion)
#
# Terna publishes every month how much wind, solar and storage capacity has asked for a connection to the
# transmission grid, per region and per municipality, by stage of the request. There is no project list, only sums.
#
# - Source: Terna, Econnextion via the download center (`dati.terna.it`), the same data the dashboard shows
# - Two datasets: `FER` (renewables) and `Accumuli` (storage); two levels: `Region` (MW and number of requests) and `Municipality` (MW)
# - Writes `bronze_it_terna_connections`, one partition per `load_date`, columns as delivered (renamed to snake case)
# - `TERNA_JSON_DIR` points to saved answers (tests); empty = live API

# PARAMETERS CELL ********************

LOAD_DATE = ""       # YYYYMMDD of this load, empty = today
TERNA_JSON_DIR = ""  # folder with saved API answers <dataset>_<view>.json, empty = call the API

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

globals().update(bind_widgets({"LOAD_DATE": LOAD_DATE, "TERNA_JSON_DIR": TERNA_JSON_DIR}))
LOAD_DATE = LOAD_DATE or datetime.now(timezone.utc).strftime("%Y%m%d")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Fetch

# CELL ********************

import json
import re
import time
from datetime import timedelta

import requests

API = "https://dati.terna.it/api/sitecore/dati/downloadcenter/recordsv2"
UA = {"User-Agent": "accilium-energy-pipeline-radar/0.3 (research)", "Content-Type": "application/json"}
DATASETS = ["FER", "Accumuli"]
VIEWS = ["Region", "Municipality"]
PAGE = 1000
COLUMNS = {
    "Regione": "region", "Provincia": "province", "Comune": "municipality", "Tipo Impianto": "plant_type",
    "Fonte": "fonte", "Stato Connessione": "connection_stage", "Potenza (MW)": "mw", "Numero Pratiche": "requests",
}


def call(dataset, view, page):
    now = datetime.now(timezone.utc)
    body = {
        "filterDataset": dataset, "filterViewBy": view, "filterYear": str(now.year), "filterMonth": str(now.month),
        "orderByColumn": "Potenza (MW)", "orderByDir": "desc", "pageSize": str(PAGE), "pageIndex": str(page), "db": "enti",
    }
    for attempt in range(5):
        try:
            r = requests.post(API, json=body, headers=UA, timeout=60)
            r.raise_for_status()
            return r.json()
        except requests.RequestException as exc:
            print(f"{dataset}/{view} page {page}, attempt {attempt + 1}: {exc}")
            time.sleep(10 * (attempt + 1))
    raise RuntimeError(f"Terna API not reachable for {dataset}/{view}")


def fetch(dataset, view):
    """All pages of one dataset and view. Returns (column names, rows, as-of date of the data)."""
    if TERNA_JSON_DIR:
        with open(f"{TERNA_JSON_DIR}/{dataset}_{view}.json", encoding="utf-8") as f:
            answers = [json.load(f)]
    else:
        answers, page = [call(dataset, view, 0)], 1
        while sum(len(a["Data"]) for a in answers) < answers[0]["Count"]:
            answers.append(call(dataset, view, page))
            page += 1
    cols = list(answers[0]["Columns"])
    rows = [row for a in answers for row in a["Data"]]
    # "/Date(1793401200000+0100)/": milliseconds since 1970 plus the server's UTC offset (Italian time)
    m = re.search(r"(\d+)([+-]\d{2})(\d{2})", answers[0].get("LastDate") or "")
    as_of = None
    if m:
        offset = timedelta(hours=int(m.group(2)), minutes=int(m.group(2)[0] + m.group(3)))
        as_of = (datetime.fromtimestamp(int(m.group(1)) / 1000, timezone.utc) + offset).strftime("%Y-%m-%d")
    return cols, rows, as_of


records = []
for dataset in DATASETS:
    for view in VIEWS:
        cols, rows, as_of = fetch(dataset, view)
        unknown = [c for c in cols if c not in COLUMNS]
        if unknown:
            print("New columns, not kept (check the source):", unknown)
        for row in rows:
            rec = {COLUMNS[c]: (None if v is None else str(v)) for c, v in zip(cols, row) if c in COLUMNS}
            rec.update(dataset=dataset, level=view, as_of=as_of)
            records.append(rec)
        print(f"{dataset}/{view}: {len(rows)} rows, data as of {as_of}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Write bronze

# CELL ********************

fields = ["dataset", "level", "as_of", *COLUMNS.values()]
df = spark.createDataFrame([[r.get(k) for k in fields] for r in records], ",".join(f"{k} string" for k in fields))
df = df.withColumn("load_date", F.lit(LOAD_DATE)).withColumn("provider", F.lit("Terna Econnextion"))
write_table(df, "bronze_it_terna_connections", partition_by="load_date", replace_where=f"load_date = '{LOAD_DATE}'")
print(f"bronze_it_terna_connections: {df.count():,} rows for {LOAD_DATE}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
