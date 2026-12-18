# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # 03 Gold: pipeline views
#
# | Table | Use |
# | --- | --- |
# | `gold_pipeline_by_state` | MW and units by technology, storage type, state and status |
# | `gold_projects` | units in planning >= `MIN_KW`, with operator (companies only) and permit, for map and profiles |
# | `gold_status_transitions` | monthly status changes from the history, e.g. planning to operation |
#
# Plus a JSON export of the small tables to `Files/exports` for the static website.

# PARAMETERS CELL ********************

MIN_KW = 1000  # size threshold for gold tables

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

globals().update(bind_widgets({"MIN_KW": MIN_KW}))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

units = read_table("silver_units").where(F.col("net_kw") >= MIN_KW)
operators = read_table("silver_operators")

by_state = (
    units.groupBy("technology", "storage_technology", "state", "status")
    .agg(F.count("*").alias("units"), F.round(F.sum("net_kw") / 1000, 1).alias("mw"))
)
write_table(by_state, "gold_pipeline_by_state")

projects = (
    units.where(F.col("status") == "In Planung")
    .join(operators.select("operator_id", "company_name", "legal_form"), "operator_id", "left")
    .withColumn("unit_name", F.when(F.col("company_name").isNotNull(), F.col("unit_name")))  # free-text names only for companies
    .withColumn("net_mw", F.round(F.col("net_kw") / 1000, 2))
)
if table_exists("silver_permits"):
    permits = read_table("silver_permits").select("permit_id", "permit_date", "authority", "permit_type")
    projects = projects.join(permits, "permit_id", "left")
projects = projects.drop("net_kw", "gross_kw")
write_table(projects, "gold_projects")

hist = read_table("silver_units_history").where(F.col("net_kw") >= MIN_KW)
w = Window.partitionBy("unit_id").orderBy("valid_from")
transitions = (
    hist.withColumn("from_status", F.lag("status").over(w))
    .where(F.col("from_status").isNotNull() & (F.col("from_status") != F.col("status")))
    .groupBy(F.trunc("valid_from", "month").alias("month"), "technology", "from_status", F.col("status").alias("to_status"))
    .agg(F.count("*").alias("units"), F.round(F.sum("net_kw") / 1000, 1).alias("mw"))
)
write_table(transitions, "gold_status_transitions")

for t in ["gold_pipeline_by_state", "gold_projects", "gold_status_transitions"]:
    print(t, read_table(t).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Export for the website

# CELL ********************

import json

export_dir = f"{FILES}/exports"
os.makedirs(export_dir, exist_ok=True)
for t in ["gold_pipeline_by_state", "gold_status_transitions"]:
    rows = [r.asDict() for r in read_table(t).collect()]
    with open(f"{export_dir}/{t}.json", "w", encoding="utf-8") as f:
        json.dump(rows, f, ensure_ascii=False, default=str)
    print(f"{export_dir}/{t}.json: {len(rows)} rows")

# Most active companies with planned capacity (companies only, no persons), for "Wer macht was" on the website.
top = (
    read_table("gold_projects").where(F.col("company_name").isNotNull())
    .groupBy("company_name").agg(F.sum("net_mw").alias("total")).orderBy(F.desc("total")).limit(500)
)
developers = (
    read_table("gold_projects").join(top.select("company_name"), "company_name")
    .groupBy("company_name", "technology")
    .agg(F.count("*").alias("units"), F.round(F.sum("net_mw"), 1).alias("mw"))
)
rows = [r.asDict() for r in developers.collect()]
with open(f"{export_dir}/gold_developers.json", "w", encoding="utf-8") as f:
    json.dump(rows, f, ensure_ascii=False, default=str)
print(f"{export_dir}/gold_developers.json: {len(rows)} rows")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
