# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # 07 Gold: pipeline across Austria, Germany and Italy
#
# | Table | Use |
# | --- | --- |
# | `gold_pipeline_stages` | MW and projects by country, region, technology and common stage, for the comparison on the website |
# | `gold_it_municipalities` | Italian requests per municipality, for the map |
# | `gold_at_projects` | Austrian projects in permitting or recently approved, above `MIN_MW` |
#
# Germany counts single units of at least `MIN_MW` from the MaStR. Austria counts UVP projects. Italy counts
# connection requests, which are many more than will ever be built. The `source` column says which is which.
# Italy has its own grid stages (`grid_review`, `grid_approved`, `grid_contract`): Terna's "nulla osta" is the
# grid operator's technical approval, not a building permit, so it is not counted as `permitted`.

# PARAMETERS CELL ********************

MIN_MW = 1.0  # size threshold, same as MIN_KW / 1000 in notebook 03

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

globals().update(bind_widgets({"MIN_MW": MIN_MW}))
TECHS = ["wind", "wind_offshore", "solar", "storage", "storage_pumped", "hydro"]
COLS = ["country", "region", "technology", "stage", "mw", "projects", "source", "as_of"]
parts = []

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Germany: MaStR units, planned = permitted, in operation = operating.
if table_exists("silver_units"):
    de = read_table("silver_units").where(F.col("net_kw") >= MIN_MW * 1000)
    de = de.withColumn(
        "technology",
        F.when((F.col("technology") == "storage") & (F.col("storage_technology") == "Pumpspeicher"), "storage_pumped").otherwise(F.col("technology")),
    ).withColumn("stage", F.when(F.col("status") == "In Planung", "permitted").when(F.col("status") == "In Betrieb", "operating"))
    parts.append(
        de.where(F.col("stage").isNotNull())
        .groupBy(F.col("state").alias("region"), "technology", "stage")
        .agg(F.round(F.sum("net_kw") / 1000, 1).alias("mw"), F.count("*").alias("projects"), F.max("snapshot_date").alias("as_of"))
        .withColumn("country", F.lit("DE")).withColumn("source", F.lit("MaStR units"))
        .select(COLS)
    )

# Austria: UVP projects that are running or approved.
if table_exists("silver_at_projects"):
    at = read_table("silver_at_projects")
    parts.append(
        at.where(F.col("stage").isin("permitting", "permitted") & F.col("technology").isin(TECHS))
        .groupBy("region", "technology", "stage")
        .agg(F.round(F.sum("mw"), 1).alias("mw"), F.count("*").alias("projects"), F.max("snapshot_date").alias("as_of"))
        .withColumn("country", F.lit("AT")).withColumn("source", F.lit("UVP procedures"))
        .select(COLS)
    )
    write_table(
        at.where(F.col("stage").isin("permitting", "permitted") & F.col("technology").isin(TECHS) & ((F.col("mw") >= MIN_MW) | F.col("mw").isNull())),
        "gold_at_projects",
    )

# Italy: connection requests per region.
if table_exists("silver_it_connections"):
    it = read_table("silver_it_connections")
    parts.append(
        it.where((F.col("level") == "Region") & F.col("technology").isin(TECHS))
        .groupBy("region", "technology", "stage")
        .agg(F.round(F.sum("mw"), 1).alias("mw"), F.sum("requests").alias("projects"), F.max("as_of").alias("as_of"))
        .withColumn("country", F.lit("IT")).withColumn("source", F.lit("Terna connection requests"))
        .select(COLS)
    )
    write_table(
        it.where(F.col("level") == "Municipality").select("region", "province", "municipality", "technology", "stage", "mw", "as_of"),
        "gold_it_municipalities",
    )

stages = parts[0]
for p in parts[1:]:
    stages = stages.unionByName(p)
write_table(stages, "gold_pipeline_stages")
stages.groupBy("country", "stage").agg(F.round(F.sum("mw")).alias("mw")).orderBy("country", "stage").show(40, False)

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
for t in ["gold_pipeline_stages", "gold_it_municipalities", "gold_at_projects"]:
    if not table_exists(t):
        continue
    rows = [r.asDict() for r in read_table(t).collect()]
    with open(f"{export_dir}/{t}.json", "w", encoding="utf-8") as f:
        json.dump(rows, f, ensure_ascii=False, default=str)
    print(f"{export_dir}/{t}.json: {len(rows)} rows")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
