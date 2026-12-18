# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # 12 Gold: every plant and project as a point on the map
#
# One table, `gold_map_points`, and one compact export, `plants.json`, for the 3D map on the website.
#
# | Country | Source | What a point is | Place |
# | --- | --- | --- | --- |
# | DE | MaStR (`silver_units`) | one unit from `MAP_MIN_KW`, in operation or in planning | the unit's own coordinates |
# | AT | UVP database (`silver_at_projects`) | one approved or running project | centre of its first site municipality |
# | AT, IT | OpenStreetMap (`silver_osm_plants`) | one built plant or single wind turbine | its own coordinates |
# | IT | Terna (`gold_it_municipalities`) | all requests of one municipality, technology and stage | centre of the municipality |
#
# No persons: German units of private persons keep their point but no name; names only for companies, OSM and UVP projects.

# PARAMETERS CELL ********************

MAP_MIN_KW = 100  # smallest German unit on the map (MaStR has no coordinates below about 30 kW)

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

globals().update(bind_widgets({"MAP_MIN_KW": MAP_MIN_KW}))

import json
import re
import unicodedata


def name_key(name):
    """Same key as in 10_silver_context: '2263 Dürnkrut' and 'DÜRNKRUT' both give 'durnkrut'."""
    if not name:
        return None
    name = re.sub(r"^\s*\d+\s*", "", str(name)).split("/")[0]
    return re.sub(r"[^a-z]", "", unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode().lower()) or None


name_key_udf = F.udf(name_key, "string")
COLS = ["country", "source", "technology", "stage", "mw", "lon", "lat", "label", "detail"]
parts = []

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Germany: MaStR units with their own coordinates.
if table_exists("silver_units"):
    ops = read_table("silver_operators").select("operator_id", "company_name") if table_exists("silver_operators") else None
    de = read_table("silver_units").where(
        (F.col("net_kw") >= MAP_MIN_KW) & F.col("lat").isNotNull() & F.col("lon").isNotNull()
        & F.col("status").isin("In Betrieb", "In Planung")
    )
    if ops is not None:
        de = de.join(ops, "operator_id", "left")
    else:
        de = de.withColumn("company_name", F.lit(None).cast("string"))
    parts.append(de.select(
        F.lit("DE").alias("country"), F.lit("MaStR").alias("source"),
        F.when((F.col("technology") == "storage") & (F.col("storage_technology") == "Pumpspeicher"), "storage_pumped").otherwise(F.col("technology")).alias("technology"),
        F.when(F.col("status") == "In Betrieb", "operating").otherwise("permitted").alias("stage"),
        F.round(F.col("net_kw") / 1000, 3).alias("mw"), F.round("lon", 5).alias("lon"), F.round("lat", 5).alias("lat"),
        F.col("company_name").alias("label"),  # companies only, private persons stay anonymous
        F.col("municipality").alias("detail"),
    ))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

muns = read_table("silver_municipalities") if table_exists("silver_municipalities") else None

# Austria: UVP projects at the centre of their first site municipality.
if table_exists("silver_at_projects") and muns is not None:
    at = (
        read_table("silver_at_projects").where(F.col("stage").isin("permitting", "permitted"))
        .withColumn("first_mun", F.trim(F.split(F.coalesce("municipalities", F.lit("")), ";")[0]))
        .withColumn("name_key", name_key_udf("first_mun"))
        .join(muns.where("country = 'AT'").select("name_key", "lon", "lat"), "name_key", "left")
    )
    missing = at.where(F.col("lon").isNull()).count()
    if missing:
        print(f"AT: {missing} UVP projects without a matching municipality, left off the map")
    parts.append(at.where(F.col("lon").isNotNull()).select(
        F.lit("AT").alias("country"), F.lit("UVP").alias("source"), "technology", "stage", F.round("mw", 3).alias("mw"),
        "lon", "lat", F.col("name").alias("label"), F.col("first_mun").alias("detail"),
    ))

# Italy: Terna requests per municipality, technology and stage, at the municipality centre.
if table_exists("gold_it_municipalities") and muns is not None:
    it = (
        read_table("gold_it_municipalities").groupBy("municipality", "technology", "stage").agg(F.round(F.sum("mw"), 3).alias("mw"))
        .withColumn("name_key", name_key_udf("municipality"))
        .join(muns.where("country = 'IT'").select("name_key", "lon", "lat"), "name_key", "left")
    )
    missing = it.where(F.col("lon").isNull()).agg(F.count("*"), F.sum("mw")).first()
    if missing[0]:
        print(f"IT: {missing[0]} municipality rows ({missing[1]:.0f} MW) without a matching municipality, left off the map")
    parts.append(it.where(F.col("lon").isNotNull()).select(
        F.lit("IT").alias("country"), F.lit("Terna").alias("source"), "technology", "stage", "mw",
        "lon", "lat", F.initcap("municipality").alias("label"), F.lit("Anträge der Gemeinde").alias("detail"),
    ))

# Austria and Italy: built plants and wind turbines from OpenStreetMap.
if table_exists("silver_osm_plants"):
    parts.append(read_table("silver_osm_plants").select(
        "country", F.lit("OSM").alias("source"), "technology", F.lit("operating").alias("stage"), "mw",
        F.round("lon", 5).alias("lon"), F.round("lat", 5).alias("lat"), F.col("name").alias("label"),
        F.when(F.col("kind") == "turbine", "Windrad").otherwise(F.col("operator")).alias("detail"),
    ))

points = parts[0]
for p in parts[1:]:
    points = points.unionByName(p)
points = points.select(*COLS)
write_table(points, "gold_map_points")
points.groupBy("country", "source", "stage").agg(F.count("*").alias("points"), F.round(F.sum("mw")).alias("mw")).orderBy("country", "source", "stage").show(50, False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Export for the website
#
# Columnar and with lookup lists, so 100 000+ points stay small: `{"tech": [...], "stage": [...], "country": [...], "source": [...],
# "rows": [[lon, lat, mw, tech, stage, country, source, label, detail], ...]}`.

# CELL ********************

rows = points.collect()
lists = {k: sorted({r[k] for r in rows if r[k] is not None}) for k in ["technology", "stage", "country", "source"]}
index = {k: {v: i for i, v in enumerate(vals)} for k, vals in lists.items()}
doc = {
    "tech": lists["technology"], "stage": lists["stage"], "country": lists["country"], "source": lists["source"],
    "rows": [[r["lon"], r["lat"], r["mw"], index["technology"].get(r["technology"]), index["stage"].get(r["stage"]),
              index["country"][r["country"]], index["source"][r["source"]], r["label"], r["detail"]] for r in rows],
}
export_dir = f"{FILES}/exports"
os.makedirs(export_dir, exist_ok=True)
with open(f"{export_dir}/plants.json", "w", encoding="utf-8") as f:
    json.dump(doc, f, ensure_ascii=False, separators=(",", ":"))
print(f"{export_dir}/plants.json: {len(rows):,} points, {os.path.getsize(f'{export_dir}/plants.json') / 1e6:.1f} MB")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
