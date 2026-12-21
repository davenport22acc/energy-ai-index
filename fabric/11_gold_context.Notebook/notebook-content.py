# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # 11 Gold: region context and battery price spreads
#
# | Table | Use |
# | --- | --- |
# | `gold_region_context` | per region: area, protected share, substations from 110 kV, pipeline MW from `gold_pipeline_stages`; the base for the map |
# | `gold_price_spreads` | per bidding zone and month: average price, daily spread, negative hours and an indicative battery margin |
#
# **Battery margin** (`battery_2h_eur_per_mw`): a 1 MW / 2 MWh battery that charges in the two cheapest hours and
# discharges in the two dearest hours of each day, one cycle a day, 85 % round-trip efficiency, day-ahead prices only.
# An indication for comparing zones and months, not a business case (no intraday, balancing, fees or degradation).

# PARAMETERS CELL ********************

EFFICIENCY = 0.85  # battery round-trip efficiency
TIMEZONE = "Europe/Berlin"  # local day for the daily spread (AT, DE and IT share it)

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

globals().update(bind_widgets({"EFFICIENCY": EFFICIENCY, "TIMEZONE": TIMEZONE}))

import json
import re
import unicodedata

from pyspark.sql.window import Window

ALIASES = {"provinciaautonomadibolzano": "trentinoaltoadige", "provinciaautonomaditrento": "trentinoaltoadige",
           "trentinoaltoadigesudtirol": "trentinoaltoadige"}


def region_key(name):
    """Same key as in 10_silver_context, so pipeline regions meet the map regions."""
    if not name:
        return None
    name = name.split("/")[0].split(";")[0]
    name = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode().lower()
    key = re.sub(r"[^a-z]", "", name)
    return ALIASES.get(key, key)


region_key_udf = F.udf(region_key, "string")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## gold_region_context

# CELL ********************

if table_exists("silver_regions"):
    regions = read_table("silver_regions").select("country", "region_key", "region_name", "nuts_ids", "area_km2")

    EMPTY_N = spark.createDataFrame([], "country string, region_key string, natura_sites long, natura_land_km2 double")
    EMPTY_S = spark.createDataFrame([], "country string, region_key string, substations_110kv long, substations_220kv long")
    natura = EMPTY_N if not table_exists("silver_natura2000_sites") else (
        read_table("silver_natura2000_sites").where(F.col("region_key").isNotNull())
        .groupBy("country", "region_key")
        .agg(F.count("*").alias("natura_sites"), F.round(F.sum("land_area_ha") / 100, 1).alias("natura_land_km2"))
    )
    subs = EMPTY_S if not table_exists("silver_substations") else (
        read_table("silver_substations").where(F.col("region_key").isNotNull())
        .groupBy("country", "region_key")
        .agg(F.sum((F.col("max_voltage_kv") >= 110).cast("int")).alias("substations_110kv"),
             F.sum((F.col("max_voltage_kv") >= 220).cast("int")).alias("substations_220kv"))
    )
    ctx = regions.join(natura, ["country", "region_key"], "left").join(subs, ["country", "region_key"], "left").fillna(0, ["natura_sites", "natura_land_km2", "substations_110kv", "substations_220kv"])

    if table_exists("gold_pipeline_stages"):
        pipe = (
            read_table("gold_pipeline_stages").withColumn("region_key", region_key_udf("region"))
            .groupBy("country", "region_key")
            .agg(
                F.round(F.sum(F.when(F.col("stage") != "operating", F.col("mw"))), 1).alias("pipeline_mw"),
                F.round(F.sum(F.when((F.col("stage") != "operating") & F.col("technology").startswith("storage"), F.col("mw"))), 1).alias("pipeline_storage_mw"),
                F.round(F.sum(F.when(F.col("stage") == "operating", F.col("mw"))), 1).alias("operating_mw"),
            )
        )
        ctx = ctx.join(pipe, ["country", "region_key"], "left").fillna(0, ["pipeline_mw", "pipeline_storage_mw", "operating_mw"])
        unmatched = pipe.join(regions, ["country", "region_key"], "left_anti")
        if unmatched.count():
            print("pipeline regions without a map region (offshore zones or name variants):")
            unmatched.show(50, False)

    ctx = (
        ctx.withColumn("natura_share", F.round(F.least(F.lit(1.0), F.col("natura_land_km2") / F.col("area_km2")), 3))
        .withColumn("pipeline_mw_per_substation", F.round(F.col("pipeline_mw") / F.when(F.col("substations_110kv") > 0, F.col("substations_110kv")), 1))
    )
    write_table(ctx, "gold_region_context")
    ctx.orderBy("country", "region_name").show(60, False)
else:
    print("silver_regions missing (GISCO failed in 08), gold_region_context skipped")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## gold_price_spreads

# CELL ********************

if table_exists("silver_prices"):
    hourly = (
        read_table("silver_prices")
        .withColumn("local", F.from_utc_timestamp("ts", TIMEZONE))
        .groupBy("zone", "country", F.date_trunc("hour", "local").alias("hour"))
        .agg(F.avg("price_eur_mwh").alias("price"), F.first("license_info", ignorenulls=True).alias("license_info"))
        .withColumn("day", F.to_date("hour"))
    )
    by_day = Window.partitionBy("zone", "day")
    daily = (
        hourly.withColumn("hi", F.row_number().over(by_day.orderBy(F.desc("price"))))
        .withColumn("lo", F.row_number().over(by_day.orderBy("price")))
        .groupBy("zone", "country", "day")
        .agg(
            F.count("*").alias("hours"),
            F.avg("price").alias("avg_price"),
            (F.max("price") - F.min("price")).alias("spread"),
            F.avg(F.when(F.col("hi") <= 2, F.col("price"))).alias("top2"),
            F.avg(F.when(F.col("lo") <= 2, F.col("price"))).alias("bottom2"),
            F.sum((F.col("price") < 0).cast("int")).alias("negative_hours"),
            F.first("license_info", ignorenulls=True).alias("license_info"),
        )
        .where(F.col("hours") >= 20)  # skip days with gaps
        .withColumn("battery_margin", 2 * EFFICIENCY * F.col("top2") - 2 * F.col("bottom2"))
    )
    spreads = (
        daily.groupBy("zone", "country", F.date_format("day", "yyyy-MM").alias("month"))
        .agg(
            F.count("*").alias("days"),
            F.round(F.avg("avg_price"), 1).alias("avg_price_eur_mwh"),
            F.round(F.avg("spread"), 1).alias("avg_daily_spread_eur_mwh"),
            F.round(F.avg(F.col("top2") - F.col("bottom2")), 1).alias("avg_spread_2h_eur_mwh"),
            F.sum("negative_hours").alias("negative_hours"),
            F.round(F.sum(F.greatest(F.col("battery_margin"), F.lit(0.0))), 0).alias("battery_2h_eur_per_mw"),
            F.first("license_info", ignorenulls=True).alias("license_info"),
        )
    )
    write_table(spreads, "gold_price_spreads")
    spreads.orderBy("zone", "month").show(200, False)
else:
    print("silver_prices missing (09 failed), gold_price_spreads skipped")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Export for the website

# CELL ********************

export_dir = f"{FILES}/exports"
os.makedirs(export_dir, exist_ok=True)
for t in [t for t in ["gold_region_context", "gold_price_spreads"] if table_exists(t)]:
    rows = [r.asDict() for r in read_table(t).collect()]
    with open(f"{export_dir}/{t}.json", "w", encoding="utf-8") as f:
        json.dump(rows, f, ensure_ascii=False, default=str)
    print(f"{export_dir}/{t}.json: {len(rows)} rows")
# Points for the 3D map: substations from 110 kV and protected sites (centre points only).
points = {
    "substations.json": None if not table_exists("silver_substations") else read_table("silver_substations").where("max_voltage_kv >= 110 AND lat IS NOT NULL")
        .select("country", F.round("lon", 4).alias("lon"), F.round("lat", 4).alias("lat"), "max_voltage_kv", "name", "operator"),
    "natura_sites.json": None if not table_exists("silver_natura2000_sites") else read_table("silver_natura2000_sites").where("lat IS NOT NULL")
        .select("country", "site_code", "site_name", "site_type", F.round("lon", 4).alias("lon"), F.round("lat", 4).alias("lat"), "land_area_ha"),
}
for name, df in points.items():
    if df is None:
        continue
    rows = [r.asDict() for r in df.collect()]
    with open(f"{export_dir}/{name}", "w", encoding="utf-8") as f:
        json.dump(rows, f, ensure_ascii=False, separators=(",", ":"))
    print(f"{export_dir}/{name}: {len(rows)} points")
# Region outlines for the map, simplified enough for a web page (GISCO 1:20 Million).
if table_exists("silver_regions"):
    geo = {"type": "FeatureCollection", "features": [
        {"type": "Feature", "properties": {"region_key": r["region_key"], "country": r["country"], "name": r["region_name"]},
         "geometry": json.loads(r["geometry_json"])}
        for r in read_table("silver_regions").collect()
    ]}
    with open(f"{export_dir}/regions.geojson", "w", encoding="utf-8") as f:
        json.dump(geo, f, ensure_ascii=False)
    print(f"{export_dir}/regions.geojson: {len(geo['features'])} regions")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
