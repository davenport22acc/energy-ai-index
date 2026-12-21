# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # 10 Silver: regions, protected areas, substations, prices
#
# | Table | One row per | What happens |
# | --- | --- | --- |
# | `silver_regions` | region used on the website: German Land (NUTS 1), Austrian Bundesland and Italian Regione (NUTS 2) | outline, area in km², a `region_key` that matches the region names in the pipeline tables |
# | `silver_natura2000_sites` | protected site in AT, DE, IT | typed, land area without the sea part, region of its centre point |
# | `silver_substations` | substation with a voltage tag | highest voltage in kV, region of its centre point |
# | `silver_prices` | bidding zone and price interval | timestamp, EUR/MWh, licence of the zone |
# | `silver_municipalities` | municipality in AT and IT (OpenStreetMap) | centre point and a name key to match UVP and Terna names |
# | `silver_osm_plants` | built plant or single wind turbine in AT and IT | technology, MW where tagged; wind farms are dropped when their turbines are mapped |
#
# A site or substation is placed in the region that holds its centre point. Large sites that cross a border count
# for one region only. Sites can overlap (bird and habitat sites), so summed areas are an upper bound.

# PARAMETERS CELL ********************

LOAD_DATE = ""  # bronze load to use, empty = newest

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

globals().update(bind_widgets({"LOAD_DATE": LOAD_DATE}))

import json
import math
import re
import unicodedata


def newest(name):
    df = read_table(name)
    day = LOAD_DATE or df.agg(F.max("load_date")).first()[0]
    print(f"{name}: load {day}")
    return df.where(F.col("load_date") == day)


def region_key(name):
    """Comparable key for region names across sources: 'Emilia-Romagna' and 'EMILIA ROMAGNA' both give 'emiliaromagna'."""
    if not name:
        return None
    name = name.split("/")[0].split(";")[0]
    name = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode().lower()
    key = re.sub(r"[^a-z]", "", name)
    return ALIASES.get(key, key)


# Italy's NUTS 2 splits Trentino-Alto Adige into its two provinces; Terna reports the region as one.
ALIASES = {"provinciaautonomadibolzano": "trentinoaltoadige", "provinciaautonomaditrento": "trentinoaltoadige",
           "trentinoaltoadigesudtirol": "trentinoaltoadige"}
NAMES = {"trentinoaltoadige": "Trentino-Alto Adige"}
REGION_LEVEL = {"DE": 1, "AT": 2, "IT": 2}
region_key_udf = F.udf(region_key, "string")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## silver_regions

# CELL ********************

R = 6371.0088  # mean earth radius, km


def polygons(geom):
    return [geom["coordinates"]] if geom["type"] == "Polygon" else geom["coordinates"]


def ring_area(ring):
    """Area of a lon/lat ring on the sphere in km² (same formula as d3 and turf)."""
    total = 0.0
    for (x1, y1), (x2, y2) in zip(ring, ring[1:] + ring[:1]):
        total += math.radians(x2 - x1) * (2 + math.sin(math.radians(y1)) + math.sin(math.radians(y2)))
    return abs(total) * R * R / 2


def area_km2(polys):
    return sum(ring_area(p[0]) - sum(ring_area(h) for h in p[1:]) for p in polys)


regions = {}
if table_exists("bronze_nuts_regions"):
    for r in newest("bronze_nuts_regions").collect():
        if int(r["level"]) != REGION_LEVEL.get(r["country"]):
            continue
        key = region_key(r["name"])
        polys = polygons(json.loads(r["geometry"]))
        reg = regions.setdefault(key, {"country": r["country"], "name": NAMES.get(key, r["name"].split("/")[0]), "ids": [], "polys": []})
        reg["ids"].append(r["nuts_id"])
        reg["polys"] += polys

    for reg in regions.values():
        xs = [pt[0] for p in reg["polys"] for pt in p[0]]
        ys = [pt[1] for p in reg["polys"] for pt in p[0]]
        reg["bbox"] = (min(xs), min(ys), max(xs), max(ys))

    silver_regions = spark.createDataFrame(
        [[reg["country"], key, reg["name"], ",".join(sorted(reg["ids"])), round(area_km2(reg["polys"]), 1),
          json.dumps({"type": "MultiPolygon", "coordinates": reg["polys"]})] for key, reg in regions.items()],
        "country string, region_key string, region_name string, nuts_ids string, area_km2 double, geometry_json string",
    )
    write_table(silver_regions, "silver_regions")
    print(f"silver_regions: {silver_regions.count()} regions")
else:
    print("bronze_nuts_regions missing (source failed in 08/09), skipped")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def in_ring(x, y, ring):
    inside, j = False, len(ring) - 1
    for i in range(len(ring)):
        xi, yi = ring[i][0], ring[i][1]
        xj, yj = ring[j][0], ring[j][1]
        if (yi > y) != (yj > y) and x < (xj - xi) * (y - yi) / (yj - yi) + xi:
            inside = not inside
        j = i
    return inside


def locate(lon, lat, country):
    """region_key of the region that holds the point, or None."""
    if lon is None or lat is None:
        return None
    for key, reg in regions.items():
        x0, y0, x1, y1 = reg["bbox"]
        if reg["country"] != country or not (x0 <= lon <= x1 and y0 <= lat <= y1):
            continue
        for p in reg["polys"]:
            if in_ring(lon, lat, p[0]) and not any(in_ring(lon, lat, h) for h in p[1:]):
                return key
    return None


def num(v):
    try:
        return float(str(v).replace(",", "."))
    except (TypeError, ValueError):
        return None

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## silver_natura2000_sites

# CELL ********************

TYPES = {"A": "bird site (SPA)", "B": "habitat site (SCI/SAC)", "C": "bird and habitat site"}
if table_exists("bronze_natura2000_sites"):
    rows = []  # natura
    for r in newest("bronze_natura2000_sites").collect():
        cc = r["country_code"] or (r["sitecode"] or "")[:2]
        area, marine = num(r["areaha"]), num(r["marine_area_percentage"]) or 0.0
        lon, lat = num(r["longitude"]), num(r["latitude"])
        rows.append([cc, r["sitecode"], r["sitename"], r["sitetype"], TYPES.get(r["sitetype"]), area,
                     None if area is None else round(area * (1 - min(max(marine, 0), 100) / 100), 1), lon, lat, locate(lon, lat, cc)])
    natura = spark.createDataFrame(
        rows,
        "country string, site_code string, site_name string, site_type string, site_type_name string, area_ha double, "
        "land_area_ha double, lon double, lat double, region_key string",
    ).dropDuplicates(["site_code"])
    write_table(natura, "silver_natura2000_sites")
    natura.groupBy("country").agg(F.count("*").alias("sites"), F.round(F.sum("land_area_ha") / 100).alias("land_km2"),
                                  F.sum(F.col("region_key").isNull().cast("int")).alias("no_region")).orderBy("country").show()
else:
    print("bronze_natura2000_sites missing (source failed in 08/09), skipped")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## silver_substations

# CELL ********************

def max_kv(voltage):
    vals = [num(v) for v in re.split(r"[;,/ ]+", voltage or "") if v]
    vals = [v for v in vals if v]
    return round(max(vals) / 1000, 1) if vals else None


if table_exists("bronze_osm_substations"):
    rows = []  # substations
    for r in newest("bronze_osm_substations").collect():
        lon, lat = num(r["lon"]), num(r["lat"])
        rows.append([r["country"], f"{r['osm_type']}/{r['osm_id']}", r["name"], r["operator"], r["substation"],
                     max_kv(r["voltage"]), lon, lat, locate(lon, lat, r["country"])])
    subs = spark.createDataFrame(
        rows,
        "country string, osm_ref string, name string, operator string, substation_type string, max_voltage_kv double, "
        "lon double, lat double, region_key string",
    ).dropDuplicates(["osm_ref"])
    write_table(subs, "silver_substations")
    subs.groupBy("country").agg(F.count("*").alias("substations"), F.sum((F.col("max_voltage_kv") >= 110).cast("int")).alias("from_110kv"),
                                F.sum(F.col("region_key").isNull().cast("int")).alias("no_region")).orderBy("country").show()
else:
    print("bronze_osm_substations missing (source failed in 08/09), skipped")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## silver_prices

# CELL ********************

if table_exists("bronze_prices"):
    prices = (
        newest("bronze_prices")
        .select(
            "zone",
            F.when(F.col("zone").startswith("IT"), "IT").when(F.col("zone") == "AT", "AT").otherwise("DE").alias("country"),
            F.timestamp_seconds(F.col("unix_seconds").cast("long")).alias("ts"),
            F.col("price").cast("double").alias("price_eur_mwh"),
            "license_info",
        )
        .where(F.col("price_eur_mwh").isNotNull())
        .dropDuplicates(["zone", "ts"])
    )
    write_table(prices, "silver_prices")
    prices.groupBy("zone").agg(F.count("*").alias("intervals"), F.min("ts").alias("from"), F.max("ts").alias("to"),
                               F.round(F.avg("price_eur_mwh"), 1).alias("avg_eur_mwh")).orderBy("zone").show(20, False)
else:
    print("bronze_prices missing (source failed in 08/09), skipped")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## silver_municipalities and silver_osm_plants

# CELL ********************

def name_key(name):
    """'2263 Dürnkrut' and 'DÜRNKRUT' both give 'durnkrut'."""
    if not name:
        return None
    name = re.sub(r"^\s*\d+\s*", "", str(name)).split("/")[0]
    return re.sub(r"[^a-z]", "", unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode().lower()) or None


if table_exists("bronze_osm_municipalities"):
    muns = spark.createDataFrame(
        [[r["country"], r["osm_ref"], r["name"], name_key(r["name"]), r["ref"], num(r["lat"]), num(r["lon"])]
         for r in newest("bronze_osm_municipalities").collect() if r["name"]],
        "country string, osm_ref string, name string, name_key string, ref string, lat double, lon double",
    ).dropDuplicates(["country", "name_key"])
    write_table(muns, "silver_municipalities")
    muns.groupBy("country").count().show()

TECH = {"wind": "wind", "solar": "solar", "photovoltaic": "solar", "hydro": "hydro", "battery": "storage", "storage": "storage"}


def output_mw(v):
    m = re.match(r"\s*([0-9]+(?:[.,][0-9]+)?)\s*(GW|MW|kW|W)?", str(v or ""), re.I)
    if not m:
        return None
    x = float(m.group(1).replace(",", "."))
    unit = (m.group(2) or "W").upper()
    return round(x * {"GW": 1000, "MW": 1, "KW": 0.001, "W": 0.000001}[unit], 3)


if table_exists("bronze_osm_plants"):
    rows = []
    raw = newest("bronze_osm_plants").collect()
    turbine_countries = {r["country"] for r in raw if r["kind"] == "turbine"}
    for r in raw:
        tech = TECH.get((r["source"] or "").split(";")[0].strip().lower(), "other")
        if tech == "hydro" and (r["method"] or "").lower().startswith("water-pumped"):
            tech = "storage_pumped"
        if r["kind"] == "plant" and tech == "wind" and r["country"] in turbine_countries:
            continue  # the farm's turbines are mapped one by one
        lon, lat = num(r["lon"]), num(r["lat"])
        if lon is None or lat is None:
            continue
        rows.append([r["country"], r["osm_ref"], r["kind"], tech, output_mw(r["output"]), lon, lat, r["name"], r["operator"], r["start_date"]])
    plants = spark.createDataFrame(
        rows, "country string, osm_ref string, kind string, technology string, mw double, lon double, lat double, name string, operator string, start_date string"
    ).dropDuplicates(["osm_ref"])
    write_table(plants, "silver_osm_plants")
    plants.groupBy("country", "technology").agg(F.count("*").alias("points"), F.round(F.sum("mw")).alias("mw_tagged")).orderBy("country", "technology").show(40, False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Data quality

# CELL ********************

checks = {}
if table_exists("silver_regions"):
    sr = read_table("silver_regions")
    checks["regions in all three countries"] = sr.select("country").distinct().count() == 3
    checks["no negative areas"] = sr.where("area_km2 <= 0").count() == 0
for name, label in [("silver_natura2000_sites", "sites"), ("silver_substations", "substations")]:
    if table_exists(name):
        t = read_table(name)
        checks[f"most {label} placed in a region"] = t.where(F.col("region_key").isNull()).count() <= 0.1 * max(1, t.count())
for k, ok in checks.items():
    print(("OK   " if ok else "WARN ") + k)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
