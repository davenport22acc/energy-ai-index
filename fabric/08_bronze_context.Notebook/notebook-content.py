# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # 08 Bronze: context layers (protected areas, substations, regions)
#
# Three open sources that say *where* a project can go, not what is planned:
#
# | Source | What | Licence | Table |
# | --- | --- | --- | --- |
# | **Natura 2000** (EEA, tabular release) | every protected site with type, area and centre point | EEA standard re-use, credit the EEA | `bronze_natura2000_sites` |
# | **OpenStreetMap** (Overpass API) | substations with a voltage tag, centre point, operator | ODbL, credit "© OpenStreetMap contributors" | `bronze_osm_substations` |
# | **GISCO NUTS 2024** (Eurostat) | region outlines, NUTS levels 1 and 2 | © EuroGeographics for the boundaries | `bronze_nuts_regions` |
# | **OpenStreetMap** (Overpass API) | municipalities (centre point) in AT and IT, to place UVP projects and Terna requests | ODbL | `bronze_osm_municipalities` |
# | **OpenStreetMap** (Overpass API) | power plants and single wind turbines in AT and IT, the built plants that no register lists with coordinates | ODbL | `bronze_osm_plants` |
#
# Only Austria, Germany and Italy are kept. All fields as text, one partition per `load_date`.
# `CONTEXT_DIR` points to saved answers (tests).

# PARAMETERS CELL ********************

LOAD_DATE = ""      # YYYYMMDD of this load, empty = today
CONTEXT_DIR = ""    # folder with saved answers (natura2000_sites.csv, substations_<CC>.json, nuts_<level>.geojson, osm_municipalities_<CC>.json, osm_plants_<CC>.json), empty = live
NATURA_CSV_URL = "" # direct link to a NATURA2000SITES.csv, empty = newest known EEA release
COUNTRIES = ["AT", "DE", "IT"]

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

globals().update(bind_widgets({"LOAD_DATE": LOAD_DATE, "CONTEXT_DIR": CONTEXT_DIR, "NATURA_CSV_URL": NATURA_CSV_URL}))
LOAD_DATE = LOAD_DATE or datetime.now(timezone.utc).strftime("%Y%m%d")

import csv
import io
import json
import time

import requests

UA = {"User-Agent": "accilium-energy-pipeline-radar/0.4 (research)"}


def save_raw(sub, name, content):
    folder = f"{FILES}/raw/{sub}"
    os.makedirs(folder, exist_ok=True)
    mode = "wb" if isinstance(content, bytes) else "w"
    with open(f"{folder}/{name}", mode, **({} if mode == "wb" else {"encoding": "utf-8"})) as f:
        f.write(content)


FAILED = []


def attempt(label, fn):
    """Run one source; a failure is reported at the end and does not stop the other sources."""
    try:
        fn()
    except Exception as exc:  # noqa: BLE001
        FAILED.append(f"{label}: {type(exc).__name__}: {exc}")
        print(f"FAILED {label}: {exc}")


def to_bronze(rows, fields, table):
    df = spark.createDataFrame([[None if v is None else str(v) for v in r] for r in rows], ",".join(f"{k} string" for k in fields))
    df = df.withColumn("load_date", F.lit(LOAD_DATE))
    write_table(df, table, partition_by="load_date", replace_where=f"load_date = '{LOAD_DATE}'")
    print(f"{table}: {df.count():,} rows for {LOAD_DATE}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Natura 2000 sites

# CELL ********************

EEA = "https://sdi.eea.europa.eu/webdav/datastore/public/"
NATURA_CANDIDATES = [
    EEA + "eea_t_natura2000_p_2024_v01_r01/CSV%20files/Natura2000_end2024_rev1_NATURA2000SITES.csv",
    EEA + "eea_t_natura2000_p_2024_v01_r00/CSV%20files/Natura2000_end2024_NATURA2000SITES.csv",
    EEA + "eea_t_natura2000_p_2024_v01_r01/CSV/Natura2000_end2024_rev1_NATURA2000SITES.csv",
    EEA + "eea_t_natura2000_p_2024_v01_r00/CSV/Natura2000_end2024_NATURA2000SITES.csv",
    EEA + "eea_t_natura2000_p_2023_v01_r00/CSV%20files/Natura2000_end2023_NATURA2000SITES.csv",
]


def natura_text():
    if CONTEXT_DIR:
        with open(f"{CONTEXT_DIR}/natura2000_sites.csv", encoding="utf-8-sig") as f:
            return f.read(), "fixture"
    for url in ([NATURA_CSV_URL] if NATURA_CSV_URL else NATURA_CANDIDATES):
        try:
            r = requests.get(url, headers=UA, timeout=300)
        except requests.RequestException as exc:
            print(f"{url}: {exc}")
            continue
        print(f"{url}: HTTP {r.status_code}")
        if r.status_code == 200 and b"SITECODE" in r.content[:4000].upper():
            save_raw("natura2000", url.rsplit("/", 1)[1], r.content)
            return r.content.decode("utf-8-sig", errors="replace"), url.rsplit("/", 1)[1]
    raise RuntimeError("No Natura 2000 CSV found. Set NATURA_CSV_URL to the NATURA2000SITES.csv of the newest EEA release.")


def load_natura():
    text, natura_source = natura_text()
    dialect = csv.Sniffer().sniff(text[:5000], delimiters=",;\t|")
    reader = csv.DictReader(io.StringIO(text), dialect=dialect)
    reader.fieldnames = [h.strip().upper() for h in reader.fieldnames]
    NATURA_FIELDS = ["COUNTRY_CODE", "SITECODE", "SITENAME", "SITETYPE", "AREAHA", "MARINE_AREA_PERCENTAGE", "LONGITUDE", "LATITUDE"]
    missing = [k for k in NATURA_FIELDS if k not in reader.fieldnames]
    if missing:
        print("columns not in this release (left empty):", missing)
    natura_rows = [
        [row.get(k) for k in NATURA_FIELDS] + [natura_source]
        for row in reader
        if (row.get("COUNTRY_CODE") or row.get("SITECODE", "")[:2]) in COUNTRIES
    ]
    to_bronze(natura_rows, [k.lower() for k in NATURA_FIELDS] + ["source_file"], "bronze_natura2000_sites")

attempt("Natura 2000", load_natura)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Substations from OpenStreetMap
#
# One Overpass query per country: every `power=substation` with a `voltage` tag, as its centre point.
# Substations without a voltage tag are mostly small distribution stations and are left out.

# CELL ********************

OVERPASS = ["https://overpass-api.de/api/interpreter", "https://overpass.kumi.systems/api/interpreter"]


def overpass(name, cc, body):
    """One Overpass query for country cc; saved answer `<name>_<cc>.json` in CONTEXT_DIR for tests."""
    if CONTEXT_DIR:
        with open(f"{CONTEXT_DIR}/{name}_{cc}.json", encoding="utf-8") as f:
            return json.load(f)
    query = f'[out:json][timeout:600];area["ISO3166-1"="{cc}"][admin_level=2]->.a;{body}'
    for attempt_no in range(3):
        url = OVERPASS[attempt_no % len(OVERPASS)]
        try:
            r = requests.post(url, data={"data": query}, headers=UA, timeout=700)
            if r.status_code in (429, 504):
                raise requests.RequestException(f"HTTP {r.status_code}")
            r.raise_for_status()
            save_raw("osm", f"{name}_{cc}_{LOAD_DATE}.json", r.text)
            time.sleep(30)  # be gentle with the public Overpass servers
            return r.json()
        except requests.RequestException as exc:
            print(f"{name} {cc} {url} attempt {attempt_no + 1}: {exc}")
            time.sleep(60 * (attempt_no + 1))
    raise RuntimeError(f"Overpass API not reachable for {name} {cc}")


def substations(cc):
    return overpass("substations", cc, 'nwr["power"="substation"]["voltage"](area.a);out center tags;')


SUB_FIELDS = ["country", "osm_type", "osm_id", "lat", "lon", "voltage", "name", "operator", "substation", "ref"]
def load_substations():
    sub_rows = []
    for cc in COUNTRIES:
        elements = substations(cc).get("elements", [])
        for e in elements:
            tags, centre = e.get("tags", {}), e.get("center") or e
            sub_rows.append([cc, e.get("type"), e.get("id"), centre.get("lat"), centre.get("lon"), tags.get("voltage"),
                             tags.get("name"), tags.get("operator"), tags.get("substation"), tags.get("ref")])
        print(f"{cc}: {len(elements):,} substations with a voltage tag")
    to_bronze(sub_rows, SUB_FIELDS, "bronze_osm_substations")

attempt("OSM substations", load_substations)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Region outlines (GISCO NUTS 2024)

# CELL ********************

GISCO = "https://gisco-services.ec.europa.eu/distribution/v2/nuts/geojson/"


def nuts(level):
    if CONTEXT_DIR:
        with open(f"{CONTEXT_DIR}/nuts_{level}.geojson", encoding="utf-8") as f:
            return json.load(f)
    for scale in ("20M", "60M"):
        url = f"{GISCO}NUTS_RG_{scale}_2024_4326_LEVL_{level}.geojson"
        r = requests.get(url, headers=UA, timeout=300)
        print(f"{url}: HTTP {r.status_code}")
        if r.status_code == 200:
            save_raw("gisco", url.rsplit("/", 1)[1], r.text)
            return r.json()
    raise RuntimeError(f"GISCO NUTS level {level} not reachable")


NUTS_FIELDS = ["nuts_id", "level", "country", "name", "geometry"]
def load_nuts():
    nuts_rows = []
    for level in (1, 2):
        for feat in nuts(level)["features"]:
            p = feat["properties"]
            cc = p.get("CNTR_CODE") or p.get("NUTS_ID", "")[:2]
            if cc in COUNTRIES:
                nuts_rows.append([p.get("NUTS_ID"), level, cc, p.get("NAME_LATN") or p.get("NUTS_NAME"), json.dumps(feat["geometry"])])
    to_bronze(nuts_rows, NUTS_FIELDS, "bronze_nuts_regions")

attempt("GISCO NUTS regions", load_nuts)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Municipalities and built plants from OpenStreetMap (Austria, Italy)
#
# Germany has the MaStR with coordinates per unit. Austria and Italy have no public register with coordinates,
# so built plants come from OpenStreetMap: every `power=plant` and every single wind turbine
# (`power=generator` + `generator:source=wind`). Municipalities give UVP projects and Terna requests a place.

# CELL ********************

def load_osm():
    MAP_COUNTRIES = ["AT", "IT"]
    MUN_FIELDS = ["country", "osm_ref", "name", "ref", "lat", "lon"]
    PLANT_FIELDS = ["country", "osm_ref", "kind", "lat", "lon", "source", "method", "output", "name", "operator", "start_date"]
    mun_rows, plant_rows = [], []
    for cc in MAP_COUNTRIES:
        muns = overpass("osm_municipalities", cc, 'rel["boundary"="administrative"]["admin_level"="8"](area.a);out center tags;').get("elements", [])
        for e in muns:
            t, c = e.get("tags", {}), e.get("center") or e
            mun_rows.append([cc, f"{e.get('type')}/{e.get('id')}", t.get("name"), t.get("ref:at:gkz") or t.get("ref:ISTAT") or t.get("ref"), c.get("lat"), c.get("lon")])
        plants = overpass("osm_plants", cc, 'nwr["power"="plant"](area.a);out center tags;node["power"="generator"]["generator:source"="wind"](area.a);out tags;').get("elements", [])
        for e in plants:
            t, c = e.get("tags", {}), e.get("center") or e
            turbine = t.get("power") == "generator"
            plant_rows.append([
                cc, f"{e.get('type')}/{e.get('id')}", "turbine" if turbine else "plant", c.get("lat"), c.get("lon"),
                t.get("generator:source") if turbine else t.get("plant:source"),
                t.get("generator:method") if turbine else t.get("plant:method"),
                t.get("generator:output:electricity") if turbine else t.get("plant:output:electricity"),
                t.get("name"), t.get("operator"), t.get("start_date"),
            ])
        print(f"{cc}: {len(muns):,} municipalities, {len(plants):,} plants and turbines")
    to_bronze(mun_rows, MUN_FIELDS, "bronze_osm_municipalities")
    to_bronze(plant_rows, PLANT_FIELDS, "bronze_osm_plants")

attempt("OSM municipalities and plants (AT, IT)", load_osm)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Summary

# CELL ********************

if FAILED:
    print("Sources that failed (the others were loaded):")
    for f in FAILED:
        print("  " + f)
    if len(FAILED) == 4:
        raise RuntimeError("All context sources failed: " + " | ".join(FAILED))
else:
    print("All context sources loaded.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
