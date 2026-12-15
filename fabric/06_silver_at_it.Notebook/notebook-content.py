# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # 06 Silver: Austria and Italy
#
# Brings the two country sources into the same shape as the German units: technology, capacity in MW and a
# common **stage** of the pipeline. Each source sees a different part of the way to the grid:
#
# | Stage | Meaning | AT (UVP) | IT (Terna) | DE (MaStR) |
# | --- | --- | --- | --- | --- |
# | `requested` | grid connection asked for | | STMG da accettare, STMG accettate | |
# | `permitting` | in the permit procedure | procedure running (optional snapshot) | | |
# | `permitted` | permit granted | approved in the last three years | | In Planung |
# | `grid_review` | grid operator checks the connection project | | Progetti in valutazione | |
# | `grid_approved` | grid operator's technical approval, no building permit | | Progetti con nulla osta | |
# | `grid_contract` | detailed connection solution or contract | | STMD/Contratti | |
# | `operating` | in operation | | | In Betrieb |
#
# Italy's stages describe the grid connection process only, so they stay separate from the DE and AT permit stages.
#
# Writes `silver_it_connections` and `silver_at_projects` from the newest bronze load.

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


def newest(name):
    df = read_table(name)
    day = LOAD_DATE or df.agg(F.max("load_date")).first()[0]
    print(f"{name}: load {day}")
    return df.where(F.col("load_date") == day)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## silver_it_connections

# CELL ********************

# Terna stages describe the grid connection process, not the building permit. "nulla osta" is Terna's technical
# approval of the connection project, so Italy gets its own grid_* stages and is not mixed with DE/AT permits.
IT_STAGE = {
    "STMG da accettare": "requested", "STMG accettate": "requested", "Progetti in valutazione": "grid_review",
    "Progetti con nulla osta": "grid_approved", "STMD/Contratti": "grid_contract",
}
IT_TECH = {
    "Solare": "solar", "Eolico on-shore": "wind", "Eolico off-shore": "wind_offshore", "Idroelettrico": "hydro",
    "Geotermico": "other", "Biomasse": "other", "Accumulo stand-alone": "storage", "Integrato a solare": "storage",
    "Integrato a eolico": "storage", "Pompaggio puro": "storage_pumped", "Pompaggio misto": "storage_pumped",
}


def mapped(column, mapping, default="other"):
    """Case-insensitive lookup (Terna writes e.g. "Pompaggio Misto" and "Pompaggio puro")."""
    e, c = None, F.lower(F.trim(F.col(column)))
    for k, v in mapping.items():
        e = (F.when(c == k.lower(), v) if e is None else e.when(c == k.lower(), v))
    return e.otherwise(default)


it = newest("bronze_it_terna_connections")
silver_it = it.select(
    F.lit("IT").alias("country"),
    "level",
    F.initcap("region").alias("region"),
    F.initcap("province").alias("province"),
    F.initcap("municipality").alias("municipality"),
    F.col("fonte").alias("source_category"),
    mapped("fonte", IT_TECH).alias("technology"),
    F.col("connection_stage").alias("source_stage"),
    mapped("connection_stage", IT_STAGE, "unknown").alias("stage"),
    F.col("mw").cast("double").alias("mw"),
    F.col("requests").cast("int").alias("requests"),
    F.to_date("as_of").alias("as_of"),
    F.to_date("load_date", "yyyyMMdd").alias("snapshot_date"),
)
write_table(silver_it, "silver_it_connections")
silver_it.where("level = 'Region'").groupBy("technology", "stage").agg(F.round(F.sum("mw")).alias("mw")).orderBy("technology", "stage").show(40, False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## silver_at_projects

# CELL ********************

def to_mw(column, pattern):
    """First capacity in the text that matches the pattern, in MW. Handles "14,4 MW", "1.200 kW" and "93.8 MW"."""
    c = F.coalesce(F.col(column), F.lit(""))
    num = F.regexp_extract(c, pattern, 1)
    unit = F.regexp_extract(c, pattern, 2)
    norm = (
        F.when(num.contains(","), F.regexp_replace(F.regexp_replace(num, r"\.", ""), ",", "."))
        .when(num.rlike(r"^[0-9]{1,3}(\.[0-9]{3})+$"), F.regexp_replace(num, r"\.", ""))
        .otherwise(num)
    )
    factor = F.when(F.upper(unit) == "GW", 1000).when(F.upper(unit) == "KW", 0.001).otherwise(1)
    return F.when(num != "", F.round(norm.cast("double") * factor, 3))


TOTAL = r"(?i)gesamt\w*leistung\D{0,40}?([0-9][0-9.,]*)\s*(GW|MW|kW)"
ANY = r"([0-9][0-9.,]*)\s*(GW|MW|kW)\b"


def technology_of(text):
    t = F.lower(text)
    return (
        F.when(t.rlike(r"ziffer 6\b|wind"), "wind")
        .when(t.rlike(r"photovoltaik|agri-?pv|\bpv\b|solar"), "solar")
        .when(t.rlike(r"pumpspeicher"), "storage_pumped")
        .when(t.rlike(r"batterie|stromspeicher|energiespeicher"), "storage")
        .when(t.rlike(r"ziffer 30|wasserkraft|kraftwerk"), "hydro")
        .when(t.rlike(r"leitung|kv|umspannwerk|ziffer 16"), "grid")
        .otherwise("other")
    )


ap = newest("bronze_at_uvp_approved")
snap_year = F.year(F.to_date("load_date", "yyyyMMdd"))
year = F.col("year").cast("int")
approved = ap.select(
    F.trim("title").alias("name"),
    technology_of(F.concat_ws(" ", "title", "legal_basis")).alias("technology"),
    F.coalesce(to_mw("summary", TOTAL), to_mw("summary", ANY)).alias("mw"),
    F.trim(F.split(F.coalesce("states", F.lit("")), ";")[0]).alias("region"),
    "municipalities",
    F.lit(None).cast("string").alias("applicant"),
    "legal_basis",
    F.col("status").alias("procedure_status"),
    # Approved within the last three years: probably not built yet. Older approvals are left out of the pipeline.
    F.when((F.col("status") == "bewilligt") & (year >= snap_year - 3), "permitted")
    .when(F.col("status") == "bewilligt", "approved_earlier")
    .otherwise("other").alias("stage"),
    year.alias("decision_year"),
    F.lit(None).cast("date").alias("filing_date"),
    F.lit("approved").alias("source"),
    F.to_date("load_date", "yyyyMMdd").alias("snapshot_date"),
)

parts = [approved]
if table_exists("bronze_at_uvp_running"):
    run = newest("bronze_at_uvp_running")
    run_name = F.coalesce(F.when(F.trim("title") != "", F.trim("title")), F.trim("list_title"))
    parts.append(
        run.where(F.lower("procedure_status").contains("laufend")).select(
            run_name.alias("name"),
            technology_of(F.concat_ws(" ", run_name, "legal_basis")).alias("technology"),
            F.coalesce(to_mw("capacity", TOTAL), to_mw("capacity", ANY)).alias("mw"),
            F.trim(F.split(F.coalesce("states", F.lit("")), ";")[0]).alias("region"),
            "municipalities",
            "applicant",
            "legal_basis",
            "procedure_status",
            F.lit("permitting").alias("stage"),
            F.lit(None).cast("int").alias("decision_year"),
            F.to_date(F.array_min(F.split(F.regexp_replace(F.coalesce("filing_dates", F.lit("")), " ", ""), ";")), "yyyy-MM-dd").alias("filing_date"),
            F.lit("running").alias("source"),
            F.to_date("load_date", "yyyyMMdd").alias("snapshot_date"),
        )
    )

silver_at = parts[0]
for p in parts[1:]:
    silver_at = silver_at.unionByName(p)
# One row per project name; an approval wins over an older running entry of the same name.
w = Window.partitionBy(F.lower("name")).orderBy(F.when(F.col("source") == "approved", 0).otherwise(1))
silver_at = (
    silver_at.withColumn("_r", F.row_number().over(w)).where("_r = 1").drop("_r")
    .withColumn("project_id", F.sha2(F.lower("name"), 256).substr(1, 16))
    .withColumn("country", F.lit("AT"))
)
write_table(silver_at, "silver_at_projects")
silver_at.groupBy("technology", "stage").agg(F.count("*").alias("projects"), F.round(F.sum("mw")).alias("mw")).orderBy("technology", "stage").show(40, False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Data quality

# CELL ********************

checks = {
    "IT: every stage known": silver_it.where("stage = 'unknown'").count() == 0,
    "IT: MW present and not negative": silver_it.where("mw IS NULL OR mw < 0").count() == 0,
    "AT: every project has a name": silver_at.where("name IS NULL OR name = ''").count() == 0,
    "AT: MW not negative": silver_at.where("mw < 0").count() == 0,
}
for label, ok in checks.items():
    print(("ok   " if ok else "FAIL ") + label)
if not all(checks.values()):
    raise AssertionError("Data quality checks failed")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
