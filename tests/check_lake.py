"""Assert the expected lake state after two fixture months (see make_mastr_fixture.py)."""
from __future__ import annotations

import os
import sys

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

root = os.path.abspath(os.environ.get("LAKE_ROOT", "lake"))
spark = configure_spark_with_delta_pip(
    SparkSession.builder.master("local[*]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
).getOrCreate()


def t(name):
    return spark.read.format("delta").load(f"{root}/Tables/{name}")


failures = []


def check(label, ok):
    print(("OK   " if ok else "FAIL ") + label)
    if not ok:
        failures.append(label)


bronze_wind = t("bronze_mastr_einheitenwind")
check("bronze keeps both months", {r[0] for r in bronze_wind.select("load_date").distinct().collect()} == {"20261101", "20261201"})
check("bronze wind month 1 has 3 rows (two XML files)", bronze_wind.where("load_date = '20261101'").count() == 3)

units = t("silver_units")
check("silver_units is month 2 snapshot", units.select("snapshot_date").distinct().count() == 1 and units.count() == 7)
check("status decoded", units.where("unit_id = 'W2'").first()["status"] == "In Betrieb")
check("state decoded", units.where("unit_id = 'W2'").first()["state"] == "Brandenburg")
check("storage type decoded", units.where("unit_id = 'P1'").first()["storage_technology"] == "Pumpspeicher")

hist = t("silver_units_history")
w2 = hist.where("unit_id = 'W2'").orderBy("valid_from").collect()
check("W2 has two versions", len(w2) == 2)
check("W2 old version closed", w2[0]["is_current"] is False and str(w2[0]["valid_to"]) == "2026-12-01")
s2 = hist.where("unit_id = 'S2'").collect()
check("S2 removed from register is closed", len(s2) == 1 and s2[0]["is_current"] is False)
check("B2 new in month 2", hist.where("unit_id = 'B2' AND is_current").count() == 1)
check("W1 unchanged keeps one version", hist.where("unit_id = 'W1'").count() == 1)

ops = t("silver_operators")
check("no natural persons in operators", ops.where("operator_id = 'ABR3'").count() == 0 and ops.count() == 2)

trans = t("gold_status_transitions")
row = trans.where("technology = 'wind' AND from_status = 'In Planung' AND to_status = 'In Betrieb'").collect()
check("gold transition planning to operation for W2", len(row) == 1 and row[0]["units"] == 1)

projects = t("gold_projects")
check("gold_projects only in planning >= 1 MW", projects.where("status <> 'In Planung'").count() == 0 and projects.where("unit_id = 'S2'").count() == 0)
check("gold_projects joins permit", projects.where("unit_id = 'W3'").first()["authority"] == "GAA Oldenburg")

check("JSON export written", os.path.exists(f"{root}/Files/exports/gold_pipeline_by_state.json"))

# ---------- Austria and Italy (make_country_fixtures.py) ----------
it = t("silver_it_connections")
check("IT stages mapped", {r[0] for r in it.where("level = 'Region'").select("stage").distinct().collect()} == {"requested", "grid_review", "grid_approved", "grid_contract"})
check("IT stage names are case-insensitive", it.where("source_category = 'Pompaggio Misto'").first()["technology"] == "storage_pumped")
check("IT pumped storage", it.where("source_category = 'Pompaggio puro'").first()["technology"] == "storage_pumped")
check("IT as-of date from the API", str(it.first()["as_of"]) == "2026-10-31")

at = t("silver_at_projects")
dk = at.where("name = 'Windpark Dürnkrut IV'").first()
check("AT total capacity read from summary (93,8 MW, not 5.6 per turbine)", dk["mw"] == 93.8 and dk["technology"] == "wind" and dk["stage"] == "permitted")
check("AT old approval left out of the pipeline", at.where("name = 'Windpark Alt'").first()["stage"] == "approved_earlier")
check("AT pumped storage", at.where("name = 'Pumpspeicherkraftwerk Ebensee'").first()["technology"] == "storage_pumped")
hoef = at.where("name = 'Windpark Höflein 2'").first()
check("AT running procedure: 14,4 MW, permitting, filing date", hoef["mw"] == 14.4 and hoef["stage"] == "permitting" and str(hoef["filing_date"]) == "2026-03-06")
check("AT kW converted", at.where("name = 'Windpark Sandl, Sandl'").first()["mw"] == 1.2)

stages = t("gold_pipeline_stages")
check("gold stages has all three countries", {r[0] for r in stages.select("country").distinct().collect()} == {"AT", "DE", "IT"})
check("gold stages leaves out old AT approvals and gravel pits", stages.where("country = 'AT'").agg(F.sum('projects')).first()[0] == 4)
check("gold IT municipalities", t("gold_it_municipalities").count() == 3)
check("country export written", os.path.exists(f"{root}/Files/exports/gold_pipeline_stages.json"))

# ---------- Context layers and prices (make_context_fixtures.py) ----------
nat = t("silver_natura2000_sites")
check("Natura 2000: only AT, DE, IT", {r[0] for r in nat.select("country").distinct().collect()} == {"AT", "DE", "IT"} and nat.count() == 5)
check("Natura 2000: sea part removed", nat.where("site_code = 'DE2306301'").first()["land_area_ha"] == 5000.0)
check("Natura 2000: site placed in its region", nat.where("site_code = 'IT9120011'").first()["region_key"] == "puglia")
regs = t("silver_regions")
keys = {r["region_key"] for r in regs.collect()}
check("regions: DE by Land, AT and IT by NUTS 2", keys >= {"brandenburg", "berlin", "niederosterreich", "puglia"} and "ostosterreich" not in keys)
check("regions: Trentino-Alto Adige joins its two provinces", regs.where("region_key = 'trentinoaltoadige'").first()["nuts_ids"] == "ITH1,ITH2")
sub = t("silver_substations")
check("substations: highest voltage in kV", sub.where("osm_ref = 'node/1'").first()["max_voltage_kv"] == 380.0)
check("substations: point in the hole goes to Berlin", sub.where("osm_ref = 'node/11'").first()["region_key"] == "berlin")
check("substations: unreadable voltage stays empty", sub.where("osm_ref = 'node/23'").first()["max_voltage_kv"] is None)
rc = t("gold_region_context")
check("region context: pipeline joined (Puglia, Niederoesterreich)", rc.where("region_key = 'puglia'").first()["pipeline_mw"] > 0 and rc.where("region_key = 'niederosterreich'").first()["pipeline_mw"] > 0)
check("region context: Brandenburg storage pipeline", rc.where("region_key = 'brandenburg'").first()["pipeline_storage_mw"] >= 100)
check("region context: natura share between 0 and 1", rc.where("natura_share < 0 OR natura_share > 1").count() == 0)
sp = t("gold_price_spreads")
check("prices: all nine zones", sp.select("zone").distinct().count() == 9)
de = sp.where("zone = 'DE-LU'").first()
check("prices: negative hours counted", de["negative_hours"] > 0)
check("prices: battery margin positive", de["battery_2h_eur_per_mw"] > 0)
check("prices: licence kept per zone", "SMARD" in de["license_info"] and "internal" in sp.where("zone = 'IT-South'").first()["license_info"])
check("developers export written", os.path.exists(f"{root}/Files/exports/gold_developers.json"))
check("context exports written", all(os.path.exists(f"{root}/Files/exports/{n}") for n in ["gold_region_context.json", "gold_price_spreads.json", "regions.geojson", "substations.json", "natura_sites.json"]))

# ---------- Map points (12) ----------
mp = t("gold_map_points")
by = {(r["country"], r["source"]) for r in mp.select("country", "source").distinct().collect()}
check("map points from all four sources", {("DE", "MaStR"), ("AT", "UVP"), ("AT", "OSM"), ("IT", "Terna"), ("IT", "OSM")} <= by)
check("map: German unit keeps its own coordinates", mp.where("country = 'DE' AND lat = 52.3 AND lon = 14.5").count() == 1)
check("map: private operator stays anonymous", mp.where("country = 'DE' AND label IS NOT NULL").select("label").distinct().count() == mp.where("country = 'DE' AND label IS NOT NULL AND label IN ('Nordwind Projekt GmbH', 'Sonne und Speicher AG')").select("label").distinct().count())
check("map: UVP project placed at its municipality", mp.where("source = 'UVP' AND detail LIKE '%Dürnkrut%'").count() >= 1)
check("map: Terna requests placed at the comune", mp.where("source = 'Terna' AND label = 'Cerignola'").count() >= 1)
check("map: OSM wind farm dropped when turbines exist", mp.where("source = 'OSM' AND label = 'Windpark Test'").count() == 0)
check("map: OSM kW output converted", mp.where("source = 'OSM' AND country = 'IT' AND technology = 'wind'").first()["mw"] == 2.3)
check("map export written", os.path.exists(f"{root}/Files/exports/plants.json"))

sys.exit(1 if failures else 0)
