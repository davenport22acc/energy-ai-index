"""Saved answers for notebooks 08 to 11: Natura 2000 CSV, Overpass substations, GISCO NUTS, Energy-Charts prices.

Usage: python tests/make_context_fixtures.py fixtures
Writes fixtures/context/ and fixtures/prices/. Regions are simple rectangles, Brandenburg has Berlin as a hole.
"""
from __future__ import annotations

import csv
import json
import math
import os
import sys
from datetime import datetime, timedelta, timezone

out = sys.argv[1] if len(sys.argv) > 1 else "fixtures"
ctx, px = f"{out}/context", f"{out}/prices"
os.makedirs(ctx, exist_ok=True)
os.makedirs(px, exist_ok=True)


def box(x0, y0, x1, y1):
    return [[x0, y0], [x1, y0], [x1, y1], [x0, y1], [x0, y0]]


def feature(nuts_id, cc, name, rings, multi=False):
    geom = {"type": "MultiPolygon", "coordinates": [rings]} if multi else {"type": "Polygon", "coordinates": rings}
    return {"type": "Feature", "properties": {"NUTS_ID": nuts_id, "CNTR_CODE": cc, "NAME_LATN": name}, "geometry": geom}


berlin = box(13.0, 52.3, 13.8, 52.7)
level1 = [
    feature("DE4", "DE", "Brandenburg", [box(12.0, 51.0, 15.0, 54.0), berlin[::-1]]),
    feature("DE3", "DE", "Berlin", [berlin]),
    feature("DE9", "DE", "Niedersachsen", [box(7.0, 51.5, 11.0, 54.0)], multi=True),
    feature("AT1", "AT", "Ostösterreich", [box(15.0, 47.0, 17.0, 49.0)]),
    feature("FR1", "FR", "Ile-de-France", [box(2.0, 48.5, 3.0, 49.0)]),
]
level2 = [
    feature("AT12", "AT", "Niederösterreich", [box(15.0, 47.5, 17.0, 49.0)]),
    feature("AT31", "AT", "Oberösterreich", [box(13.0, 47.5, 15.0, 49.0)]),
    feature("DE40", "DE", "Brandenburg", [box(12.0, 51.0, 15.0, 54.0)]),
    feature("ITF4", "IT", "Puglia", [box(15.0, 40.0, 18.5, 42.0)]),
    feature("ITG1", "IT", "Sicilia", [box(12.0, 36.6, 15.6, 38.3)]),
    feature("ITH1", "IT", "Provincia Autonoma di Bolzano/Bozen", [box(10.5, 46.2, 12.5, 47.1)]),
    feature("ITH2", "IT", "Provincia Autonoma di Trento", [box(10.5, 45.7, 12.0, 46.2)]),
]
for level, feats in ((1, level1), (2, level2)):
    with open(f"{ctx}/nuts_{level}.geojson", "w", encoding="utf-8") as f:
        json.dump({"type": "FeatureCollection", "features": feats}, f, ensure_ascii=False)

# Natura 2000: comma separated, a name with a comma, one French site (dropped), one without coordinates.
with open(f"{ctx}/natura2000_sites.csv", "w", encoding="utf-8-sig", newline="") as f:
    w = csv.writer(f)
    w.writerow(["COUNTRY_CODE", "SITECODE", "SITENAME", "SITETYPE", "DATE_COMPILATION", "AREAHA", "MARINE_AREA_PERCENTAGE", "LONGITUDE", "LATITUDE"])
    w.writerow(["AT", "AT1201000", "Donau-Auen, östlich von Wien", "C", "1995-06", "1000", "0", "16.5", "48.1"])
    w.writerow(["DE", "DE3450401", "Märkische Schweiz", "B", "2004-11", "5000", "0", "14.1", "52.6"])
    w.writerow(["DE", "DE2306301", "Wattenmeer Test", "A", "2001-01", "10000", "50", "8.0", "53.5"])
    w.writerow(["DE", "DE0000001", "Ohne Koordinaten", "B", "2001-01", "300", "", "", ""])
    w.writerow(["IT", "IT9120011", "Valle Ofanto", "C", "1995-06", "2000", "0", "16.0", "41.0"])
    w.writerow(["FR", "FR1100001", "Site français", "B", "1995-06", "700", "0", "2.5", "48.7"])


def node(i, lon, lat, voltage, name=None, op=None):
    return {"type": "node", "id": i, "lat": lat, "lon": lon, "tags": {"power": "substation", "voltage": voltage, "name": name or f"UW {i}", "operator": op or "Netz Test"}}


def way(i, lon, lat, voltage):
    return {"type": "way", "id": i, "center": {"lat": lat, "lon": lon}, "tags": {"power": "substation", "voltage": voltage}}


subs = {
    "AT": [node(1, 16.2, 48.1, "380000;110000", "UW Dürnrohr"), way(2, 14.0, 48.2, "110000"), node(3, 16.0, 48.0, "20000")],
    "DE": [node(11, 13.4, 52.5, "380000", "UW Berlin Mitte"), way(12, 14.5, 52.0, "220000;110000"), node(13, 8.5, 53.0, "110000")],
    "IT": [node(21, 16.5, 41.2, "380000"), node(22, 11.0, 46.0, "132000"), node(23, 13.0, 37.5, "unknown")],
}
for cc, elements in subs.items():
    with open(f"{ctx}/substations_{cc}.json", "w", encoding="utf-8") as f:
        json.dump({"version": 0.6, "elements": elements}, f, ensure_ascii=False)

# OpenStreetMap municipalities and plants for Austria and Italy.
def rel(i, name, lon, lat, ref):
    return {"type": "relation", "id": i, "center": {"lat": lat, "lon": lon}, "tags": {"boundary": "administrative", "admin_level": "8", "name": name, "ref": ref}}


def plant(i, lon, lat, source, output, name=None, kind="plant"):
    if kind == "turbine":
        return {"type": "node", "id": i, "lat": lat, "lon": lon, "tags": {"power": "generator", "generator:source": source, "generator:output:electricity": output}}
    return {"type": "way", "id": i, "center": {"lat": lat, "lon": lon}, "tags": {"power": "plant", "plant:source": source, "plant:output:electricity": output, **({"name": name} if name else {})}}


osm = {
    "AT": ([rel(101, "Dürnkrut", 16.85, 48.47, "30813"), rel(102, "Jedenspeigen", 16.87, 48.50, "30815"), rel(103, "Höflein", 16.78, 48.05, "30713"),
            rel(104, "Bruck an der Leitha", 16.78, 48.02, "30703")],
           [plant(201, 16.80, 48.40, "wind", "3 MW", kind="turbine"), plant(202, 16.50, 48.10, "solar", "12.5 MW", "Solarpark Test"),
            plant(203, 16.80, 48.41, "wind", "30 MW", "Windpark Test"), plant(204, 15.00, 47.80, "hydro", "45 MW", "Kraftwerk Test")]),
    "IT": ([rel(111, "Brindisi", 17.94, 40.63, "074001"), rel(112, "Cerignola", 15.90, 41.27, "071020")],
           [plant(211, 15.80, 41.20, "wind", "2300 kW", kind="turbine"), plant(212, 17.90, 40.60, "solar", "yes", "Parco Solare Test")]),
}
for cc, (muns, plants) in osm.items():
    with open(f"{ctx}/osm_municipalities_{cc}.json", "w", encoding="utf-8") as f:
        json.dump({"elements": muns}, f, ensure_ascii=False)
    with open(f"{ctx}/osm_plants_{cc}.json", "w", encoding="utf-8") as f:
        json.dump({"elements": plants}, f, ensure_ascii=False)

# Prices: 48 hourly values from 1 Dec 2026 00:00 UTC. A midday dip (negative in Germany) and an evening peak.
ZONES = ["DE-LU", "AT", "IT-North", "IT-Centre-North", "IT-Centre-South", "IT-South", "IT-Calabria", "IT-Sicily", "IT-Sardinia"]
start = datetime(2026, 12, 1, tzinfo=timezone.utc)
for zone in ZONES:
    base = {"DE-LU": 60, "AT": 70}.get(zone, 100)
    ts, price = [], []
    for h in range(48):
        t = start + timedelta(hours=h)
        local = (t.hour + 1) % 24
        p = base + 40 * math.sin((local - 12) / 24 * 2 * math.pi + math.pi / 2) * -1
        if zone == "DE-LU" and local in (12, 13):
            p = -5.0
        ts.append(int(t.timestamp()))
        price.append(round(p, 2))
    licence = "CC BY 4.0 (creativecommons.org/licenses/by/4.0) from Bundesnetzagentur | SMARD.de" if zone in ("DE-LU", "AT") else "Private and internal use only"
    with open(f"{px}/{zone}.json", "w", encoding="utf-8") as f:
        json.dump({"license_info": licence, "unix_seconds": ts, "price": price, "unit": "EUR / MWh", "deprecated": False}, f)

print("context fixtures written to", out)
