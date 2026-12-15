"""Small saved answers for the AT and IT notebooks: Terna API pages and one UVP database snapshot."""
from __future__ import annotations

import json
import os
import sys

out = sys.argv[1] if len(sys.argv) > 1 else "fixtures"
os.makedirs(f"{out}/terna", exist_ok=True)
LAST = "/Date(1793401200000+0100)/"  # 31 Oct 2026

REGION_COLS = {"Regione": "String", "Tipo Impianto": "String", "Fonte": "String", "Stato Connessione": "String", "Potenza (MW)": "Number", "Numero Pratiche": "Number"}
MUNI_COLS = {"Regione": "String", "Provincia": "String", "Comune": "String", "Tipo Impianto": "String", "Fonte": "String", "Stato Connessione": "String", "Potenza (MW)": "Number"}

answers = {
    "FER_Region": (REGION_COLS, [
        ["PUGLIA", "FER", "Solare", "Progetti con nulla osta", 19065.71425, 440],
        ["PUGLIA", "FER", "Eolico on-shore", "STMG accettate", 7328.6, 150],
        ["SICILIA", "FER", "Eolico off-shore", "Progetti in valutazione", 3183.25, 5],
        ["SICILIA", "FER", "Solare", "STMD/Contratti", 4794.90016, 70],
    ]),
    "FER_Municipality": (MUNI_COLS, [
        ["PUGLIA", "BRINDISI", "BRINDISI", "FER", "Solare", "Progetti con nulla osta", 500.5],
        ["PUGLIA", "FOGGIA", "CERIGNOLA", "FER", "Eolico on-shore", "STMG accettate", 320.0],
    ]),
    "Accumuli_Region": (REGION_COLS, [
        ["PUGLIA", "Accumuli", "Accumulo stand-alone", "Progetti in valutazione", 9000.0, 60],
        ["SARDEGNA", "Accumuli", "Pompaggio puro", "STMG da accettare", 1200.0, 3],
        ["SICILIA", "Accumuli", "Pompaggio Misto", "STMG accettate", 300.0, 1],
    ]),
    "Accumuli_Municipality": (MUNI_COLS, [
        ["PUGLIA", "BRINDISI", "BRINDISI", "Accumuli", "Accumulo stand-alone", "Progetti in valutazione", 4690.41368],
    ]),
}
for name, (cols, data) in answers.items():
    with open(f"{out}/terna/{name}.json", "w", encoding="utf-8") as f:
        json.dump({"Columns": cols, "Count": len(data), "Data": data, "LastDate": LAST}, f)

os.makedirs(f"{out}/uvp/info", exist_ok=True)
mapsdata = {
    "02 0571": {"v2id": 571, "province": "N", "year": 2025, "title": "Windpark Dürnkrut IV", "type": 23},
    "02 0100": {"v2id": 100, "province": "O", "year": 2010, "title": "Windpark Alt", "type": 23},
    "02 0200": {"v2id": 200, "province": "O", "year": 2024, "title": "Pumpspeicherkraftwerk Ebensee", "type": 22},
    "02 0300": {"v2id": 300, "province": "N", "year": 2025, "title": "Kiesgrube Test", "type": 2},
}
info = {
    571: {"titel": "Windpark Dürnkrut IV", "art": "Neues Vorhaben", "typ": "Energiewirtschaft", "status": "bewilligt",
          "bundeslaender": ["Niederösterreich"], "standortGemeinden": ["2263 Dürnkrut", "2264 Jedenspeigen"],
          "rechtsGrundlagen": ["UVP-G 2000 Anhang 1 Ziffer 6"], "year": 2025,
          "zusammenFassung": "16 x Vestas V150-5.6 MW. Der geplante Windpark hat eine Gesamtnennleistung von 93,8 MW."},
    100: {"titel": "Windpark Alt", "typ": "Energiewirtschaft", "status": "bewilligt", "bundeslaender": ["Oberösterreich"],
          "rechtsGrundlagen": ["UVP-G 2000 Anhang 1 Ziffer 6"], "year": 2010, "zusammenFassung": "Leistung 20 MW"},
    200: {"titel": "Pumpspeicherkraftwerk Ebensee", "typ": "Energiewirtschaft", "status": "bewilligt", "bundeslaender": ["Oberösterreich"],
          "rechtsGrundlagen": ["UVP-G 2000 Anhang 1 Ziffer 30"], "year": 2024, "zusammenFassung": "Turbinenleistung 170 MW"},
    300: {"titel": "Kiesgrube Test", "typ": "Bergbau", "status": "bewilligt", "bundeslaender": ["Niederösterreich"], "year": 2025,
          "rechtsGrundlagen": ["UVP-G 2000 Anhang 1 Ziffer 25"], "zusammenFassung": "Abbau"},
}
with open(f"{out}/uvp/mapsdata.json", "w", encoding="utf-8") as f:
    json.dump(mapsdata, f, ensure_ascii=False)
for k, v in info.items():
    with open(f"{out}/uvp/info/{k}.json", "w", encoding="utf-8") as f:
        json.dump([v], f, ensure_ascii=False)

running = {
    "source": "Umweltbundesamt, UVP-Datenbank",
    "scraped_at": "2026-12-01T03:17:00+00:00",
    "count": 2,
    "projects": [
        {"list_title": "Windpark Höflein 2", "title": "", "capacity": "Gesamtnennleistung 14,4 MW", "states": "Niederösterreich",
         "municipalities": "2465 Höflein; 2460 Bruck an der Leitha", "legal_basis": "UVP-G 2000 Anhang 1 Ziffer 6",
         "procedure_status": "laufend", "procedure_step": "Einbringung des Genehmigungsantrages",
         "applicant": "EVN Naturkraft GmbH", "filing_dates": ["2026-03-06"], "decision_text": ""},
        {"list_title": "Windpark Sandl, Sandl", "capacity": "Engpassleistung 1.200 kW", "states": "Oberösterreich",
         "legal_basis": "UVP-G 2000 Anhang 1 Ziffer 6", "procedure_status": "laufend", "applicant": "", "filing_dates": []},
    ],
}
with open(f"{out}/uvp/running.json", "w", encoding="utf-8") as f:
    json.dump(running, f, ensure_ascii=False)
print("country fixtures written to", out)
