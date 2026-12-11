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
    ]),
    "Accumuli_Municipality": (MUNI_COLS, [
        ["PUGLIA", "BRINDISI", "BRINDISI", "Accumuli", "Accumulo stand-alone", "Progetti in valutazione", 4690.41368],
    ]),
}
for name, (cols, data) in answers.items():
    with open(f"{out}/terna/{name}.json", "w", encoding="utf-8") as f:
        json.dump({"Columns": cols, "Count": len(data), "Data": data, "LastDate": LAST}, f)

uvp = {
    "source": "Umweltbundesamt, UVP-Datenbank",
    "scraped_at": "2026-12-01T03:17:00+00:00",
    "count": 4,
    "projects": [
        {"list_title": "Windpark Höflein 2", "title": "", "capacity": "Gesamtnennleistung 14,4 MW", "states": "Niederösterreich",
         "municipalities": "2465 Höflein; 2460 Bruck an der Leitha", "legal_basis": "UVP-G 2000 Anhang 1 Ziffer 6",
         "project_type": "Energiewirtschaft", "procedure_status": "laufend", "procedure_step": "Einbringung des Genehmigungsantrages",
         "applicant": "EVN Naturkraft GmbH", "filing_dates": ["2026-03-06"], "decision_text": "Keine Einträge gefunden."},
        {"list_title": "Windpark Sandl, Sandl", "capacity": "Engpassleistung 1.200 kW", "states": "Oberösterreich",
         "legal_basis": "UVP-G 2000 Anhang 1 Ziffer 6", "procedure_status": "abgeschlossen", "procedure_step": "Entscheidung",
         "applicant": "", "filing_dates": [], "decision_text": "Bescheid genehmigt 2025-05-12"},
        {"list_title": "Pumpspeicherkraftwerk Ebensee", "capacity": "Turbinenleistung 170 MW", "states": "Oberösterreich",
         "legal_basis": "UVP-G 2000 Anhang 1 Ziffer 30", "procedure_status": "abgeschlossen", "procedure_step": "Entscheidung",
         "applicant": "Energie AG Oberösterreich Erzeugung GmbH", "decision_text": "Bescheid genehmigt 2024-02-01"},
        {"list_title": "Windpark Zurück", "capacity": "30 MW", "states": "Burgenland", "legal_basis": "UVP-G 2000 Anhang 1 Ziffer 6",
         "procedure_status": "abgeschlossen", "procedure_step": "Entscheidung", "applicant": "Wind Test GmbH",
         "decision_text": "Antrag zurückgezogen 2025-01-10"},
    ],
}
with open(f"{out}/uvpdb.json", "w", encoding="utf-8") as f:
    json.dump(uvp, f, ensure_ascii=False)
print("country fixtures written to", out)
