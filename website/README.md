# Website: Energy Pipeline Radar

Statische Seite ohne Build-Schritt: `index.html`, `style.css`, `app.js`. Leaflet und die Schrift Inter liegen in `vendor/`, die Seite lädt nichts von fremden Servern.

## Daten

Die Seite liest die Gold-Exporte aus `data/`. Fehlt eine Datei, blendet sie den Abschnitt aus und zeigt einen Hinweis.

| Datei | Notebook | Abschnitt |
| --- | --- | --- |
| `gold_pipeline_stages.json` | 07 | Kennzahlen, Pipeline nach Stufe (Pflicht) |
| `gold_region_context.json`, `regions.geojson` | 11 | Karte der Regionen |
| `gold_price_spreads.json` | 11 | Batterie-Marge (nur Preiszonen mit CC BY) |
| `gold_developers.json` | 03 | Wer macht was |
| `meta.json` | von Hand | Stand der Daten, z. B. `{"as_of": "2026-12-15"}` |

**Neue Daten einspielen:** In Databricks unter **Catalog > epr > Volumes > files > exports** die JSON-Dateien und `regions.geojson` herunterladen, in `website/data/` legen (oder Claude schicken) und `meta.json` auf das neue Datum setzen.

## Lokal ansehen

```
cd website
python3 -m http.server 8000
```

Dann im Browser `http://localhost:8000` öffnen. Ein Doppelklick auf `index.html` reicht nicht, der Browser lädt die Daten dann nicht.

## Vor dem Veröffentlichen klären

- Strompreise: nur Zonen mit CC BY 4.0 werden angezeigt, die Seite filtert das selbst.
- GISCO-Grenzen: Nutzungsbedingungen für eine kommerzielle Seite prüfen (© EuroGeographics).
- OpenStreetMap: Hinweis „© OpenStreetMap contributors“ steht auf der Karte.
- Freigabe des accilium-Brandings und Ablage des Logos als `assets/accilium_logo_white.svg`.
