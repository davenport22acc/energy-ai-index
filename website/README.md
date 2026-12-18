# Website: Energy Pipeline Radar

Statische Seite ohne Build-Schritt: `index.html`, `style.css`, `app.js`. Oben eine 3D-Karte (deck.gl, WebGL) mit einer Scroll-Tour durch die drei Länder, darunter die Detailabschnitte. deck.gl, die Ländergrenzen (Natural Earth) und die Schrift Inter liegen in `vendor/` und `data/`, die Seite lädt nichts von fremden Servern.

## Daten

Die Seite liest die Gold-Exporte aus `data/`. Fehlt eine Datei, blendet sie den Abschnitt aus und zeigt einen Hinweis.

| Datei | Notebook | Abschnitt |
| --- | --- | --- |
| `gold_pipeline_stages.json` | 07 | Kennzahlen, Pipeline nach Stufe (Pflicht) |
| `countries.geojson` | liegt bei (Natural Earth) | Länderumrisse, solange keine Regionen da sind |
| `regions.geojson` | 11 | 3D-Säulen je Region statt je Land (braucht den vollen `gold_pipeline_stages.json` mit Regionen) |
| `substations.json`, `natura_sites.json` | 11 | Kartenebenen Umspannwerke und Natura 2000 |
| `plants.json` | 12 | Jede Anlage als Punkt: DE aus dem MaStR (ab 100 kW, eigene Koordinaten), AT und IT gebaute Anlagen aus OpenStreetMap, Pipeline je Gemeinde (UVP, Terna). Weit weg 3D-Waben, nah einzelne Punkte |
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
