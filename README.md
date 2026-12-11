# Energy Pipeline Radar (accilium)

Public website showing which wind, PV and storage projects are being developed in Austria, Germany and Italy, who develops them, when they are likely to connect, and where battery storage pays off. Built as a learning project (data engineering, data science, agentic coding) on Databricks and Microsoft Fabric: one notebook source in `notebooks/`, Fabric version generated into `fabric/`. Start with `notebooks/README.md`.

Plan: Claude Doc "Energy Pipeline Radar: Plan".

## Modules

- **A Pipeline Radar**: registers, auctions, permits, grid capacity. AI extracts projects from permit documents and resolves project companies to developers.
- **B BESS Siting**: price spreads per bidding zone (ENTSO-E, GME) combined with free grid capacity.

## Sources (phase 0)

| Source | Country | Status |
| --- | --- | --- |
| Marktstammdatenregister (DL-DE-BY-2.0) | DE | Medallion notebooks `notebooks/01` to `03`, monthly |
| Terna Econnextion: grid connection requests per region and municipality, renewables and storage | IT | `notebooks/04`, monthly |
| UVP database (Umweltbundesamt): approved projects via the UVP_maps data | AT | `notebooks/05`, monthly |
| UVP database: running procedures, browser run on GitHub (`scripts/scrape_uvpdb.py`), optional | AT | blocked by HTTP 429 from GitHub so far |
| BNetzA auction results | DE | next |
| Terna MACSE results | IT | next |
| Free grid capacity per substation (quarterly PDFs) | AT | next |
| ENTSO-E Transparency prices | AT, DE, IT | needs API token |

## Roadmap (agreed 11 Dec 2026)

1. **MaStR complete (DE).** Full run of notebooks 01 to 03 in Databricks, then the monthly job.
2. **Other countries.** Check and add AT and IT sources for the pipeline radar.
3. **Good and easy extra sources.**
   - Natura 2000 (EEA): protected areas as no-go zones for wind and PV, AT, DE, IT.
   - OpenStreetMap substations and lines (Geofabrik energy export, ODbL): distance to grid.
   - GISCO / NUTS boundaries: one map level for all three countries on the website.
   - GLEIF LEI and parent relationships: resolve project companies to developer groups (first AI block).
   - Energy-Charts API: prices and spreads per country for module B.
   - TED tenders: public PV, wind and storage tenders as early signals.
4. **Later, the ambitious ones.**
   - Copernicus Sentinel imagery: AI spots construction progress before the register does.
   - GBIF species records: e.g. red kite sightings as a wind permit risk.
   - PVGIS solar yield, geocoding (Photon, OpenPLZ), data.europa.eu search, Kohesio EU-funded projects.

Source list for steps 3 and 4: Andreas Ostheimer, "45 data sources for Europe" (X, 11 Dec 2026). Every source gets its licence checked before it is built in.

## Backlog (optimise later, as of 11 Dec 2026)

Steps 1 and 2 of the roadmap are built. Open items:

- **AT running procedures:** `scripts/scrape_uvpdb.py` is blocked by HTTP 429 from GitHub runners. Options: run it from Databricks or locally, or slow it down further.
- **AT capacity:** AI extraction of developer, turbine type and MW from the UVP summaries (regex only today).
- **DE:** BNetzA auction results as a stage between permitted and operating.
- **IT:** MACSE storage auctions; Terna has no history, so keep the monthly snapshots.
- **AT grid:** grid capacity PDFs of the DSOs (free capacity per substation).
- **Structure:** split `06_silver_at_it` into one notebook per country (latest when a fourth country is added).
- **Ops:** unpause the monthly Databricks job once a full run is confirmed.
- Roadmap steps 3 and 4 above.

## Run

Automatic: GitHub Actions runs `ingest-mastr` monthly and on every push to `src/epr/ingest/mastr.py`. Parquet files are attached to the run as an artifact, the summary lands in `data/reports/mastr_summary.md`.

Locally:

```
pip install -e .
python -m epr.ingest.mastr out
```

The first local run downloads the full MaStR export (several GB) and takes a while.

## Rules

- Only open, official or regulatory data. No job boards or commercial portals.
- No persons. Companies and project companies only.

## Legacy

`legacy/` holds the earlier job-postings prototype (Energy AI Index). Its workflow is disabled.
