# Notebooks: one source, Databricks and Fabric

**Everything in one go (Databricks):** open `00_run_all` and click **Run all**. It runs 01 to 07 in order and reuses a MaStR zip that is already in the volume. Set `SKIP_DE = True` to run only AT and IT.

`notebooks/*.py` is the source of truth, in Databricks source format. `fabric/` is generated from it
(`python scripts/build_fabric.py`); CI fails if the two drift apart.

| Notebook | Layer | Writes |
| --- | --- | --- |
| `01_bronze_mastr` | Bronze | `bronze_mastr_<table>`: MaStR XML 1:1, all strings, partition `load_date` |
| `02_silver_units` | Silver | `silver_units`, `silver_units_history` (SCD2), `silver_operators`, `silver_permits` |
| `03_gold_pipeline` | Gold | `gold_pipeline_by_state`, `gold_projects`, `gold_status_transitions`, JSON in `exports/` |
| `04_bronze_it_terna` | Bronze | `bronze_it_terna_connections`: Terna connection requests (renewables, storage) per region and municipality |
| `05_bronze_at_uvp` | Bronze | `bronze_at_uvp_approved` (UVP_maps data), optional `bronze_at_uvp_running` (scraper snapshot) |
| `06_silver_at_it` | Silver | `silver_it_connections`, `silver_at_projects`, both with technology, MW and common `stage` |
| `07_gold_countries` | Gold | `gold_pipeline_stages` (AT, DE, IT), `gold_it_municipalities`, `gold_at_projects`, JSON in `exports/` |

Common stages: `requested` (grid connection asked for), `permitting`, `permitted`, `operating` (DE, AT).
Italy uses grid stages from Terna: `requested` (STMG), `grid_review` (Progetti in valutazione), `grid_approved` (nulla osta, Terna's technical approval, no building permit), `grid_contract` (STMD/Contratti).
Each country covers a different part: DE permitted and operating (MaStR), AT permitting and permitted (UVP),
IT requested to ready to build (Terna).

## Where things land

| | Databricks | Fabric | Local / CI |
| --- | --- | --- | --- |
| Tables | `<catalog>.epr.<table>` (Unity Catalog, default catalog of the workspace) | default lakehouse | `lake/Tables/<table>` |
| Files | volume `/Volumes/<catalog>/epr/files` | `/lakehouse/default/Files` | `lake/Files` |
| Parameters | widgets, job `base_parameters` | parameters cell, pipeline parameters | `--param` |

`CATALOG` empty means the workspace default catalog (Azure: usually named like the workspace, e.g. `dbw_databricks_sbx_swc`; Free Edition: `workspace`). To use another catalog, set `CATALOG` in the shared setup block of all three notebooks and run `build_fabric.py`.

## Databricks: first run

1. Workspace > Create > Git folder: `https://github.com/davenport22acc/energy-ai-index` (GitHub account linked under Settings > Linked accounts).
2. Open `notebooks/01_bronze_mastr`, attach serverless compute, set the widget `MAX_FILES_PER_TABLE` to `2`, Run all.
   The first cell installs `lxml`. Schema `epr` and volume `files` are created automatically.
3. Run `02_silver_units`, then `03_gold_pipeline`.
   Austria and Italy: run `04_bronze_it_terna`, `05_bronze_at_uvp`, `06_silver_at_it`, `07_gold_countries` (no parameters,
   a few minutes; 05 reads about 500 project records one by one).
4. Catalog Explorer > your catalog (printed by the setup cell) > `epr`: look at the tables, their history and lineage.
5. Full run: widget `MAX_FILES_PER_TABLE` = `0`.

If the download fails with a network error, the workspace blocks outbound internet (Free Edition allows only some domains).
Then upload the export zip into the volume (Catalog Explorer > volume `files` > Upload) and set the widget `MASTR_ZIP` to
`/Volumes/<catalog>/epr/files/<file>.zip`.

## Databricks: monthly job

`databricks.yml` defines the job `mastr-medallion`: DE (01, 02, 03) and AT/IT (04 and 05 in parallel, then 06), then 07.
Serverless, schedule paused. Deploy with the Databricks CLI (`databricks bundle deploy`) or create it by hand in Jobs & Pipelines.

## Local

```
pip install "pyspark==3.5.3" "delta-spark==3.2.1" lxml pyarrow requests
export LAKE_ROOT=$PWD/lake
python tests/make_mastr_fixture.py fixtures
python scripts/run_notebook.py notebooks/01_bronze_mastr.py --param MASTR_ZIP=fixtures/Gesamtdatenexport_20261101.zip --param LOAD_DATE='"20261101"'
python scripts/run_notebook.py notebooks/02_silver_units.py
python scripts/run_notebook.py notebooks/03_gold_pipeline.py
python tests/make_country_fixtures.py fixtures
python scripts/run_notebook.py notebooks/04_bronze_it_terna.py --param TERNA_JSON_DIR='"fixtures/terna"'
python scripts/run_notebook.py notebooks/05_bronze_at_uvp.py --param UVP_DIR='"fixtures/uvp"'
python scripts/run_notebook.py notebooks/06_silver_at_it.py
python scripts/run_notebook.py notebooks/07_gold_countries.py
```
