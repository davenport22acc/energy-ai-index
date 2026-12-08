# Notebooks: one source, Databricks and Fabric

`notebooks/*.py` is the source of truth, in Databricks source format. `fabric/` is generated from it
(`python scripts/build_fabric.py`); CI fails if the two drift apart.

| Notebook | Layer | Writes |
| --- | --- | --- |
| `01_bronze_mastr` | Bronze | `bronze_mastr_<table>`: MaStR XML 1:1, all strings, partition `load_date` |
| `02_silver_units` | Silver | `silver_units`, `silver_units_history` (SCD2), `silver_operators`, `silver_permits` |
| `03_gold_pipeline` | Gold | `gold_pipeline_by_state`, `gold_projects`, `gold_status_transitions`, JSON in `exports/` |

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
4. Catalog Explorer > your catalog (printed by the setup cell) > `epr`: look at the tables, their history and lineage.
5. Full run: widget `MAX_FILES_PER_TABLE` = `0`.

If the download fails with a network error, the workspace blocks outbound internet (Free Edition allows only some domains).
Then upload the export zip into the volume (Catalog Explorer > volume `files` > Upload) and set the widget `MASTR_ZIP` to
`/Volumes/<catalog>/epr/files/<file>.zip`.

## Databricks: monthly job

`databricks.yml` defines the job `mastr-medallion` (bronze, silver, gold in sequence, serverless, schedule paused).
Either deploy it with the Databricks CLI (`databricks bundle deploy`) or create it by hand in Jobs & Pipelines with the same three tasks.

## Local

```
pip install "pyspark==3.5.3" "delta-spark==3.2.1" lxml pyarrow requests
export LAKE_ROOT=$PWD/lake
python tests/make_mastr_fixture.py fixtures
python scripts/run_notebook.py notebooks/01_bronze_mastr.py --param MASTR_ZIP=fixtures/Gesamtdatenexport_20261101.zip --param LOAD_DATE='"20261101"'
python scripts/run_notebook.py notebooks/02_silver_units.py
python scripts/run_notebook.py notebooks/03_gold_pipeline.py
```
