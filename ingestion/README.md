# Ingestion job

Extracts tables from the WWI source database (`wwi_source`) in time windows, lands them as Parquet in the ADLS container `raw`, and records runs and watermarks in the `ops` schema of the warehouse database (`wwi_dw`). Because the source is static sample data, the job replays history: an initial load up to a chosen date, then one simulated week per run.

## How a run works

1. Takes a session lock in `wwi_dw`, so two runs never overlap.
2. Reads the watermarks from `ops.ingest_watermark`. The highest one is the current replay clock.
3. Plans the new clock: `--until` if given, otherwise the current clock plus `STEP_DAYS`, capped at `REPLAY_END`. Each table gets the window `[its watermark, new clock)`. A table that was never loaded gets `[beginning, new clock)`, so a newly registered table catches up in its first run.
4. For each table, selects the registered columns whose watermark column falls in the window and writes Parquet part files of at most `BATCH_ROWS` rows.
5. Writes the run manifest `_SUCCESS.json` last. Its arrival means every file of the run is complete, and it is what triggers the Data Factory pipeline.
6. In one transaction: records each table's window in `ops.ingest_run_table`, advances `ops.ingest_watermark`, and marks the run succeeded in `ops.ingest_run`.

Windows are half-open and their bounds are the run clocks, so consecutive runs neither overlap nor leave gaps, and the same window always returns the same rows.

| Table kind | Watermark column | What is read |
| --- | --- | --- |
| `transactional` | `LastEditedWhen` | Current rows, filtered on their last edit time |
| `temporal` | `ValidFrom` | Every version (`FOR SYSTEM_TIME ALL`), the input for SCD2 dimensions |

## Landing layout

```
raw/
  sales_orders/load_date=2016-01-08/run_id=20261130T183012Z-1a2b3c4d/part-00000.parquet
  _runs/load_date=2016-01-08/run_id=20261130T183012Z-1a2b3c4d/_SUCCESS.json
```

`load_date` is the simulated clock of the run (the exclusive end of its windows), not the real date. The folder name is also the bronze table name (`bronze.sales_orders`).

Every Parquet row carries five metadata columns:

| Column | Meaning |
| --- | --- |
| `_run_id` | Run that extracted the row |
| `_extracted_at_utc` | Real extraction time, UTC |
| `_window_start` | Inclusive start of the window (NULL in a first load) |
| `_window_end` | Exclusive end of the window (the run clock) |
| `_scenario_id` | Injected scenario that produced the row; NULL for baseline data |

Timestamps are written as INT96, because Data Factory's Copy activity reads INT96 as DateTime but INT64 `TIMESTAMP_MICROS` as a plain integer.

The manifest lists every table of the run, including tables whose window was empty (`row_count` 0, no files), so the pipeline can skip those:

```json
{
  "manifest_version": 1,
  "run_id": "20261130T183012Z-1a2b3c4d",
  "clock": "2016-01-08T00:00:00",
  "started_at_utc": "2026-11-30T18:30:12.512000",
  "completed_at_utc": "2026-11-30T18:30:19.004000",
  "image_tag": "v1",
  "scenario_id": null,
  "rows_total": 412,
  "tables": [
    {
      "table": "Sales.Orders",
      "bronze_table": "bronze.sales_orders",
      "watermark_column": "LastEditedWhen",
      "window_start": "2016-01-01T00:00:00",
      "window_end": "2016-01-08T00:00:00",
      "row_count": 412,
      "folder": "sales_orders/load_date=2016-01-08/run_id=20261130T183012Z-1a2b3c4d",
      "files": [{"path": ".../part-00000.parquet", "rows": 412, "bytes": 31877}]
    }
  ]
}
```

## Failure behaviour

- **Fails before the manifest.** The run folder has part files but no `_SUCCESS.json`, so nothing is triggered. The watermark does not move; the next run extracts the same window into a new `run_id` folder. Orphaned folders can be deleted.
- **Fails after the manifest, before the commit.** The batch is complete and Data Factory loads it, but the watermark does not move, so the next run lands the same window again. Delivery is therefore at least once: staging models deduplicate on the table key, keeping the row with the latest watermark value and then the latest `_extracted_at_utc`.
- **Exit codes:** 0 done or replay complete, 1 run failed, 2 invalid request or configuration, 3 another run holds the lock. A non-zero code fails the Container Apps job execution, which is what the technical alert watches.

## Known limitations

- **The source keeps only the final state of each transactional row.** A row appears once, in the window of its last edit, already in its final state. An order placed on 31 December 2015 and picked on 2 January 2016 arrives in the 2016-01-08 batch, not in the initial load. Models must handle late-arriving rows.
- **`ValidTo` is not extracted from temporal tables.** It changes when the next version is created, after the version has already been landed, so a landed value would be stale. Derive validity in dbt from the next version's `ValidFrom`.
- **`Warehouse.StockItemHoldings` is not registered.** It holds only the current state, and every row was last edited on 2016-05-31, so a windowed extraction would deliver it only in the last replay week.
- **Hard deletes are not captured.** WWI's transactional tables are not deleted from, and temporal tables keep deleted rows in their history.

## Run locally (Windows PowerShell)

Prerequisites: Python 3.11 or later, [ODBC Driver 18 for SQL Server](https://learn.microsoft.com/sql/connect/odbc/download-odbc-driver-for-sql-server), the Azure CLI, your client IP allowed in the SQL server firewall, and your member account in `scip-admins`.

```powershell
cd ingestion
py -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt
Copy-Item .env.example .env
az login --tenant <tenant>.onmicrosoft.com   # sign in with the member account
```

Then, in order:

1. Run `check_watermark_range.sql` in the Query editor on `wwi_source` and compare with the expected values in its header.
2. Dry run of the initial load. It writes to `./_dry_run/raw` and changes nothing in `wwi_dw`:
   ```powershell
   python -m ingest --until 2016-01-01 --dry-run
   ```
3. Initial load into ADLS:
   ```powershell
   python -m ingest --until 2016-01-01
   ```
4. One replay step (the default, also what the Container Apps job runs):
   ```powershell
   python -m ingest
   ```

Each run wakes the free serverless databases, which then use their monthly vCore-second allowance until they pause again. Run replay steps in batches during work sessions rather than on a frequent schedule.

## Stock reference for dbt

`Warehouse.StockItemHoldings` is not part of the replay, so its current state is exported once as a dbt seed:

```powershell
python -m ingest.reference
```

This writes `dbt/seeds/stock_item_reference.csv`: per stock item the quantity on hand, the opening quantity (quantity on hand minus the net of all stock movements), the last cost price and the reorder settings.

## Configuration

| Variable | Default | Meaning |
| --- | --- | --- |
| `SQL_SERVER` | required | Logical SQL server, e.g. `sql-scip-bjj.database.windows.net` |
| `SOURCE_DATABASE` | `wwi_source` | Database to extract from |
| `OPS_DATABASE` | `wwi_dw` | Database holding the `ops` schema |
| `ADLS_ACCOUNT` | required unless `--dry-run` | Storage account, e.g. `datalakesbjj` |
| `ADLS_CONTAINER` | `raw` | Landing container |
| `ODBC_DRIVER` | `ODBC Driver 18 for SQL Server` | ODBC driver name |
| `REPLAY_END` | `2016-06-03` | Last replay clock; runs after it do nothing |
| `STEP_DAYS` | `7` | Clock advance per run without `--until` |
| `BATCH_ROWS` | `50000` | Maximum rows per Parquet part file |
| `IMAGE_TAG` | `local` | Recorded in the run log and the manifest |
| `AZURE_CLIENT_ID` | unset | In Azure only: client ID of `id-scip-jobs`, so the job authenticates with that managed identity |

## Add a table

Add a `TableSpec` to `_REGISTERED` in `ingest/config.py` with its key and an explicit column list (leave out geography columns, supplier bank account columns, `StockItems.Photo` and `ValidTo`). The next run loads it from the beginning up to the current clock.

## Tests

```powershell
python -m pytest
```

The tests use in-memory fakes for the source, the landing zone and the ops store, so they need neither Azure nor an ODBC driver.

## Container image

Build in the cloud from this folder; no local Docker is needed:

```powershell
az acr build --registry crscipbjj --image ingest:v1 .
```
