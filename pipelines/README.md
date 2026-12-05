# Bronze load (Azure Data Factory)

Loads every ingestion run from the ADLS landing zone into the `bronze` schema of `wwi_dw`, as soon as the run finishes.

```
ingestion job ── writes ──────► raw/<table>/load_date=…/run_id=…/part-*.parquet
              └─ writes last ─► raw/_runs/load_date=…/run_id=…/_SUCCESS.json
                                        │  BlobCreated (Event Grid)
                                        ▼
                    tr_success_manifest ──► pl_load_bronze
                                              ReadManifest          (Lookup on _SUCCESS.json)
                                              FilterNonEmptyTables  (row_count > 0)
                                              ForEachTable
                                                └─ CopyToBronze     (Parquet folder → bronze.<table>)
                                              StartDbtJob           (starts Container Apps job job-dbt)
                                        ▼
                    wwi_dw.bronze.<table>   (append only, one row per extracted row)
                                        ▼
                    job-dbt: dbt build --target cloud → wwi_dw.mart
```

## Files

| Path | What it is |
|---|---|
| `adf/linkedService/` | Connections to ADLS (`ls_adls_datalake`) and `wwi_dw` (`ls_sql_wwi_dw`). Both sign in with the factory's managed identity, so they hold no secrets. |
| `adf/dataset/` | The run manifest (JSON), one landing folder (Parquet), and one `wwi_dw` table, each parameterised. |
| `adf/pipeline/pl_load_bronze.json` | The load pipeline. |
| `adf/trigger/tr_success_manifest.json` | Storage event trigger on `raw/_runs/**/_SUCCESS.json`. |
| `deploy_adf.py` | Deploys the folder above to the factory through Azure Resource Manager. |
| `sql/setup_bronze.sql` | One-time setup in `wwi_dw`: `bronze` schema and the factory's database user. |
| `sql/check_bronze.sql` | Check after a load: rows extracted vs rows in bronze, per run and table. |
| `tests/test_pipelines.py` | Checks the definitions and the deploy script without Azure access. |

The `adf/` folder uses the layout of Data Factory's Git integration, so the factory can later be connected to this folder directly.

## How it behaves

- **The manifest decides what is loaded.** The pipeline copies exactly the folders listed in `_SUCCESS.json` and never scans the lake. The ingestion job writes the manifest last, so every Parquet file it lists already exists when the trigger fires.
- **Bronze is append-only.** Every row keeps the ingestion metadata columns `_run_id`, `_extracted_at_utc`, `_window_start`, `_window_end` and `_scenario_id`. An order edited after its first extraction lands again with a newer `LastEditedWhen`; dbt staging keeps the latest version per key.
- **Loading a run twice does not duplicate it.** Before each copy, the sink deletes the rows of that `_run_id`. A retried copy or a manual rerun of the same manifest replaces the run's rows.
- **Tables are created on first load** from the Parquet schema (`tableOption: autoCreate`). Text columns arrive as `nvarchar(max)`; dbt staging sets the real types and widths.
- **A paused database is retried.** The free serverless database auto-pauses, and a copy that hits it while it resumes fails instead of waiting. `CopyToBronze` retries 3 times, 60 seconds apart.
- **One run at a time.** Pipeline concurrency is 1, so runs that arrive together are queued and loaded one after another.
- **The marts follow every load.** After the copies, `StartDbtJob` starts one execution of `job-dbt` through Azure Resource Manager and returns at once (`turnOffAsync`). A failed dbt run shows in the job's execution history and raises the job failure alert; it does not fail the pipeline.

## One-time setup

1. **Storage access.** The factory's managed identity needs *Storage Blob Data Reader* (or *Contributor*) on the storage account `datalakesbjj`.
2. **Database access.** Open `sql/setup_bronze.sql`, set `@factory` to the Data Factory name, and run it in `wwi_dw` while signed in with Microsoft Entra. The last result set should list `CREATE TABLE` plus `ALTER`, `SELECT`, `INSERT` and `DELETE` on `bronze`.
3. **Starting the dbt job.** The factory's managed identity needs *Contributor* on the job `job-dbt` (starting a job through the REST API requires it).
4. **Deploying account.** The account that runs the deploy creates an Event Grid subscription on the storage account, so it needs Owner or Contributor there (Owner on the resource group is enough). The script registers the `Microsoft.EventGrid` resource provider if the subscription has not yet.

## Deploy

From the repository root, with the ingestion virtual environment active and `az login` done:

```bash
python pipelines/deploy_adf.py
```

| Option | Use |
|---|---|
| `--factory NAME` | Needed only if the resource group holds more than one data factory. |
| `--resource-group NAME` | Default `rg-scip-dev`. |
| `--subscription-id ID` | Needed only if the account sees more than one enabled subscription. |
| `--no-start` | Deploy the trigger but leave it stopped (for example while the replay is paused). |

The script deploys linked services, datasets, the pipeline and the trigger, in that order. A running trigger is stopped before it is updated and started again afterwards. A redeploy overwrites changes made only in Data Factory Studio, so make changes in these JSON files.

## Loading runs that finished before the trigger existed

The trigger only reacts to manifests written after it started. For earlier runs, run the pipeline once per run in Data Factory Studio (*Author → pl_load_bronze → Add trigger → Trigger now*) with:

- `manifestFolderPath`: the folder of the manifest, starting with the container, for example `raw/_runs/load_date=2016-01-01/run_id=20261201T190512Z-3f9a1c2e`
- `manifestFileName`: `_SUCCESS.json`

This query lists the value for every succeeded run:

```sql
SELECT run_id, clock, rows_total,
       'raw/_runs/load_date=' + CONVERT(char(10), clock, 23) + '/run_id=' + run_id AS manifestFolderPath
FROM ops.ingest_run
WHERE status = 'succeeded'
ORDER BY clock;
```

## Verify

Run `sql/check_bronze.sql` in `wwi_dw`. Every row should show `PASS`; failures are listed first.

## Tests

```bash
python -m pytest pipelines/tests
```

The tests load the definitions, check that every reference and expression points at something that exists, check that the pipeline only reads fields the ingestion manifest writes, and run the deploy script against a fake Resource Manager.

## Job failure alert

`monitoring/job_failed_alert.kql` is the query behind the Azure Monitor log search alert *Container Apps job failed* on `law-scip-dev`. It fires when an execution of `job-ingest` or `job-dbt` exits with a non-zero code and emails the `ag-scip-alerts` action group. Evaluation runs every 15 minutes, and system logs reach the workspace a few minutes after the execution ends, so the email arrives 5 to 20 minutes after the failure.

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `ReadManifest` fails with `AuthorizationPermissionMismatch` (403) | The factory has no data role on the storage account. See setup step 1; role assignments can take a few minutes to apply. |
| `CopyToBronze` fails with error 40613, *database is not currently available* | The database was resuming from auto-pause. The activity retries on its own; if all retries fail, run the pipeline again. |
| `CopyToBronze` fails with *CREATE TABLE permission denied* or *The specified schema name "bronze" either does not exist* | Run `sql/setup_bronze.sql` (setup step 2). |
| `CopyToBronze` fails with *Login failed for user '<token-identified principal>'* | The factory's database user does not exist in `wwi_dw`. Run `sql/setup_bronze.sql` with the exact factory name. |
| The deploy stops at *subscribing trigger … to storage events* with an Event Grid error | The deploying account cannot create Event Grid subscriptions on the storage account (setup step 3), or the provider registration has not finished. Wait a few minutes and deploy again. |
| An ingestion run finished but no pipeline run appears | Check the trigger is *Started* (Studio → Manage → Triggers) and that the manifest path starts with `_runs/` in the `raw` container. |
