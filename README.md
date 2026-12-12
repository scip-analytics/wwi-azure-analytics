# Wide World Importers on Azure: an end-to-end supply chain analytics pipeline

An event-driven analytics platform on Azure, built on Microsoft's Wide World Importers (WWI) sample database. A containerised Python job extracts changes from the source database, Data Factory loads them into a warehouse, dbt builds a star schema, and a Power BI report tracks 17 sales, procurement and inventory KPIs. Every run is triggered by the previous step. No step holds a password: every service signs in with a managed identity or OIDC.

To make a static sample behave like a live business, the pipeline **replays 2016 one week per run**: an initial full load up to 2016-01-01, then 22 weekly runs through May 2016.

> The Azure environment was shut down when the free credit ended in [TBD: month 2026]. The screenshots and the recording below show it running.

![Overview page](powerbi/screenshots/overview.png) <!-- TBD: screenshot path -->

## What the data shows

- **Revenue grows every year.** January–May revenue rose from $18.9M (2013) to $20.1M (2014) and $22.7M (2015); 2016 reached [TBD]M ([TBD]% on 2015). Gross margin is about 50% and flat across customer categories.
- **About 1 in 10 orders misses its delivery date, and nearly all of those involve 9 specific items.** The on-time delivery rate is [TBD]%. Of the orders that missed their date, [TBD]% contained at least one of 9 items whose stock ledger does not reconcile with the on-hand balance: rebuilding their history from the transactions gives a negative opening stock.
- **The supply side is not the source of the delays.** Suppliers deliver 100% on time and in full, and goods arrive in about 1.4 days on average against a planned lead time of about 10.
- **Stock is far above demand.** Most items had only one or two purchase orders in over three years. Aggregate days of cover is about [TBD] days, and no item is below its lead time.

## Architecture

```mermaid
flowchart LR
    src[("Azure SQL<br/>wwi_source")] --> ingest["Container Apps Job<br/>job-ingest"]
    ingest -->|"Parquet + _SUCCESS.json"| adls[("ADLS Gen2<br/>raw")]
    adls -->|"storage event"| adf["Data Factory<br/>pl_load_bronze"]
    adf -->|"Copy"| bronze[("Azure SQL wwi_dw<br/>bronze")]
    adf -->|"start job"| dbt["Container Apps Job<br/>job-dbt"]
    bronze --> dbt
    dbt --> mart[("wwi_dw<br/>mart")]
    mart --> pbi["Power BI<br/>Import mode"]
    ingest -.->|"logs"| law["Log Analytics"]
    dbt -.->|"logs"| law
    law -->|"failed job alert"| mail["Email"]
    gh["GitHub Actions"] -->|"OIDC, build and push"| acr[("Container Registry")]
    acr -.->|"images"| ingest
    acr -.->|"images"| dbt
```

| Component | Azure service | Role |
|---|---|---|
| Source | Azure SQL Database (free offer) | WWI OLTP database |
| Extract | Container Apps Job `job-ingest` (Python) | Incremental extract on per-table watermarks, weekly replay, Parquet + manifest |
| Landing | ADLS Gen2, container `raw` | Raw Parquet batches, one folder per run |
| Load | Azure Data Factory | Storage event trigger, Copy to bronze, starts the dbt job |
| Warehouse | Azure SQL Database (free offer) `wwi_dw` | Schemas `bronze`, `mart` and `ops` (watermarks, run log) |
| Transform | Container Apps Job `job-dbt` (dbt Core, dbt-sqlserver) | `dbt build`: 12 models, 28 data tests |
| Images | Azure Container Registry | Built and pushed by GitHub Actions on every push to `main` |
| Monitoring | Log Analytics, Azure Monitor | Log search alert on any failed job container, email via an action group |
| BI | Power BI Desktop (Import mode) | 4 report pages on the `mart` schema |

### Identity and access

- **The jobs** run as one user-assigned managed identity: read access on `wwi_source`, owner on `wwi_dw`, write access on the lake, pull access on the registry.
- **Data Factory** uses its system-assigned identity: read access on the lake, write access on the `bronze` schema only, and Contributor on `job-dbt` so it can start it.
- **GitHub Actions** signs in to Azure through an OIDC federated credential, so the repository holds no secrets.

## How one run works

1. `job-ingest` starts; during the replay it was started in batches with `az containerapp job start`.
2. It reads each table's watermark from `ops.ingest_watermark`, extracts the rows changed in the next replay week from 16 source tables, and writes one Parquet folder per table. A `_SUCCESS.json` manifest (run id, tables, row counts) is written last.
3. The manifest's storage event triggers the Data Factory pipeline. It reads the manifest, keeps the non-empty tables, and copies them into `bronze`, four in parallel. Each copy first deletes that run's rows, so a rerun never duplicates data.
4. Once every copy succeeds, Data Factory calls the Container Apps REST API with its managed identity to start `job-dbt`.
5. `job-dbt` runs `dbt build`: models, data tests and seed, into the `mart` schema.
6. If either job has a failed container, an Azure Monitor log search alert sends an email.
7. Power BI refreshes from `mart`.

`pipelines/sql/check_bronze.sql` reconciles every run: the row counts in the ingestion log against the rows in bronze.

## Data model

dbt builds the marts straight on bronze, without a staging layer. Dimensions take the latest version of each temporal source table.

| Model | Grain | Purpose |
|---|---|---|
| `dim_date` | Day | Calendar |
| `dim_product` | Stock item | Item attributes, opening stock, ledger-mismatch flag |
| `dim_customer` | Customer | Customer and category |
| `dim_supplier` | Supplier | Supplier |
| `bridge_product_stock_group` | Item × stock group | Many-to-many stock groups |
| `fct_sales` | Invoice line | Revenue excl. tax, gross profit |
| `fct_orders` | Order | Expected and actual delivery, on-time status as of the cut-off date |
| `fct_order_lines` | Order line | Demand, backorders |
| `fct_purchase_order_lines` | PO line | Receipts, on-time, fill, lead times |
| `fct_supplier_spend` | Supplier invoice | Spend |
| `fct_stock_daily` | Item × day | Rebuilt stock level and value, 90-day demand, days of cover |
| `util_as_of_date` | One row | Data cut-off date |

**Rebuilding historical stock.** WWI keeps only today's stock on hand, so `fct_stock_daily` starts from an opening balance (today's quantity minus all recorded movements) and adds the movements day by day. For 9 items this opening balance comes out negative: their ledger does not reconcile, so they are flagged and left out of the inventory KPIs.

### KPIs

| Area | KPIs |
|---|---|
| Sales and delivery | Revenue excl. tax, gross profit and margin, growth decomposition (active customers × orders per customer × revenue per order), on-time delivery rate, order-to-delivery days, order backlog by age, backorder rate |
| Procurement | Supplier spend and share, on-time receipt rate, fill rate, planned vs actual lead time |
| Inventory | Stock quantity and value, days of cover, overstock bands (<7, 7–90, 90–365, >365 days), chilled overstock, stockout risk (days of cover below lead time), ledger-mismatch items |

Two definitions matter for reading the numbers:

- **On-time rates count only what is due.** An order or PO line counts once its expected date has passed; if it has not arrived by then, it counts as late.
- **Demand counts all ordered quantity.** In WWI an original order line keeps only the shipped quantity and its backorder carries the rest, so original and backorder lines together are the customer's demand.

## Report

| Page | Screenshot |
|---|---|
| Overview | ![Overview](powerbi/screenshots/overview.png) |
| Sales and delivery | ![Sales and delivery](powerbi/screenshots/sales-delivery.png) |
| Purchasing | ![Purchasing](powerbi/screenshots/purchasing.png) |
| Inventory | ![Inventory](powerbi/screenshots/inventory.png) |

<!-- TBD: match the screenshot file names in powerbi/ -->

## Demo

- Pipeline run, from starting the ingest job to the dbt build: [TBD: video link]
- Failure alert: a dbt job broken on purpose, and the email it triggered: ![Alert email](docs/images/alert-email.png) <!-- TBD -->

## Engineering notes

- **The cut-off date is a table, not a view.** It used to be a view over the watermarks, so after a failed dbt run the report showed one cut-off date while the facts stopped a week earlier. As a table it moves only when a dbt build succeeds.
- **Free-tier databases pause.** The free serverless Azure SQL offer pauses after idle time, and the first connection fails with error 40613 while it resumes. Copy activities retry; runs were started in batches so the databases could pause in between.
- **Images are built in GitHub Actions.** ACR Tasks is not available on free-credit subscriptions.
- **GitHub's OIDC subject can use immutable IDs.** The federated credential had to match `repo:<owner>@<owner-id>/<repo>@<repo-id>:ref:refs/heads/main`, not the plain `repo:<owner>/<repo>:...` form.

## Limitations and next steps

- Dimensions keep only the latest version of each record (no slowly changing dimensions).
- Historical stock is valued at today's cost price.
- Stock holdings are not replayed: WWI stores only their current state, so opening stock is derived once and loaded as a dbt seed.
- Geography columns, supplier bank details and item photos are not extracted.
- Not built for time: scenario injection (for example a supplier delay), alerts on business KPIs, and a Data Factory failure alert.

## Repository layout

```
ingestion/          Python extract job: watermarks, weekly replay, Parquet and manifest
pipelines/adf/      Data Factory linked services, datasets, trigger and pipeline
pipelines/sql/      Warehouse setup and the bronze reconciliation check
pipelines/monitoring/  KQL query behind the job failure alert
dbt/                dbt project: models, tests, seed, Dockerfile
powerbi/            Power BI report and page screenshots
.github/workflows/  Image builds for both jobs
```

Each folder has its own README with setup and run instructions.

## Team

- **Justin Wang**: ingestion, Data Factory, dbt, Azure setup and automation
- **Jenna [TBD]**: Power BI model and report
- **Boya [TBD]**: [TBD: role]

<!-- TBD: LinkedIn or GitHub links -->

## Data

[Wide World Importers](https://github.com/Microsoft/sql-server-samples/tree/master/samples/databases/wide-world-importers) is a sample database published by Microsoft.