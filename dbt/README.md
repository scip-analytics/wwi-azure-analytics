# dbt: bronze to marts

Builds the dimensions and daily facts that Power BI reads, straight from the `bronze` tables in `wwi_dw`. There is no staging layer: each model reads bronze directly, dimensions take the latest version of each temporal table, and fact keys carry `unique` tests.

```
bronze (16 tables) ──► dims:  dim_date, dim_product, dim_customer, dim_supplier, bridge_product_stock_group
                   └─► facts: fct_sales, fct_orders, fct_order_lines,
                              fct_purchase_order_lines, fct_supplier_spend, fct_stock_daily
seed stock_item_reference ──► dim_product (opening stock, cost price, reorder settings)
ops.ingest_watermark ──► util_as_of_date (the day before the replay clock)
```

## Models and KPIs

| Model | Grain | KPIs |
|---|---|---|
| `fct_sales` | Invoice line | Revenue excl. tax, gross profit, growth decomposition (with `dim_customer`) |
| `fct_orders` | Order | On-time delivery rate, order-to-delivery days, order backlog |
| `fct_order_lines` | Order line | Backorder rate; demand for days of cover |
| `fct_purchase_order_lines` | PO line | Supplier on-time receipt rate, fill rate, planned vs actual lead time |
| `fct_supplier_spend` | Supplier invoice | Spend and supplier share |
| `fct_stock_daily` | Stock item × day | Daily stock, stock value, days of cover, overstock bands, chilled overstock, stockout risk |

"Due" and "late" are judged against `util_as_of_date`, the last day with complete data, so an order or PO line that is due but not delivered counts as late.

## Targets

| Target | Schema | Use |
|---|---|---|
| `dev` (default) | `DBT_SCHEMA`, default `dbt_dev` | Trying changes |
| `prod` | `mart` | What Power BI reads, built from a laptop |
| `cloud` | `mart` | The same, built by the Container Apps job with its managed identity (`AZURE_CLIENT_ID`) |

`profiles.yml` sits in this folder and holds no secrets: locally dbt signs in with your `az login` session (`authentication: CLI`); in the job it uses the managed identity (`authentication: auto`).

The `Dockerfile` builds the job image (`az acr build --registry crscipbjj --image dbt:v1 .`); the job runs `dbt build --target cloud`.

## Run

From this folder, with the dbt virtual environment active and `az login` done:

```powershell
dbt build                 # dev schema
dbt build --target prod   # mart schema, for Power BI
```

`dbt build` loads the seed, builds every model and runs the tests in dependency order.

## Stock reference seed

`seeds/stock_item_reference.csv` comes from the source once, because `Warehouse.StockItemHoldings` is not part of the weekly replay. Recreate it from the `ingestion` folder with `python -m ingest.reference`.

## Variables

`demand_excludes_backorder_orders` (default `true`): leave orders that are themselves backorders out of the demand behind days of cover, so a backordered quantity is not counted twice.

## Troubleshooting

| Symptom | Fix |
|---|---|
| `Failed to invoke the Azure CLI` | The adapter waits only 10 seconds for `az`. Run `az account get-access-token --resource https://database.windows.net -o none` once, then run dbt again. |
| `Database 'wwi_dw' ... is not currently available` (40613) | The database was resuming from auto-pause. Run the command again. |
| `Login failed` / `Client with IP address ... is not allowed` | Sign in again with `az login`, or add your IP to the SQL server firewall. |
