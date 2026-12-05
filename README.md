# Olist Lakehouse: Medallion Pipeline on Databricks

An end-to-end data engineering project on **Databricks Free Edition**. It turns 9 raw CSV files from the Olist Brazilian e-commerce dataset (~1.55M rows) into clean, trusted tables and a business dashboard.

## Architecture

```
CSV files -> [Bronze: raw Delta tables] -> [Silver: cleaned + quality checks] -> [Gold: business tables] -> Dashboard
                                                     |
                                              [Quarantine: bad records]
```

| Layer | What it holds | Notebooks |
|---|---|---|
| Bronze | Raw copy of 9 CSVs plus `ingest_ts` and `source_file` | `01_bronze_ingest` |
| Silver | Deduplicated, standardized, joined tables; `delivery_days`, `is_late`, `item_total` | `02` to `04` |
| Quality | 7 rules, `orders_quarantine` table, `dq_summary` audit table | `05_quality_checks` |
| Gold | `daily_sales`, `delivery_by_state`, `seller_performance` | `07` to `09` |
| Incremental | Auto Loader into `orders_stream` | `06_autoloader`, `06b_autoloader_job` |
| History | SCD Type 2 `dim_seller` using MERGE | `10_scd2_dim_seller` |

## Highlights
- **Data quality:** 9 of 99,441 orders were quarantined (8 "delivered" orders with no delivery date, 1 "shipped" order with no items) instead of being deleted.
- **Reconciliation:** revenue from `seller_performance` and `daily_sales` match exactly (R$13,493,151.56).
- **Idempotent:** every layer uses overwrite, so re-running the pipeline gives identical numbers.
- **Auto Loader:** checkpointed, exactly-once ingestion (re-runs add no duplicate rows).
- **Orchestration:** a 9-task Lakeflow Job with dependencies, a daily 7:00 AM IST schedule and failure email alerts. A full run takes about 3 minutes.
## Insights from the data
- **Seasonality:** Monthly revenue grew from almost nothing in late 2016 to roughly R$1M a month by Nov 2017 and stayed around that level through mid-2018. The single biggest day was Black Friday, 24 Nov 2017, with 1,166 orders and R$178K in gross revenue.
- **Slow is not the same as late:** About 8% of delivered orders arrive after the promised date. RR, AP and AM have the longest delivery times (26-29 days) but low late rates (4-12%), because their promised dates are long. AL (24.5 days, 23.9% late) and MA (21.5 days, 19.7% late) are the real problem states: they are slow and still miss their promise.
- **Concentration:** SP, RJ and MG account for about two thirds of delivered orders (64,198 of 96,470). SP alone is about 42%.
- **Seller risk:** The top 5 sellers bring about 7.7% of product revenue, yet one of them has an average rating of only 3.49 against about 4.1 across all reviews. High-revenue sellers with low ratings are a risk for the marketplace.

![Dashboard](dashboard.png.png)
![Job graph](job_graph.png.png)
## How to run
1. Download the Olist dataset from Kaggle and upload the 9 CSVs to a Unity Catalog Volume at `/Volumes/workspace/bronze/raw_files/`.
2. Run `00_setup`, then the notebooks in numeric order, or create a Job with the dependencies shown above.

## Honest notes
- Built on Databricks Free Edition (serverless compute only).
- The SCD Type 2 seller changes are **simulated**, because the Olist data has no history.
- `orders_stream` demonstrates Auto Loader; Silver still reads from the batch Bronze `orders` table.
- The last month of the dataset (Sep 2018) is partial, so it is excluded from the monthly revenue chart.
- Azure services (ADF, ADLS, Key Vault) are not used in this project.

## Tech stack
Databricks, PySpark, Spark SQL, Delta Lake, Unity Catalog, Auto Loader, Lakeflow Jobs, AI/BI Dashboards

## Dataset
Olist Brazilian E-Commerce Public Dataset on Kaggle (see the Kaggle page for its license).
