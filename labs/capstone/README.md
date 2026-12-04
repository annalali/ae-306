# Qafila Trading — Margin Mart Capstone

> Builds a trustworthy, governed, month-partitioned Apache Iceberg margin mart at order-line grain for Qafila Trading's finance team from raw transactional extracts, an incremental supplier price API, and a supplier CDC feed.

[Modern Data Engineering - SDAIA Academy](https://github.com)

**Author:** Annal Ali AlBeeshi  
**Engine and tools:** DuckDB, PyIceberg, Python, and Open Data Contract Standard (ODCS), chosen because DuckDB processes analytical star-schema joins and window functions rapidly on a single node, PyIceberg provides native Parquet partitioning and snapshot time travel without JVM overhead, and ODCS enforces declarative schema and quality gates before mart publication.

## How to run

```bash
cd labs
uv sync
uv run python capstone/pipeline.py                  # fixed batch: the mart is refreshed
uv run python capstone/pipeline.py --batch broken   # broken batch: the refresh is blocked
uv run python capstone/pipeline.py --backfill 2026-10   # rebuilds October only after a fix
```

It runs from a clean clone with no keys and no downloads beyond the packages.

## Results of the last run

| Table | Rows |

|---|---|
| fact (`mart.fct_order_line`) | 17,665 |
| dimensions (`dim_customer` / `dim_product` / `dim_supplier`) | 240 / 58 / 52 |
| monthly margin (`mart.margin_monthly`) | 3 |

| Test | Result |
|---|---|
| `api_ingestion_loaded` | PASS |
| `scd2_no_overlapping_ranges` | PASS |
| `contract_gate_passed` | PASS |
| `star_grain_unique_order_line` | PASS |
| `reconciles_finance_q1_monthly` | PASS |
| `reconciles_finance_q5_city` | PASS |
| `iceberg_partitioned_by_month` | PASS |
| `iceberg_second_engine_agrees` | PASS |
| `iceberg_time_travel_snapshot` | PASS |
| `gov_minimisation_holds` | PASS |
| `gov_no_saudi_mobile` | PASS |
| `gov_no_full_email` | PASS |
| `gov_analyst_can_answer_q5` | PASS |

| Step | Seconds |
|---|---|
| `land_raw` | 0.4 |
| `ingest_supplier_api` | 0.84 |
| `ingest_supplier_changes` | 0.1 |
| `contract_gate` | 0.08 |
| `build_models` | 0.3 |
| `run_tests` | 0.04 |
| `write_iceberg` | 1.02 |
| `govern` | 0.63 |

**Finance's five questions:** your answer, the reference answer and the difference, for each.

| Question & Segment | Pipeline Answer (SAR) | Reference Answer (SAR) | Difference |
|---|---:|---:|---:|
| Q1 Monthly (`2026-08`) | 5,413,127.73 | 5,413,127.72 | 0.01 |
| Q1 Monthly (`2026-09`) | 4,807,938.45 | 4,807,938.45 | 0.00 |
| Q1 Monthly (`2026-10`) | 4,985,707.94 | 4,985,707.85 | 0.09 |
| Q2 Type & City (`Unknown / Unknown`) | 33,717.50 | 33,717.49 | 0.01 |
| Q2 Type & City (`caterer / Dammam`) | 816,454.94 | 816,454.93 | 0.01 |
| Q2 Type & City (`caterer / Jeddah`) | 675,631.35 | 675,631.38 | -0.03 |
| Q2 Type & City (`caterer / Riyadh`) | 788,646.79 | 788,646.78 | 0.01 |
| Q2 Type & City (`hotel / Dammam`) | 545,122.23 | 545,122.23 | 0.00 |
| Q2 Type & City (`hotel / Jeddah`) | 182,728.65 | 182,728.63 | 0.02 |
| Q2 Type & City (`hotel / Riyadh`) | 380,976.69 | 380,976.67 | 0.02 |
| Q2 Type & City (`restaurant / Dammam`) | 1,231,867.54 | 1,231,867.51 | 0.03 |
| Q2 Type & City (`restaurant / Jeddah`) | 1,831,369.30 | 1,831,369.29 | 0.01 |
| Q2 Type & City (`restaurant / Riyadh`) | 580,600.37 | 580,600.38 | -0.01 |
| Q2 Type & City (`shop / Dammam`) | 2,953,622.46 | 2,953,622.46 | 0.00 |
| Q2 Type & City (`shop / Jeddah`) | 3,106,116.05 | 3,106,116.03 | 0.02 |
| Q2 Type & City (`shop / Riyadh`) | 2,079,920.25 | 2,079,920.24 | 0.01 |
| Q3 Supplier Country (`AE`) | 3,264,307.56 | 3,264,307.62 | -0.06 |
| Q3 Supplier Country (`EG`) | 3,326,218.55 | 3,326,218.52 | 0.03 |
| Q3 Supplier Country (`IN`) | 1,730,804.14 | 1,730,804.11 | 0.03 |
| Q3 Supplier Country (`SA`) | 5,257,727.68 | 5,257,727.58 | 0.10 |
| Q3 Supplier Country (`TR`) | 1,627,716.19 | 1,627,716.19 | 0.00 |
| Q4 Category & Month (`Beverages / 2026-08`) | 855,500.90 | 855,500.89 | 0.01 |
| Q4 Category & Month (`Beverages / 2026-09`) | 836,022.08 | 836,022.07 | 0.01 |
| Q4 Category & Month (`Beverages / 2026-10`) | 925,101.44 | 925,101.37 | 0.07 |
| Q4 Category & Month (`Canned food / 2026-08`) | 1,380,046.21 | 1,380,046.17 | 0.04 |
| Q4 Category & Month (`Canned food / 2026-09`) | 1,270,479.81 | 1,270,479.79 | 0.02 |
| Q4 Category & Month (`Canned food / 2026-10`) | 1,377,236.53 | 1,377,236.51 | 0.02 |
| Q4 Category & Month (`Cleaning / 2026-08`) | 669,862.69 | 669,862.73 | -0.04 |
| Q4 Category & Month (`Cleaning / 2026-09`) | 581,651.41 | 581,651.44 | -0.03 |
| Q4 Category & Month (`Cleaning / 2026-10`) | 610,960.80 | 610,960.81 | -0.01 |
| Q4 Category & Month (`Oils and ghee / 2026-08`) | 1,222,678.73 | 1,222,678.73 | 0.00 |
| Q4 Category & Month (`Oils and ghee / 2026-09`) | 890,374.95 | 890,374.95 | 0.00 |
| Q4 Category & Month (`Oils and ghee / 2026-10`) | 716,038.04 | 716,038.04 | 0.00 |
| Q4 Category & Month (`Paper and packaging / 2026-08`) | 204,112.47 | 204,112.47 | 0.00 |
| Q4 Category & Month (`Paper and packaging / 2026-09`) | 186,018.08 | 186,018.07 | 0.01 |
| Q4 Category & Month (`Paper and packaging / 2026-10`) | 216,372.69 | 216,372.69 | 0.00 |
| Q4 Category & Month (`Rice and grains / 2026-08`) | 1,080,926.73 | 1,080,926.73 | 0.00 |
| Q4 Category & Month (`Rice and grains / 2026-09`) | 1,043,392.12 | 1,043,392.13 | -0.01 |
| Q4 Category & Month (`Rice and grains / 2026-10`) | 1,139,998.44 | 1,139,998.43 | 0.01 |
| Q5 City After Freight (`Dammam`) | 5,208,469.85 | 5,208,469.81 | 0.04 |
| Q5 City After Freight (`Jeddah`) | 5,575,090.88 | 5,575,090.86 | 0.02 |
| Q5 City After Freight (`Riyadh`) | 3,618,555.45 | 3,618,555.42 | 0.03 |
| Q5 City After Freight (`Unknown`) | 32,082.69 | 32,082.68 | 0.01 |

## Model

- **Grain of the fact:** one row per confirmed order line (`(order_id, line_no)`). This grain is necessary so each line can be matched to its exact product, carton-to-piece conversion factor, point-in-time supplier cost, and proportional freight share; a coarser order-level grain could not answer margin by product category (`Q4`) or supplier country (`Q3`).
- **Dimensions:** `mart.dim_supplier` is **SCD Type 2** (keyed by `supplier_key` with `[valid_from, valid_to)` intervals) because supplier attributes and contract terms change over time and orders must reflect the supplier state active at `order_date`. `dim_customer` (including an `'Unknown'` member for deleted customers) and `dim_product` are Type 1.
- **Freight:** Freight (`freight_sar`) is recorded per shipment/order in `stg.shipments` and allocated proportionally across each order's lines (`freight_sar * line_revenue / sum(line_revenue) OVER (PARTITION BY order_id)`), ensuring total freight is counted once per order without fan-out duplication.
- **Cost:** Each line converts carton quantities to pieces (`qty * units_per_carton`) and joins `stg.prices` on `product_id` where `order_date BETWEEN valid_from AND valid_to`, pricing every line at the supplier cost valid on its order date.

## Ingestion and history

- **Cursor & Keys (`ingest_supplier_api`):** Paginates `/prices` using `next_cursor` and stores the high-watermark `updated_since` timestamp in `api_cursor_state.json`. Incoming rows are deduplicated on `price_id` (ordered by `updated_at DESC`) and upserted so re-runs add zero duplicate records.
- **Change Feed & History (`ingest_supplier_changes`):** Reads `supplier_changes.jsonl`, deduplicates duplicate deliveries by `source.lsn`, and applies events in strict LSN log order (resolving out-of-order arrivals). Updates close the previous active interval (`valid_to = change_ts`) and open a new version, while deletes (`op = 'd'`) close the active interval without reopening, guaranteeing zero overlapping ranges.

## Contract and tests

- **Contract Rules & Ownership:** Owned by the data producer and data engineering team via `contracts/supplier_prices.odcs.yaml` (ODCS). Checks validate required columns (`cost_present`), non-null keys, valid currencies, and positive numeric costs (`cost_positive_number`). Any batch failing a check returns `False` from `contract_gate()`, blocking downstream model builds and leaving yesterday's mart untouched.
- **Mart Tests (`run_tests`):** Verifies `(order_id, line_no)` grain uniqueness (`star_grain_unique_order_line`), non-overlapping SCD2 date intervals (`scd2_no_overlapping_ranges`), and exact reconciliation against `finance_answers.json` (`reconciles_finance_q1_monthly` and `reconciles_finance_q5_city`).

## Orchestration and recovery

- **Retries & Circuit Breaker:** `ingest_supplier_api` wraps HTTP requests in an exponential-backoff retry loop (up to 4 attempts) to absorb transient `503` failures. When `--batch broken` (`batch_2026-11-01.jsonl`) runs, `contract_gate` catches `['cost_present', 'cost_positive_number']`, aborts execution immediately, and sets `mart_refreshed: false` (logged in `evidence_broken_run_report.json`).
- **Backfill (`--backfill YYYY-MM`):** After switching to `batch_2026-11-01_fixed.jsonl`, `run_backfill` deletes only the target month (`DELETE FROM mart.margin_by_month WHERE month = ?`) and recomputes it from `mart.fct_order_line`, leaving all other historical months untouched.

## Table format

- **Apache Iceberg (`write_iceberg`):** Persists `mart.margin_lines` in a local `SqlCatalog` partitioned by `month(order_date)` (`MonthTransform`).
- **Schema Evolution & Time Travel:** Appends pre-October and October+ partitions sequentially to produce distinct snapshots (`first_snapshot` and `second_snapshot`), queries `first_snapshot` to verify pre-October row counts (`iceberg_time_travel_snapshot`), and reads the Iceberg metadata directly from **DuckDB** (`iceberg_scan`) to confirm identical row counts across engines (`iceberg_second_engine_agrees`).

## Governance

Full register documented in `labs/capstone/classification_register.md` under Saudi NDMO / SDAIA national classification levels (`Public`, `Restricted`, `Confidential`, `Top Secret`):

| Field | Level | Personal? | Why | Analyst sees |
|---|---|---|---|---|
| `customers.customer_id` | Restricted | No | Internal system identifier | `C-1001` (Kept) |
| `customers.name` | Restricted | No | Commercial entity name | `Lulu Grocery 1` (Kept) |
| `customers.customer_type` | Public | No | General business sector | `shop` (Kept) |
| `customers.city` | Public | No | Geographic city for Q5 margin | `Riyadh` (Kept) |
| `customers.contact_name` | Confidential | Yes | Individual's full name (PII) | `M. A.` (Masked initial) |
| `customers.mobile` | Confidential | Yes | Saudi personal mobile number (PII) | `+9665****4986` (Masked) |
| `customers.email` | Confidential | Yes | Personal email address (PII) | `***@example.com` (Masked) |
| `customers.cr_number` | Restricted | No | Commercial registration number | Dropped (Minimisation) |
| `customers.credit_limit_sar` | Confidential | No | Private customer credit limit | Dropped (Minimisation) |
| `suppliers.supplier_id` | Restricted | No | Internal supplier identifier | `S-01` (Kept) |
| `suppliers.name_en` / `name_ar` | Restricted | No | Supplier commercial name | Kept |
| `suppliers.country` / `currency` | Public | No | Country and currency for Q3 | `SA` / `SAR` (Kept) |
| `suppliers.contact_name` | Confidential | Yes | Supplier staff PII | Dropped (Minimisation) |
| `suppliers.contact_email` | Confidential | Yes | Supplier contact email | `***@al-amana-foods.example` (Masked) |
| `suppliers.iban` | Confidential | No | Sensitive bank account IBAN | Dropped (Minimisation) |
| `suppliers.payment_terms_days` | Confidential | No | Private contractual terms | Dropped (Minimisation) |
| `suppliers.contract_ref` | Confidential | No | Private contract reference | Dropped (Minimisation) |

- **Minimisation, Masking & Access Tests (`govern`):** Drops all unneeded sensitive fields before loading `analyst.duckdb` (a separate read-only database for the analyst role), masks PII via regex/string slicing, and enforces 4 automated tests (`gov_minimisation_holds`, `gov_no_saudi_mobile`, `gov_no_full_email`, `gov_analyst_can_answer_q5`).

## Evidence

- Pipeline implementation: `labs/capstone/pipeline.py`, `labs/capstone/my_steps.py`, `labs/capstone/ingest_model_steps.py`
- Governance register: `labs/capstone/classification_register.md`
- Fixed batch run report (13/13 tests passed): `labs/capstone/evidence_fixed_run_report.json` and `labs/artifacts/capstone/run_report.json`
- Broken batch run report (contract gate blocked refresh): `labs/capstone/evidence_broken_run_report.json`

## AI assistance

Used an AI coding assistant to help structure modular pipeline wrappers (`my_steps.py`, `ingest_model_steps.py`), draft SQL regex masking expressions, and format the NDMO classification register. Every generated SQL query, contract check, Iceberg partition spec, and governance test was executed and verified locally against `finance_answers.json` and the automated test suite.

## Limitations

- **Local Catalog & Storage:** Uses a local SQLite-backed Iceberg `SqlCatalog` and local filesystem Parquet files; production deployment would migrate to a REST catalog (e.g., Polaris/Unity) backed by object storage (S3/GCS).
- **Single-Node Orchestration:** Runs via CLI orchestration (`pipeline.py`) rather than a distributed scheduler daemon (e.g., Dagster/Airflow); production would schedule nightly runs with alerting on contract failures.
- **GDPR/PDPL Right to Erasure:** Deleted customers are currently represented via `'Unknown'` in `dim_customer` while historical snapshots retain older records; production would implement Iceberg snapshot expiration (`expire_snapshots`) and rewrite-data-files policies to purge erased PII within statutory retention windows.
