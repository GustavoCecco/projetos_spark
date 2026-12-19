# SPEC: ERP & Supply Chain Data Lakehouse (365-Day Logistics)

## 1. Objective & Architecture Overview
Build a production-grade Data Engineering portfolio project implementing a **Medallion Architecture (Bronze, Silver, Gold)** on top of an ERP & Supply Chain dataset (`umuttuygurr/supply-chain-v2` from Kaggle — 365 days of relational ERP operations).

The platform operates in **Dual Mode** controlled by `EXECUTION_MODE` (`local` | `databricks`):
- **`local`**: Full end-to-end execution via Docker Compose (PostgreSQL ERP + Apache Airflow + local PySpark/Delta Lake) and GitHub Actions CI.
- **`databricks`**: Apache Airflow (local Docker) extracts daily incremental batches from PostgreSQL/files, uploads them to a **Databricks Unity Catalog Volume** via Databricks SDK/Files API, and triggers **Databricks Serverless Jobs** to build Unity Catalog Delta tables (`bronze`, `silver`, `gold`) consumed by a native Databricks SQL Dashboard.

---

## 2. Tech Stack & Compatibility Constraints
- **Language:** Python 3.11+
- **Processing:** PySpark 3.5+ & Delta Lake 3.2+
  - **CRITICAL CONSTRAINT:** Must strictly use **Spark DataFrame API and Spark SQL** (NO Spark RDD APIs like `.rdd`, `.map()`, `sparkContext`) to guarantee 100% compatibility with **Databricks Serverless / Spark Connect**.
- **Orchestration:** Apache Airflow 2.10+ (Docker Compose, LocalExecutor) with `apache-airflow-providers-databricks`.
- **Source Database:** PostgreSQL 16 (Docker container simulating the transactional ERP).
- **Cloud Lakehouse:** Databricks Free Edition (Serverless Compute, Unity Catalog Volumes & Tables, Jobs API, 2X-Small SQL Warehouse).
- **Data Quality & Testing:** Custom PySpark Data Quality Engine (Quarantine Pattern), `pytest`, `chispa`, `ruff`.
- **CI/CD:** GitHub Actions (linting + unit/transformation tests on every push/PR).

---

## 3. Source Data & Daily Replay Mechanism
Base dataset: Kaggle `umuttuygurr/supply-chain-v2` placed locally in `data/raw_kaggle/` (gitignored).

### Source Split (Heterogeneous Ingestion Simulation)
1. **ERP Transactional DB (PostgreSQL — `erp_db`):**
   - Master tables: `products` (120 SKUs), `suppliers` (12 suppliers), `supply_routes` (30–40 routes).
   - Transactional tables: `purchasing` (POs with `qty_ordered`, `qty_received`, `order_date`, `receipt_date`, surcharges), `sales` (20k–40k order lines).
   - *Replay Strategy:* A Python CLI (`src/replay/load_daily_erp.py --ref-date YYYY-MM-DD`) seeds master data and incrementally inserts/updates only records corresponding to `ref_date` (plus `updated_at` timestamps) into PostgreSQL, enabling realistic incremental extraction via **watermark** and **Airflow backfill**.
2. **WMS & External Events (File Drop / Landing Zone):**
   - `daily_stock` (43,800 rows: `product_id`, `date`, `on_hand_qty`, `in_transit_qty`, `reserved_qty`).
   - `weather_clean`, `special_events`, `calendar`.
   - *Replay Strategy:* Script exports the daily slice as JSON/CSV files partitioned by date into `data/landing/wms/ref_date=YYYY-MM-DD/`.
3. **Controlled Chaos Injection (Optional flag `--inject-anomalies`):**
   - Injects ~2% realistic data defects on selected days (duplicate PO keys, negative `qty_received`, null `supplier_id`, price/cost updates on existing SKUs) to prove **Deduplication**, **Data Quality Quarantine**, and **SCD Type 2** work end-to-end.

---

## 4. Data Architecture (Medallion Layers)

### 4.1 Landing / Bridge
- **Local:** `data/lakehouse/landing/<source>/<entity>/ref_date=YYYY-MM-DD/` (Parquet).
- **Databricks:** `/Volumes/<catalog>/landing/raw_files/<source>/<entity>/ref_date=YYYY-MM-DD/` uploaded via `databricks-sdk` (`WorkspaceClient().files.upload(...)`).

### 4.2 Bronze Layer (Raw + Audit Metadata)
- Format: **Delta Lake**, partitioned by `_ref_date`.
- Idempotency: Uses `replaceWhere` on `_ref_date = '<YYYY-MM-DD>'` so re-running or backfilling any date never duplicates rows.
- Metadata columns added to every table: `_ingested_at` (timestamp), `_ref_date` (date), `_source_system` (string), `_batch_id` (string).
- Tables: `bronze_products`, `bronze_suppliers`, `bronze_supply_routes`, `bronze_purchasing`, `bronze_sales`, `bronze_daily_stock`, `bronze_weather`, `bronze_special_events`, `bronze_calendar`.

### 4.3 Silver Layer (Cleaned, Conformed, SCD2 & Quarantine)
- **Standardization:** Strict schema enforcement, ISO dates, financial amounts cast to `Decimal(18, 2)` (never Float/Double for currency).
- **Deduplication:** Window functions (`row_number()` partitioned by business key, ordered by `updated_at DESC, _ingested_at DESC`).
- **PII Masking:** Deterministic SHA-256 hashing (`sha2(concat(col, salt), 256)`) on sensitive supplier/customer identifiers if present.
- **Data Quality Gate + Quarantine Pattern (`src/jobs/common/dq_rules.py`):**
  - Every Silver transformation splits records into `valid_df` and `invalid_df` based on declarative rules (non-null PKs/FKs, `qty_ordered > 0`, `qty_received >= 0`, `on_hand_qty >= 0`, `receipt_date >= order_date`).
  - Invalid rows are routed to `silver_quarantine` (`source_table`, `record_key`, `failed_rules`, `raw_payload_json`, `_ref_date`, `_quarantined_at`) instead of silently corrupting Gold or crashing the whole batch.
  - Hard fail threshold: if `invalid_rate > 10%`, raise `DataQualityThresholdExceeded` to alert Airflow.
- **SCD Type 2 (`dim_products_scd2`, `dim_suppliers_scd2`):**
  - Implemented via **Delta Lake `MERGE INTO`** tracking `base_price`, `base_cost`, `active_status`, and supplier attributes with `surrogate_key`, `effective_from`, `effective_to`, `is_current`.
- **Upsert on Transactional Tables:** Delta `MERGE` on business keys (`silver_purchasing`, `silver_sales`, `silver_daily_stock`, `silver_weather`, `silver_special_events`).

### 4.4 Gold Layer (Dimensional Star Schema & Analytical Marts)
- **Dimensions:** `dim_date`, `dim_product` (SCD2), `dim_supplier` (SCD2), `dim_supply_route`.
- **Facts:**
  - `fct_purchasing` (grain: purchase order line; includes calculated `actual_lead_time_days`, `fill_rate`, `is_partial_delivery`, `is_on_time`, `is_otif`, `total_surcharge_cost`).
  - `fct_sales` (grain: sales order line; revenue, COGS using point-in-time SCD2 `base_cost`, gross margin).
  - `fct_inventory_daily_snapshot` (grain: `product_sk` x `date_key`; `on_hand_qty`, `in_transit_qty`, `reserved_qty`, `available_qty`, `inventory_value`, `is_stockout`).
- **Business Data Marts (Databricks SQL Dashboard sources):**
  1. `mart_supplier_otif_performance`: OTIF %, partial delivery rate, average/P95 lead time, and weather/event surcharge impact by supplier, transport mode (`air`, `truck`, `sea`, `rail`), and quarter (highlighting Q1–Q4 operational regimes).
  2. `mart_inventory_risk_health`: Stockout days, inventory turnover, holding cost, and SKUs below safety threshold by product category.
  3. `mart_data_quality_observability`: Daily count of processed vs. quarantined records and top failing rules (showcasing Data Quality observability).

---

## 5. Orchestration (Apache Airflow DAG)
File: `airflow/dags/erp_supply_chain_lakehouse_dag.py`
- Schedule: `@daily` (configured with `catchup=False`, supports manual backfill across date ranges).
- Idempotent date parameterization using Airflow logical date `{{ ds }}`.
- Retry policy: `retries=2`, `retry_delay=timedelta(minutes=2)`, `retry_exponential_backoff=True`.
- **TaskGroups Flow:**
  1. `tg_replay_and_extract`: Runs daily ERP replay (`load_daily_erp.py --ref-date {{ ds }}`), extracts incremental slices from Postgres + WMS files to Landing Parquet, and (if `EXECUTION_MODE=databricks`) uploads to Unity Catalog Volume.
  2. `tg_bronze_layer`: Runs `bronze_ingestion.py` (local Spark or `DatabricksRunNowOperator`).
  3. `tg_silver_layer`: Runs `silver_transform.py` (dedup, PII masking, DQ Quarantine, SCD2 merge).
  4. `tg_gold_layer`: Runs `gold_modeling.py` (Star Schema + Marts).
  5. `tg_dq_audit_summary`: Logs pipeline metrics and fails/alerts if quarantine thresholds were breached.

---

## 6. Repository Structure
```text
erp-supply-chain-lakehouse/
├── .github/workflows/ci.yml
├── .env.example
├── .gitignore
├── Makefile
├── pyproject.toml
├── SPEC.md
├── README.md
├── docker/
│   ├── docker-compose.yml
│   └── Dockerfile.airflow
├── airflow/
│   └── dags/
│       └── erp_supply_chain_lakehouse_dag.py
├── src/
│   ├── config/
│   │   └── settings.py                  # Loads EXECUTION_MODE, paths, DB & Databricks configs
│   ├── replay/
│   │   ├── init_erp_schema.sql          # PostgreSQL DDL for ERP tables
│   │   ├── inspect_kaggle_schema.py     # Inspects actual CSV headers/types before loading
│   │   └── load_daily_erp.py            # Daily incremental replay + optional chaos injection
│   ├── ingestion/
│   │   ├── extract_to_landing.py        # Postgres watermark extract + WMS slice -> Parquet
│   │   └── upload_to_databricks.py      # Uploads landing Parquet to UC Volume via SDK
│   ├── jobs/
│   │   ├── common/
│   │   │   ├── spark_session.py         # Dual-mode SparkSession factory (Local Delta vs Databricks)
│   │   │   ├── io_utils.py              # Unified read/write Delta (path locally, UC table in Databricks)
│   │   │   └── dq_rules.py              # Declarative DQ engine + Quarantine router
│   │   ├── bronze_ingestion.py
│   │   ├── silver_transform.py
│   │   └── gold_modeling.py
│   └── databricks/
│       ├── setup_unity_catalog.sql      # Creates schemas (landing, bronze, silver, gold) & Volume
│       ├── dashboard_queries.sql        # SQL queries for Databricks AI/BI Dashboard
│       └── job_definition.json          # Serverless Databricks Workflow spec
└── tests/
    ├── conftest.py                      # Local PySpark + Delta test fixture
    ├── test_dq_rules.py
    ├── test_silver_scd2.py
    └── test_gold_marts.py
```

---

## 7. Phased Implementation Plan (Execute One Phase at a Time)

- **Phase 1 (Foundation & Data Inspection):** Scaffold project files (`pyproject.toml`, `.env.example`, `Makefile`, Docker Compose with Postgres ERP + Airflow) and build `inspect_kaggle_schema.py` so actual CSV column names from `umuttuygurr/supply-chain-v2` are verified before writing SQL/Spark schemas.
- **Phase 2 (ERP Replay & Landing Ingestion):** Implement `init_erp_schema.sql`, `load_daily_erp.py` (with `--inject-anomalies`), `extract_to_landing.py`, and `upload_to_databricks.py`.
- **Phase 3 (PySpark Medallion + DQ Engine — Local First):** Implement `spark_session.py`, `io_utils.py`, `dq_rules.py`, `bronze_ingestion.py`, `silver_transform.py` (including SCD2), and `gold_modeling.py`. Validate with multi-day local runs.
- **Phase 4 (Unit Tests, CI/CD & Airflow DAG):** Write `pytest` + `chispa` test suites, configure `.github/workflows/ci.yml`, and wire the full Airflow DAG with TaskGroups.
- **Phase 5 (Databricks Free Edition Integration & Portfolio Docs):** Run `setup_unity_catalog.sql`, deploy the Serverless Databricks Job, execute Airflow in `EXECUTION_MODE=databricks`, build the Databricks SQL Dashboard using `dashboard_queries.sql`, and finalize `README.md` with architecture diagram, trade-offs, and screenshots.


---

## 8. Decision Log (Phase 1 data inspection findings)

Source of truth for the findings below: `docs/data_inspection/kaggle_schema_report.md` (generated by `src/replay/inspect_kaggle_schema.py`). These decisions **override** earlier sections where they conflict.

| # | Finding | Decision | Impacted phases |
|---|---|---|---|
| D1 | `PURCHASING.csv` has **no surcharge columns**. `unit_cost / products.base_cost` ranges 0.92–2.54 (event/weather cost shocks are embedded in `unit_cost`). | `surcharge_per_unit = GREATEST(unit_cost - base_cost, 0)` using the **point-in-time SCD2** `base_cost`; `total_surcharge_cost = surcharge_per_unit * qty_received`. Negative deltas (negotiated discounts) are tracked separately as `discount_per_unit`, never netted against surcharges. ERP table stays faithful to the source (no synthetic columns). | 3 (Silver/Gold), 5 (dashboard) |
| D2 | `WEATHER_CLEAN.csv` is corrupted: the full `ABC_SEGMENT_v22.csv` (header + 267 rows) is appended at physical line 3287. Same column count (5), so naive readers silently cast everything to string. | **Fix at load time**: the WMS/landing exporter reads only up to the first embedded foreign header (3,285 valid rows = 9 cities x 365 days) and logs the discarded segment. The loader must fail if the embedded header moves (detected dynamically, not by a hard-coded line number). | 2 (replay/landing) |
| D3 | `ABC_SEGMENT_v22.csv` (267 rows, variable-length periods per product, classes A/B/C) is not part of the original spec. | **Use it to enrich Gold**: ingested as reference data (`landing/reference/abc_segment` -> `bronze_abc_segment` -> `silver_abc_segment`). Gold joins it point-in-time (`date BETWEEN period_start AND period_end`) to add `abc_class` to `fct_sales`, `fct_inventory_daily_snapshot` and to slice `mart_inventory_risk_health` by ABC class. | 2, 3 |
| D4 | `PURCHASING` has 60 opening-backlog POs dated 2024-12-17 and 123 receipts in 2026 (last 2026-01-30). | Replay window = **2024-12-17 .. 2026-01-30** (`REPLAY_START_DATE` / `REPLAY_END_DATE`). POs are inserted as *open* on `order_date` (`receipt_date`/`qty_received` NULL) and updated on `receipt_date`. | 2 |
| D5 | Sales FKs require `CUSTOMER_COMPANY` and `SALES_CHANNEL`. | Added as ERP master tables `erp.customers` and `erp.sales_channels`; `customer_name` treated as PII (SHA-256 in Silver). | 2, 3 |
| D6 | Real counts differ from spec estimates: 28 routes (not 30–40), 42,204 sales lines (not 20k–40k), `precip_mm` max 1160.8 (outlier). | Spec numbers treated as approximate; add a DQ *warning* rule (not quarantine) for `precip_mm > 500`. | 3 |
