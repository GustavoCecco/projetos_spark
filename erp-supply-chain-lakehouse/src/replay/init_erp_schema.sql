-- =============================================================================
-- ERP transactional source (PostgreSQL 16) - DDL
-- -----------------------------------------------------------------------------
-- Column names / types were derived from the real Kaggle CSV headers profiled by
-- src/replay/inspect_kaggle_schema.py (see docs/data_inspection/kaggle_schema_report.md).
--
-- Design notes
--   * Only ERP-owned entities live here. WMS & external feeds (DAILY_STOCK,
--     WEATHER_CLEAN, SPECIAL_EVENTS, CALENDAR) arrive as file drops in the
--     landing zone, and ABC_SEGMENT is an analytical output - none are ERP tables.
--   * Currency amounts: NUMERIC(18,2) (never float). Rates: NUMERIC with explicit scale.
--   * Master tables enforce PK/UNIQUE/CHECK like a real ERP master-data module.
--   * Transactional tables intentionally behave like a "legacy" ERP: business
--     rules (qty >= 0, receipt_date >= order_date, unique PO line) are NOT
--     enforced here, so the replay's --inject-anomalies flag can land realistic
--     defects that the Silver DQ/Quarantine + dedup logic must catch downstream.
--     FKs are kept (NULL-tolerant), so orphan keys are still impossible.
--   * `updated_at` is the incremental-extraction watermark. The trigger only
--     stamps now() when the writer did not set it explicitly, so the daily replay
--     can write *simulated* timestamps for the ref_date (backfill-friendly).
--
-- Executed automatically by the erp-postgres container on first start
-- (/docker-entrypoint-initdb.d). Idempotent: safe to re-run manually.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS erp;
SET search_path TO erp, public;

-- -----------------------------------------------------------------------------
-- Shared trigger: maintain updated_at unless explicitly provided
-- -----------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION erp.fn_set_updated_at()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    IF NEW.updated_at IS NOT DISTINCT FROM OLD.updated_at THEN
        NEW.updated_at := now();
    END IF;
    RETURN NEW;
END;
$$;

-- =============================================================================
-- MASTER DATA
-- =============================================================================

-- PRODUCT.csv (120 rows) - SCD2 source: base_price, base_cost, is_active
CREATE TABLE IF NOT EXISTS erp.products (
    product_id          INTEGER         PRIMARY KEY,
    product_code        VARCHAR(16)     NOT NULL UNIQUE,          -- e.g. PRD-0001
    product_name        VARCHAR(64)     NOT NULL,
    category            VARCHAR(16)     NOT NULL,                 -- CAT_01..CAT_30
    uom                 VARCHAR(8)      NOT NULL CHECK (uom IN ('EA', 'KG')),
    is_active           BOOLEAN         NOT NULL DEFAULT TRUE,    -- 8 inactive SKUs still have sales
    pro_currency        CHAR(3)         NOT NULL,                 -- EUR | TRY | USD
    base_price          NUMERIC(18, 2)  NOT NULL CHECK (base_price >= 0),
    base_cost           NUMERIC(18, 2)  NOT NULL CHECK (base_cost >= 0),
    holding_cost_rate   NUMERIC(6, 4)   NOT NULL CHECK (holding_cost_rate BETWEEN 0 AND 1),
    created_at          TIMESTAMPTZ     NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ     NOT NULL DEFAULT now()
);
COMMENT ON TABLE erp.products IS 'Product master (PRODUCT.csv). Price/cost changes feed dim_products_scd2.';

-- SUPPLIER.csv (12 rows) - SCD2 source
CREATE TABLE IF NOT EXISTS erp.suppliers (
    supplier_id         INTEGER         PRIMARY KEY,
    supplier_name       VARCHAR(64)     NOT NULL UNIQUE,
    supplier_city       VARCHAR(32)     NOT NULL,                 -- lowercase city, e.g. ningbo
    supplier_country    VARCHAR(32)     NOT NULL,
    is_active           BOOLEAN         NOT NULL DEFAULT TRUE,
    created_at          TIMESTAMPTZ     NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ     NOT NULL DEFAULT now()
);
COMMENT ON TABLE erp.suppliers IS 'Supplier master (SUPPLIER.csv). Attribute changes feed dim_suppliers_scd2.';

-- PRODUCT_SUPPLIER.csv (306 rows) - sourcing options; exactly 1 primary per product
CREATE TABLE IF NOT EXISTS erp.product_suppliers (
    product_supplier_id INTEGER         PRIMARY KEY,
    product_id          INTEGER         NOT NULL REFERENCES erp.products (product_id),
    supplier_id         INTEGER         NOT NULL REFERENCES erp.suppliers (supplier_id),
    is_primary          BOOLEAN         NOT NULL DEFAULT FALSE,
    min_order_qty       INTEGER         NOT NULL CHECK (min_order_qty > 0),
    created_at          TIMESTAMPTZ     NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ     NOT NULL DEFAULT now(),
    CONSTRAINT uq_product_suppliers_pair UNIQUE (product_id, supplier_id)
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_product_suppliers_one_primary
    ON erp.product_suppliers (product_id) WHERE is_primary;

-- SUPPLY_ROUTE.csv (28 rows) - one supplier per route, all inbound to istanbul
CREATE TABLE IF NOT EXISTS erp.supply_routes (
    route_id            INTEGER         PRIMARY KEY,
    supplier_id         INTEGER         NOT NULL REFERENCES erp.suppliers (supplier_id),
    origin_city         VARCHAR(32)     NOT NULL,
    destination_city    VARCHAR(32)     NOT NULL,
    transport_mode      VARCHAR(8)      NOT NULL CHECK (transport_mode IN ('air', 'truck', 'sea', 'rail')),
    lead_time_mean_days INTEGER         NOT NULL CHECK (lead_time_mean_days > 0),
    lead_time_std_days  INTEGER         NOT NULL CHECK (lead_time_std_days >= 0),
    shipment_cost       NUMERIC(18, 2)  NOT NULL CHECK (shipment_cost >= 0),
    created_at          TIMESTAMPTZ     NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ     NOT NULL DEFAULT now()
);

-- CUSTOMER_COMPANY.csv (120 rows) - customer_name is treated as PII (hashed in Silver)
CREATE TABLE IF NOT EXISTS erp.customers (
    customer_id         INTEGER         PRIMARY KEY,
    customer_name       VARCHAR(64)     NOT NULL,
    customer_city       VARCHAR(32)     NOT NULL,                 -- Title-case Turkish cities
    customer_segment    VARCHAR(16)     NOT NULL CHECK (customer_segment IN ('Enterprise', 'Key_Account', 'SME')),
    created_at          TIMESTAMPTZ     NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ     NOT NULL DEFAULT now()
);

-- SALES_CHANNEL.csv (4 rows) - Retail has ship_mode NULL (store pickup)
CREATE TABLE IF NOT EXISTS erp.sales_channels (
    channel_id          INTEGER         PRIMARY KEY,
    channel_name        VARCHAR(32)     NOT NULL UNIQUE,
    fulfillment_type    VARCHAR(32)     NOT NULL,
    ship_mode           VARCHAR(16),
    sla_days            INTEGER         NOT NULL CHECK (sla_days >= 0),
    created_at          TIMESTAMPTZ     NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ     NOT NULL DEFAULT now()
);

-- =============================================================================
-- TRANSACTIONAL DATA
-- =============================================================================

-- PURCHASING.csv (3,159 PO lines; order_date 2024-12-17..2025-12-31,
-- receipt_date 2025-01-03..2026-01-30; 324 partial deliveries; currency always USD).
-- Replay lifecycle: INSERT on order_date with receipt_date/qty_received NULL (open PO),
-- UPDATE on receipt_date (goods receipt) -> updated_at moves -> picked by watermark.
-- erp_row_id is a technical key so duplicate po_line_id (chaos injection) can exist.
CREATE TABLE IF NOT EXISTS erp.purchasing (
    erp_row_id          BIGINT          GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    po_line_id          INTEGER         NOT NULL,                 -- business key (not unique by design)
    product_id          INTEGER         NOT NULL REFERENCES erp.products (product_id),
    supplier_id         INTEGER         REFERENCES erp.suppliers (supplier_id),   -- nullable: anomaly target
    route_id            INTEGER         REFERENCES erp.supply_routes (route_id),
    order_date          DATE            NOT NULL,
    receipt_date        DATE,                                     -- NULL while PO is open
    qty_ordered         INTEGER         NOT NULL,
    qty_received        INTEGER,                                  -- NULL while PO is open
    unit_cost           NUMERIC(18, 2)  NOT NULL,                 -- includes event/weather surcharge vs base_cost
    purch_currency      CHAR(3)         NOT NULL DEFAULT 'USD',
    created_at          TIMESTAMPTZ     NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ     NOT NULL DEFAULT now()
);
COMMENT ON COLUMN erp.purchasing.unit_cost IS
    'Actual PO cost. Surcharge is derived downstream as unit_cost - products.base_cost (ratio 0.92..2.54 in source).';
CREATE INDEX IF NOT EXISTS ix_purchasing_po_line_id   ON erp.purchasing (po_line_id);
CREATE INDEX IF NOT EXISTS ix_purchasing_updated_at   ON erp.purchasing (updated_at);
CREATE INDEX IF NOT EXISTS ix_purchasing_order_date   ON erp.purchasing (order_date);
CREATE INDEX IF NOT EXISTS ix_purchasing_receipt_date ON erp.purchasing (receipt_date);

-- SALES.csv (42,204 order lines; 110-121 lines/day over 2025). Insert-only stream.
CREATE TABLE IF NOT EXISTS erp.sales (
    sales_id            INTEGER         PRIMARY KEY,
    product_id          INTEGER         NOT NULL REFERENCES erp.products (product_id),
    customer_id         INTEGER         NOT NULL REFERENCES erp.customers (customer_id),
    channel_id          INTEGER         NOT NULL REFERENCES erp.sales_channels (channel_id),
    order_date          DATE            NOT NULL,
    qty                 INTEGER         NOT NULL,
    unit_price          NUMERIC(18, 2)  NOT NULL,
    discount_rate       NUMERIC(12, 10) NOT NULL DEFAULT 0,       -- source has up to 22 decimals (0..0.4945)
    sale_currency       CHAR(3)         NOT NULL,                 -- EUR | TRY | USD
    created_at          TIMESTAMPTZ     NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ     NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_sales_updated_at ON erp.sales (updated_at);
CREATE INDEX IF NOT EXISTS ix_sales_order_date ON erp.sales (order_date);

-- =============================================================================
-- updated_at triggers (all tables)
-- =============================================================================
DO $$
DECLARE
    t TEXT;
BEGIN
    FOREACH t IN ARRAY ARRAY[
        'products', 'suppliers', 'product_suppliers', 'supply_routes',
        'customers', 'sales_channels', 'purchasing', 'sales'
    ]
    LOOP
        EXECUTE format('DROP TRIGGER IF EXISTS trg_%1$s_updated_at ON erp.%1$I', t);
        EXECUTE format(
            'CREATE TRIGGER trg_%1$s_updated_at BEFORE UPDATE ON erp.%1$I '
            'FOR EACH ROW EXECUTE FUNCTION erp.fn_set_updated_at()', t
        );
    END LOOP;
END;
$$;
