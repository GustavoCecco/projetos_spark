-- =============================================================================
-- Databricks AI/BI SQL Dashboard Queries — ERP & Supply Chain Data Lakehouse
-- -----------------------------------------------------------------------------
-- Target catalog: `erp_lakehouse` (if using the Free Edition default catalog,
-- replace `erp_lakehouse` with `workspace` or run `USE CATALOG workspace;`).
-- Each numbered query maps cleanly to one Databricks AI/BI Dashboard widget.
-- =============================================================================

USE CATALOG erp_lakehouse;

-- =============================================================================
-- WIDGET 1 (KPI Counters): Executive Supply Chain & Data Quality Snapshot
-- Suggested visuals: 5 Counter widgets on the top row of the dashboard
-- =============================================================================
WITH po_kpi AS (
    SELECT
        ROUND(100.0 * SUM(CASE WHEN is_otif THEN 1 ELSE 0 END)
              / NULLIF(SUM(CASE WHEN is_received THEN 1 ELSE 0 END), 0), 2) AS overall_otif_pct,
        ROUND(SUM(total_surcharge_cost), 2)                                 AS total_surcharge_cost,
        COUNT(*)                                                            AS total_po_lines
    FROM gold.fct_purchasing
),
sales_kpi AS (
    SELECT
        ROUND(SUM(net_revenue), 2)  AS total_net_revenue,
        ROUND(SUM(gross_margin), 2) AS total_gross_margin,
        ROUND(100.0 * SUM(gross_margin) / NULLIF(SUM(net_revenue), 0), 2) AS gross_margin_pct
    FROM gold.fct_sales
),
inv_kpi AS (
    SELECT
        SUM(CASE WHEN is_stockout THEN 1 ELSE 0 END) AS total_stockout_days,
        ROUND(AVG(inventory_value), 2)               AS avg_sku_inventory_value
    FROM gold.fct_inventory_daily_snapshot
),
dq_kpi AS (
    SELECT
        ROUND(100.0 * SUM(valid_rows) / NULLIF(SUM(total_rows), 0), 2) AS dq_pass_rate_pct,
        SUM(quarantined_rows)                                          AS total_quarantined_rows
    FROM gold.mart_data_quality_observability
)
SELECT
    po.overall_otif_pct,
    po.total_surcharge_cost,
    po.total_po_lines,
    sa.total_net_revenue,
    sa.total_gross_margin,
    sa.gross_margin_pct,
    inv.total_stockout_days,
    inv.avg_sku_inventory_value,
    dq.dq_pass_rate_pct,
    dq.total_quarantined_rows
FROM po_kpi po
CROSS JOIN sales_kpi sa
CROSS JOIN inv_kpi inv
CROSS JOIN dq_kpi dq;


-- =============================================================================
-- WIDGET 2 (Bar Chart / Table): Supplier OTIF % & Lead Time (Avg / P95)
-- Suggested visual: Horizontal bar chart (Y: supplier_name, X: otif_rate_pct,
--                   Group/Color: transport_mode) + Detail table
-- =============================================================================
SELECT
    supplier_name,
    supplier_country,
    transport_mode,
    quarter_label,
    total_pos,
    received_pos,
    otif_rate_pct,
    on_time_rate_pct,
    partial_delivery_rate_pct,
    avg_lead_time_days,
    p95_lead_time_days,
    total_po_cost,
    total_surcharge_cost
FROM gold.mart_supplier_otif_performance
ORDER BY quarter_label, otif_rate_pct ASC NULLS LAST, total_surcharge_cost DESC;


-- =============================================================================
-- WIDGET 3 (Stacked Bar Chart): Surcharge Impact (Weather vs. Special Events)
-- Decision D1: surcharge = GREATEST(unit_cost - point-in-time base_cost, 0)
-- Suggested visual: Stacked bar (X: supplier_name, Y: weather/event/other surcharge)
-- =============================================================================
SELECT
    supplier_name,
    transport_mode,
    quarter_label,
    SUM(extreme_weather_surcharge_cost) AS weather_surcharge_cost,
    SUM(special_event_surcharge_cost)   AS event_surcharge_cost,
    GREATEST(
        SUM(total_surcharge_cost)
        - SUM(extreme_weather_surcharge_cost)
        - SUM(special_event_surcharge_cost),
        0
    )                                   AS baseline_surcharge_cost,
    SUM(total_surcharge_cost)           AS total_surcharge_cost
FROM gold.mart_supplier_otif_performance
GROUP BY supplier_name, transport_mode, quarter_label
ORDER BY total_surcharge_cost DESC;


-- =============================================================================
-- WIDGET 4 (Grouped Bar / Heatmap): Inventory Risk & Turnover by ABC Class
-- Decision D3: Enriched with point-in-time ABC_SEGMENT classification
-- Suggested visual: Grouped bar (X: abc_class, Y: stockout_days / total_holding_cost)
--                   + Top-risk categories table
-- =============================================================================
SELECT
    category,
    abc_class,
    sku_count,
    snapshot_days,
    stockout_days,
    stockout_rate_pct,
    skus_below_safety_stock,
    avg_inventory_value,
    total_holding_cost,
    total_cogs,
    inventory_turnover
FROM gold.mart_inventory_risk_health
ORDER BY stockout_days DESC, skus_below_safety_stock DESC, total_holding_cost DESC;


-- =============================================================================
-- WIDGET 5 (Line / Area Chart): Daily Net Revenue, COGS & Gross Margin by ABC
-- Suggested visual: Line chart (X: order_date, Y: net_revenue, Series: abc_class)
-- =============================================================================
SELECT
    s.order_date,
    d.quarter_label,
    s.abc_class,
    COUNT(s.sales_id)           AS order_lines,
    SUM(s.qty)                  AS total_units_sold,
    ROUND(SUM(s.net_revenue), 2) AS net_revenue,
    ROUND(SUM(s.cogs), 2)        AS total_cogs,
    ROUND(SUM(s.gross_margin), 2) AS gross_margin,
    ROUND(100.0 * SUM(s.gross_margin) / NULLIF(SUM(s.net_revenue), 0), 2) AS gross_margin_pct
FROM gold.fct_sales s
JOIN gold.dim_date d ON s.order_date_key = d.date_key
GROUP BY s.order_date, d.quarter_label, s.abc_class
ORDER BY s.order_date, s.abc_class;


-- =============================================================================
-- WIDGET 6 (Combo Chart + Audit Table): Data Quality Observability & Quarantine
-- Suggested visual: Bar chart (X: _ref_date, Y: valid_rows vs quarantined_rows)
--                   + Table showing top_failing_rule per table/day
-- =============================================================================
SELECT
    _ref_date,
    source_table,
    total_rows,
    valid_rows,
    quarantined_rows,
    warning_rows,
    invalid_rate_pct,
    threshold_breached,
    COALESCE(top_failing_rule, 'NONE') AS top_failing_rule,
    top_failing_rule_count
FROM gold.mart_data_quality_observability
ORDER BY _ref_date DESC, quarantined_rows DESC, source_table ASC;


-- =============================================================================
-- WIDGET 7 (Table): SCD Type 2 Product Price & Cost Version History
-- Proves point-in-time slowly changing dimension tracking in Unity Catalog
-- =============================================================================
WITH changed_products AS (
    SELECT product_id
    FROM gold.dim_product
    GROUP BY product_id
    HAVING COUNT(*) > 1
)
SELECT
    p.product_id,
    p.product_code,
    p.category,
    p.base_price,
    p.base_cost,
    p.is_active,
    p.effective_from,
    p.effective_to,
    p.is_current
FROM gold.dim_product p
JOIN changed_products c ON p.product_id = c.product_id
ORDER BY p.product_id, p.effective_from;
