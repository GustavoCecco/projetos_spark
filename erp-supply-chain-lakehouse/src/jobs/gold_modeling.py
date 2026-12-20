"""Gold Layer Dimensional Modeling & Business Marts Job (Silver -> Gold Delta).

Builds:
  * Dimensions:
      - `dim_date`
      - `dim_product` (SCD Type 2)
      - `dim_supplier` (SCD Type 2)
      - `dim_supply_route`
      - `dim_customer` (PII masked)
      - `dim_sales_channel`
  * Facts (with point-in-time SCD2 & ABC joins — Decisions D1 & D3):
      - `fct_purchasing`
      - `fct_sales`
      - `fct_inventory_daily_snapshot`
  * Analytical Business Marts (Databricks SQL Dashboard sources):
      - `mart_supplier_otif_performance`
      - `mart_inventory_risk_health`
      - `mart_data_quality_observability`

Pure Spark DataFrame API + Spark SQL (100% Databricks Serverless compatible).

Usage:
    python -m src.jobs.gold_modeling --ref-date 2025-01-04
"""

from __future__ import annotations

import argparse
import logging
from datetime import date

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from src.config.settings import Settings, get_settings
from src.jobs.common.io_utils import read_delta, write_delta_overwrite
from src.jobs.common.spark_session import get_spark_session

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
)
logger = logging.getLogger("jobs.gold_modeling")

DECIMAL_MONEY = T.DecimalType(18, 2)
DECIMAL_PCT = T.DecimalType(10, 2)
DECIMAL_RATE = T.DecimalType(10, 4)


def _date_key(col_name: str) -> F.Column:
    return F.date_format(F.col(col_name), "yyyyMMdd").cast("int")


# =============================================================================
# Pure DataFrame builders (reused by Phase 4 unit tests)
# =============================================================================
def build_dim_date(calendar_df: DataFrame) -> DataFrame:
    return (
        calendar_df.select(
            _date_key("date").alias("date_key"),
            F.col("date"),
            F.year("date").alias("year"),
            F.quarter("date").alias("quarter"),
            F.concat(F.year("date"), F.lit("-Q"), F.quarter("date")).alias("quarter_label"),
            F.col("month"),
            F.col("week_of_year"),
            F.col("dow"),
            F.col("is_weekend"),
        )
        .dropDuplicates(["date_key"])
        .orderBy("date_key")
    )


def build_fct_purchasing(
    purchasing_df: DataFrame,
    dim_product_df: DataFrame,
    dim_supplier_df: DataFrame,
    routes_df: DataFrame,
    weather_df: DataFrame,
    events_df: DataFrame,
) -> DataFrame:
    """Build `fct_purchasing` with point-in-time SCD2 cost and Decision D1 surcharges."""
    po = purchasing_df.alias("po")
    p = dim_product_df.alias("p")
    s = dim_supplier_df.alias("s")
    r = routes_df.alias("r")
    w = weather_df.select("city", "date", "is_extreme").dropDuplicates(["city", "date"]).alias("w")
    e = (
        events_df.groupBy("city", "date")
        .agg(
            F.lit(True).alias("has_event"),
            F.max("impact_level").alias("max_impact_level"),
        )
        .alias("e")
    )

    joined = (
        po.join(
            p,
            (F.col("po.product_id") == F.col("p.product_id"))
            & (F.col("po.order_date") >= F.col("p.effective_from"))
            & (F.col("po.order_date") <= F.col("p.effective_to")),
            how="left",
        )
        .join(
            s,
            (F.col("po.supplier_id") == F.col("s.supplier_id"))
            & (F.col("po.order_date") >= F.col("s.effective_from"))
            & (F.col("po.order_date") <= F.col("s.effective_to")),
            how="left",
        )
        .join(r, F.col("po.route_id") == F.col("r.route_id"), how="left")
        .join(
            w,
            (F.col("r.origin_city") == F.col("w.city"))
            & (F.col("po.order_date") == F.col("w.date")),
            how="left",
        )
        .join(
            e,
            (F.col("r.origin_city") == F.col("e.city"))
            & (F.col("po.order_date") == F.col("e.date")),
            how="left",
        )
    )

    is_received = F.col("po.receipt_date").isNotNull()
    actual_lt = F.when(is_received, F.datediff(F.col("po.receipt_date"), F.col("po.order_date")))
    sla_lt = F.col("r.lead_time_mean_days") + F.col("r.lead_time_std_days")
    is_partial = F.when(is_received, F.col("po.qty_received") < F.col("po.qty_ordered"))
    is_on_time = F.when(is_received, actual_lt <= sla_lt)
    is_otif = F.when(is_received, is_on_time & (~is_partial))

    # Decision D1: surcharge = GREATEST(unit_cost - base_cost, 0); discounts tracked separately
    base_cost = F.coalesce(F.col("p.base_cost"), F.col("po.unit_cost")).cast(DECIMAL_MONEY)
    surcharge_per_unit = F.greatest(F.col("po.unit_cost") - base_cost, F.lit(0)).cast(DECIMAL_MONEY)
    discount_per_unit = F.greatest(base_cost - F.col("po.unit_cost"), F.lit(0)).cast(DECIMAL_MONEY)
    billable_qty = F.coalesce(F.col("po.qty_received"), F.col("po.qty_ordered"))

    return joined.select(
        F.col("po.po_line_id"),
        F.col("p.product_sk"),
        F.col("po.product_id"),
        F.col("s.supplier_sk"),
        F.col("po.supplier_id"),
        F.col("po.route_id"),
        _date_key("po.order_date").alias("order_date_key"),
        F.when(is_received, _date_key("po.receipt_date")).alias("receipt_date_key"),
        F.col("po.order_date"),
        F.col("po.receipt_date"),
        is_received.alias("is_received"),
        F.col("po.qty_ordered"),
        F.col("po.qty_received"),
        F.col("po.unit_cost").cast(DECIMAL_MONEY).alias("unit_cost"),
        base_cost.alias("base_cost_at_order"),
        surcharge_per_unit.alias("surcharge_per_unit"),
        discount_per_unit.alias("discount_per_unit"),
        (surcharge_per_unit * billable_qty).cast(DECIMAL_MONEY).alias("total_surcharge_cost"),
        (F.col("po.unit_cost") * billable_qty).cast(DECIMAL_MONEY).alias("total_po_cost"),
        F.col("po.purch_currency"),
        actual_lt.alias("actual_lead_time_days"),
        F.col("r.lead_time_mean_days").alias("expected_lead_time_days"),
        sla_lt.alias("sla_lead_time_days"),
        F.when(
            is_received,
            (F.col("po.qty_received") / F.col("po.qty_ordered")).cast(DECIMAL_RATE),
        ).alias("fill_rate"),
        is_partial.alias("is_partial_delivery"),
        is_on_time.alias("is_on_time"),
        is_otif.alias("is_otif"),
        F.coalesce(F.col("w.is_extreme"), F.lit(False)).alias("has_extreme_weather"),
        F.coalesce(F.col("e.has_event"), F.lit(False)).alias("has_special_event"),
        F.coalesce(F.col("e.max_impact_level"), F.lit(0))
        .cast(T.DecimalType(6, 4))
        .alias("event_impact_level"),
    )


def build_fct_sales(
    sales_df: DataFrame,
    dim_product_df: DataFrame,
    abc_df: DataFrame,
) -> DataFrame:
    """Build `fct_sales` using point-in-time SCD2 `base_cost` and Decision D3 `abc_class`."""
    sa = sales_df.alias("sa")
    p = dim_product_df.alias("p")
    abc = abc_df.dropDuplicates(["product_id", "period_start", "period_end"]).alias("abc")

    joined = sa.join(
        p,
        (F.col("sa.product_id") == F.col("p.product_id"))
        & (F.col("sa.order_date") >= F.col("p.effective_from"))
        & (F.col("sa.order_date") <= F.col("p.effective_to")),
        how="left",
    ).join(
        abc,
        (F.col("sa.product_id") == F.col("abc.product_id"))
        & (F.col("sa.order_date") >= F.col("abc.period_start"))
        & (F.col("sa.order_date") <= F.col("abc.period_end")),
        how="left",
    )

    gross_rev = (F.col("sa.qty") * F.col("sa.unit_price")).cast(DECIMAL_MONEY)
    net_rev = (
        F.col("sa.qty") * F.col("sa.unit_price") * (F.lit(1) - F.col("sa.discount_rate"))
    ).cast(DECIMAL_MONEY)
    cogs = (F.col("sa.qty") * F.col("p.base_cost")).cast(DECIMAL_MONEY)
    gross_margin = (net_rev - cogs).cast(DECIMAL_MONEY)

    return joined.select(
        F.col("sa.sales_id"),
        F.col("p.product_sk"),
        F.col("sa.product_id"),
        F.col("sa.customer_id"),
        F.col("sa.channel_id"),
        _date_key("sa.order_date").alias("order_date_key"),
        F.col("sa.order_date"),
        F.col("p.category"),
        F.coalesce(F.col("abc.abc_class"), F.lit("UNCLASSIFIED")).alias("abc_class"),
        F.col("sa.qty"),
        F.col("sa.unit_price").cast(DECIMAL_MONEY).alias("unit_price"),
        F.col("sa.discount_rate"),
        F.col("p.base_cost").cast(DECIMAL_MONEY).alias("unit_base_cost"),
        gross_rev.alias("gross_revenue"),
        net_rev.alias("net_revenue"),
        cogs.alias("cogs"),
        gross_margin.alias("gross_margin"),
        F.when(net_rev > 0, (gross_margin / net_rev * F.lit(100)).cast(DECIMAL_PCT)).alias(
            "gross_margin_pct"
        ),
        F.col("sa.sale_currency"),
    )


def build_fct_inventory_daily_snapshot(
    daily_stock_df: DataFrame,
    dim_product_df: DataFrame,
    product_suppliers_df: DataFrame,
    abc_df: DataFrame,
) -> DataFrame:
    """Build `fct_inventory_daily_snapshot` (grain: `product_sk` x `date_key`)."""
    st = daily_stock_df.alias("st")
    p = dim_product_df.alias("p")
    abc = abc_df.dropDuplicates(["product_id", "period_start", "period_end"]).alias("abc")
    primary_moq = (
        product_suppliers_df.filter(F.col("is_primary"))
        .select("product_id", "min_order_qty")
        .dropDuplicates(["product_id"])
        .alias("ps")
    )

    joined = (
        st.join(
            p,
            (F.col("st.product_id") == F.col("p.product_id"))
            & (F.col("st.date") >= F.col("p.effective_from"))
            & (F.col("st.date") <= F.col("p.effective_to")),
            how="left",
        )
        .join(
            abc,
            (F.col("st.product_id") == F.col("abc.product_id"))
            & (F.col("st.date") >= F.col("abc.period_start"))
            & (F.col("st.date") <= F.col("abc.period_end")),
            how="left",
        )
        .join(primary_moq, F.col("st.product_id") == F.col("ps.product_id"), how="left")
    )

    available_qty = F.greatest(F.col("st.on_hand_qty") - F.col("st.reserved_qty"), F.lit(0))
    safety_stock_qty = F.greatest(
        (F.coalesce(F.col("ps.min_order_qty"), F.lit(100)) * F.lit(0.25)).cast("int"),
        F.lit(25),
    )
    inv_value = (F.col("st.on_hand_qty") * F.col("p.base_cost")).cast(DECIMAL_MONEY)
    daily_holding = (inv_value * F.col("p.holding_cost_rate") / F.lit(365)).cast(DECIMAL_MONEY)

    return joined.select(
        F.col("p.product_sk"),
        _date_key("st.date").alias("date_key"),
        F.col("st.date"),
        F.col("st.product_id"),
        F.col("p.category"),
        F.coalesce(F.col("abc.abc_class"), F.lit("UNCLASSIFIED")).alias("abc_class"),
        F.col("st.on_hand_qty"),
        F.col("st.in_transit_qty"),
        F.col("st.reserved_qty"),
        available_qty.alias("available_qty"),
        safety_stock_qty.alias("safety_stock_qty"),
        inv_value.alias("inventory_value"),
        daily_holding.alias("daily_holding_cost"),
        (F.col("st.on_hand_qty") == 0).alias("is_stockout"),
        (available_qty < safety_stock_qty).alias("is_below_safety_stock"),
    )


def build_mart_supplier_otif_performance(
    fct_purchasing_df: DataFrame,
    dim_supplier_df: DataFrame,
    dim_route_df: DataFrame,
    dim_date_df: DataFrame,
) -> DataFrame:
    """Analytical mart 1: Supplier OTIF %, lead time P95, and surcharge impact by quarter."""
    fp = fct_purchasing_df.alias("fp")
    s = dim_supplier_df.alias("s")
    r = dim_route_df.alias("r")
    d = dim_date_df.select("date_key", "quarter_label").alias("d")

    base = (
        fp.join(s, F.col("fp.supplier_sk") == F.col("s.supplier_sk"), how="left")
        .join(r, F.col("fp.route_id") == F.col("r.route_id"), how="left")
        .join(d, F.col("fp.order_date_key") == F.col("d.date_key"), how="left")
    )

    agg = base.groupBy(
        F.col("fp.supplier_id"),
        F.col("s.supplier_name"),
        F.col("s.supplier_country"),
        F.col("r.transport_mode"),
        F.col("d.quarter_label"),
    ).agg(
        F.count("fp.po_line_id").alias("total_pos"),
        F.sum(F.when(F.col("fp.is_received"), 1).otherwise(0)).alias("received_pos"),
        F.sum(F.when(F.col("fp.is_otif"), 1).otherwise(0)).alias("otif_pos"),
        F.sum(F.when(F.col("fp.is_on_time"), 1).otherwise(0)).alias("on_time_pos"),
        F.sum(F.when(F.col("fp.is_partial_delivery"), 1).otherwise(0)).alias(
            "partial_delivery_pos"
        ),
        F.round(F.avg("fp.actual_lead_time_days"), 2).alias("avg_lead_time_days"),
        F.expr("percentile_approx(fp.actual_lead_time_days, 0.95)").alias("p95_lead_time_days"),
        F.sum("fp.total_po_cost").cast(DECIMAL_MONEY).alias("total_po_cost"),
        F.sum("fp.total_surcharge_cost").cast(DECIMAL_MONEY).alias("total_surcharge_cost"),
        F.avg("fp.surcharge_per_unit").cast(DECIMAL_MONEY).alias("avg_surcharge_per_unit"),
        F.sum(
            F.when(F.col("fp.has_extreme_weather"), F.col("fp.total_surcharge_cost")).otherwise(0)
        )
        .cast(DECIMAL_MONEY)
        .alias("extreme_weather_surcharge_cost"),
        F.sum(F.when(F.col("fp.has_special_event"), F.col("fp.total_surcharge_cost")).otherwise(0))
        .cast(DECIMAL_MONEY)
        .alias("special_event_surcharge_cost"),
    )

    return agg.select(
        "supplier_id",
        "supplier_name",
        "supplier_country",
        "transport_mode",
        "quarter_label",
        "total_pos",
        "received_pos",
        "otif_pos",
        F.when(
            F.col("received_pos") > 0,
            (F.col("otif_pos") / F.col("received_pos") * 100).cast(DECIMAL_PCT),
        ).alias("otif_rate_pct"),
        F.when(
            F.col("received_pos") > 0,
            (F.col("on_time_pos") / F.col("received_pos") * 100).cast(DECIMAL_PCT),
        ).alias("on_time_rate_pct"),
        F.when(
            F.col("received_pos") > 0,
            (F.col("partial_delivery_pos") / F.col("received_pos") * 100).cast(DECIMAL_PCT),
        ).alias("partial_delivery_rate_pct"),
        "avg_lead_time_days",
        "p95_lead_time_days",
        "total_po_cost",
        "total_surcharge_cost",
        "avg_surcharge_per_unit",
        "extreme_weather_surcharge_cost",
        "special_event_surcharge_cost",
    )


def build_mart_inventory_risk_health(
    fct_inventory_df: DataFrame,
    fct_sales_df: DataFrame,
) -> DataFrame:
    """Analytical mart 2: Stockout risk, holding cost, and turnover by category & ABC class."""
    inv_agg = fct_inventory_df.groupBy("category", "abc_class").agg(
        F.countDistinct("product_id").alias("sku_count"),
        F.count(F.lit(1)).alias("snapshot_days"),
        F.sum(F.when(F.col("is_stockout"), 1).otherwise(0)).alias("stockout_days"),
        F.sum(F.when(F.col("is_below_safety_stock"), 1).otherwise(0)).alias("below_safety_days"),
        F.countDistinct(F.when(F.col("is_below_safety_stock"), F.col("product_id"))).alias(
            "skus_below_safety_stock"
        ),
        F.avg("inventory_value").cast(DECIMAL_MONEY).alias("avg_inventory_value"),
        F.sum("daily_holding_cost").cast(DECIMAL_MONEY).alias("total_holding_cost"),
    )

    cogs_agg = fct_sales_df.groupBy("category", "abc_class").agg(
        F.sum("cogs").cast(DECIMAL_MONEY).alias("total_cogs"),
        F.sum("net_revenue").cast(DECIMAL_MONEY).alias("total_net_revenue"),
    )

    return inv_agg.join(cogs_agg, on=["category", "abc_class"], how="left").select(
        "category",
        "abc_class",
        "sku_count",
        "snapshot_days",
        "stockout_days",
        F.when(
            F.col("snapshot_days") > 0,
            (F.col("stockout_days") / F.col("snapshot_days") * 100).cast(DECIMAL_PCT),
        ).alias("stockout_rate_pct"),
        "below_safety_days",
        "skus_below_safety_stock",
        "avg_inventory_value",
        "total_holding_cost",
        F.coalesce(F.col("total_cogs"), F.lit(0)).cast(DECIMAL_MONEY).alias("total_cogs"),
        F.coalesce(F.col("total_net_revenue"), F.lit(0))
        .cast(DECIMAL_MONEY)
        .alias("total_net_revenue"),
        F.when(
            F.col("avg_inventory_value") > 0,
            (F.coalesce(F.col("total_cogs"), F.lit(0)) / F.col("avg_inventory_value")).cast(
                DECIMAL_RATE
            ),
        ).alias("inventory_turnover"),
    )


def build_mart_data_quality_observability(
    dq_metrics_df: DataFrame,
    quarantine_df: DataFrame,
) -> DataFrame:
    """Analytical mart 3: Daily processed vs. quarantined counts and top failing rules."""
    exploded = (
        quarantine_df.select(
            "_ref_date", "source_table", F.explode("failed_rules").alias("rule_name")
        )
        .groupBy("_ref_date", "source_table", "rule_name")
        .agg(F.count(F.lit(1)).alias("rule_fail_count"))
    )

    rule_rank = Window.partitionBy("_ref_date", "source_table").orderBy(
        F.col("rule_fail_count").desc(), F.col("rule_name").asc()
    )
    top_rule = (
        exploded.withColumn("_rn", F.row_number().over(rule_rank))
        .filter(F.col("_rn") == 1)
        .select(
            "_ref_date",
            "source_table",
            F.col("rule_name").alias("top_failing_rule"),
            F.col("rule_fail_count").alias("top_failing_rule_count"),
        )
    )

    return (
        dq_metrics_df.join(top_rule, on=["_ref_date", "source_table"], how="left")
        .select(
            "_ref_date",
            "source_table",
            "total_rows",
            "valid_rows",
            "quarantined_rows",
            "warning_rows",
            (F.col("invalid_rate") * F.lit(100)).cast(DECIMAL_PCT).alias("invalid_rate_pct"),
            "threshold_breached",
            "top_failing_rule",
            F.coalesce(F.col("top_failing_rule_count"), F.lit(0)).alias("top_failing_rule_count"),
            "_audited_at",
        )
        .orderBy(F.col("_ref_date").desc(), F.col("source_table").asc())
    )


# =============================================================================
# Main Gold orchestrator
# =============================================================================
def build_gold_layer(
    spark: SparkSession,
    *,
    ref_date: str | None = None,
    settings: Settings | None = None,
) -> dict[str, int]:
    """Read conformed Silver tables and write all Gold dimensions, facts, and marts."""
    cfg = settings or get_settings()
    counts: dict[str, int] = {}

    # Read Silver inputs
    s_calendar = read_delta(spark, "silver", "silver_calendar", cfg)
    s_products = read_delta(spark, "silver", "dim_products_scd2", cfg)
    s_suppliers = read_delta(spark, "silver", "dim_suppliers_scd2", cfg)
    s_routes = read_delta(spark, "silver", "silver_supply_routes", cfg)
    s_ps = read_delta(spark, "silver", "silver_product_suppliers", cfg)
    s_customers = read_delta(spark, "silver", "silver_customers", cfg)
    s_channels = read_delta(spark, "silver", "silver_sales_channels", cfg)
    s_abc = read_delta(spark, "silver", "silver_abc_segment", cfg)
    s_purchasing = read_delta(spark, "silver", "silver_purchasing", cfg)
    s_sales = read_delta(spark, "silver", "silver_sales", cfg)
    s_stock = read_delta(spark, "silver", "silver_daily_stock", cfg)
    s_weather = read_delta(spark, "silver", "silver_weather", cfg)
    s_events = read_delta(spark, "silver", "silver_special_events", cfg)
    s_quarantine = read_delta(spark, "silver", "silver_quarantine", cfg)
    s_dq_metrics = read_delta(spark, "silver", "silver_dq_metrics", cfg)

    # 1. Dimensions
    dim_date = build_dim_date(s_calendar)
    dim_product = s_products.select(
        "product_sk",
        "product_id",
        "product_code",
        "product_name",
        "category",
        "uom",
        "is_active",
        "pro_currency",
        "base_price",
        "base_cost",
        "holding_cost_rate",
        "effective_from",
        "effective_to",
        "is_current",
    )
    dim_supplier = s_suppliers.select(
        "supplier_sk",
        "supplier_id",
        "supplier_name",
        "supplier_city",
        "supplier_country",
        "is_active",
        "effective_from",
        "effective_to",
        "is_current",
    )
    dim_supply_route = s_routes.select(
        "route_id",
        "supplier_id",
        "origin_city",
        "destination_city",
        "transport_mode",
        "lead_time_mean_days",
        "lead_time_std_days",
        "shipment_cost",
    )
    dim_customer = s_customers.select(
        "customer_id", "customer_name_hash", "customer_city", "customer_segment"
    )
    dim_sales_channel = s_channels.select(
        "channel_id", "channel_name", "fulfillment_type", "ship_mode", "sla_days"
    )

    # 2. Facts
    fct_purchasing = build_fct_purchasing(
        s_purchasing, dim_product, dim_supplier, dim_supply_route, s_weather, s_events
    )
    fct_sales = build_fct_sales(s_sales, dim_product, s_abc)
    fct_inventory = build_fct_inventory_daily_snapshot(s_stock, dim_product, s_ps, s_abc)

    # 3. Analytical Business Marts
    mart_otif = build_mart_supplier_otif_performance(
        fct_purchasing, dim_supplier, dim_supply_route, dim_date
    )
    mart_inventory = build_mart_inventory_risk_health(fct_inventory, fct_sales)
    mart_dq = build_mart_data_quality_observability(s_dq_metrics, s_quarantine)

    gold_tables: dict[str, DataFrame] = {
        "dim_date": dim_date,
        "dim_product": dim_product,
        "dim_supplier": dim_supplier,
        "dim_supply_route": dim_supply_route,
        "dim_customer": dim_customer,
        "dim_sales_channel": dim_sales_channel,
        "fct_purchasing": fct_purchasing,
        "fct_sales": fct_sales,
        "fct_inventory_daily_snapshot": fct_inventory,
        "mart_supplier_otif_performance": mart_otif,
        "mart_inventory_risk_health": mart_inventory,
        "mart_data_quality_observability": mart_dq,
    }

    for table_name, df in gold_tables.items():
        write_delta_overwrite(df, "gold", table_name, cfg, overwrite_schema=True)
        row_count = read_delta(spark, "gold", table_name, cfg).count()
        counts[table_name] = row_count
        logger.info("Gold %-32s | rows=%6d (ref_date=%s)", table_name, row_count, ref_date or "all")

    return counts


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build Gold Star Schema and Analytical Marts.")
    parser.add_argument(
        "--ref-date",
        default=None,
        type=date.fromisoformat,
        help="Optional operational date label for logging/orchestration (YYYY-MM-DD)",
    )
    args = parser.parse_args(argv)

    settings = get_settings()
    spark = get_spark_session("gold-modeling", settings=settings)
    try:
        build_gold_layer(
            spark,
            ref_date=args.ref_date.isoformat() if args.ref_date else None,
            settings=settings,
        )
    finally:
        if settings.execution_mode == "local":
            spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
