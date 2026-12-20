"""Silver Layer Transformation Job (Bronze Delta -> Silver Delta + SCD2 + Quarantine).

Applies:
  1. Schema standardization (Decimal(18, 2) for currency, ISO dates, trimmed strings)
  2. Window-based deduplication (`row_number()` ordered by `updated_at DESC, _ingested_at DESC`)
  3. Deterministic SHA-256 PII masking on `customer_name` (Decision D5)
  4. Declarative Data Quality Gate routing invalid records to `silver_quarantine`
     and daily metrics to `silver_dq_metrics` (hard fail if `invalid_rate > threshold`)
  5. Atomic Delta `MERGE INTO` SCD Type 2 for `dim_products_scd2` and `dim_suppliers_scd2`
  6. Delta `MERGE INTO` upserts on all conformed master and transactional tables

Pure Spark DataFrame API + Spark SQL (100% Databricks Serverless compatible).

Usage:
    python -m src.jobs.silver_transform --ref-date 2025-01-03
"""

from __future__ import annotations

import argparse
import logging
from datetime import date
from functools import reduce

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from src.config.settings import Settings, get_settings
from src.jobs.common.dq_rules import (
    DQ_METRICS_SCHEMA,
    QUARANTINE_SCHEMA,
    DQResult,
    DQRule,
    evaluate_dq_rules,
)
from src.jobs.common.io_utils import (
    delta_table_exists,
    merge_delta_upsert,
    read_delta,
    sql_table_ref,
    write_delta_overwrite,
    write_delta_replace_where,
)
from src.jobs.common.spark_session import get_spark_session

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
)
logger = logging.getLogger("jobs.silver_transform")

DECIMAL_MONEY = T.DecimalType(18, 2)
END_OF_TIME = "9999-12-31"

# =============================================================================
# Declarative DQ rule suites per Silver entity
# =============================================================================
PRODUCT_DQ_RULES = [
    DQRule("product_id_not_null", "product_id IS NOT NULL"),
    DQRule("product_code_not_null", "product_code IS NOT NULL AND length(product_code) > 0"),
    DQRule("base_price_non_negative", "base_price >= 0"),
    DQRule("base_cost_non_negative", "base_cost >= 0"),
    DQRule("holding_cost_rate_valid", "holding_cost_rate >= 0 AND holding_cost_rate <= 1"),
]

SUPPLIER_DQ_RULES = [
    DQRule("supplier_id_not_null", "supplier_id IS NOT NULL"),
    DQRule("supplier_name_not_null", "supplier_name IS NOT NULL AND length(supplier_name) > 0"),
]

PURCHASING_DQ_RULES = [
    DQRule("po_line_id_not_null", "po_line_id IS NOT NULL"),
    DQRule("product_id_not_null", "product_id IS NOT NULL"),
    DQRule("supplier_id_not_null", "supplier_id IS NOT NULL"),
    DQRule("route_id_not_null", "route_id IS NOT NULL"),
    DQRule("order_date_not_null", "order_date IS NOT NULL"),
    DQRule("qty_ordered_positive", "qty_ordered > 0"),
    DQRule("qty_received_non_negative", "qty_received IS NULL OR qty_received >= 0"),
    DQRule("unit_cost_positive", "unit_cost > 0"),
    DQRule("receipt_after_order", "receipt_date IS NULL OR receipt_date >= order_date"),
]

SALES_DQ_RULES = [
    DQRule("sales_id_not_null", "sales_id IS NOT NULL"),
    DQRule("product_id_not_null", "product_id IS NOT NULL"),
    DQRule("customer_id_not_null", "customer_id IS NOT NULL"),
    DQRule("channel_id_not_null", "channel_id IS NOT NULL"),
    DQRule("order_date_not_null", "order_date IS NOT NULL"),
    DQRule("qty_positive", "qty > 0"),
    DQRule("unit_price_non_negative", "unit_price >= 0"),
    DQRule("discount_rate_valid", "discount_rate >= 0 AND discount_rate <= 1"),
]

DAILY_STOCK_DQ_RULES = [
    DQRule("product_id_not_null", "product_id IS NOT NULL"),
    DQRule("date_not_null", "date IS NOT NULL"),
    DQRule("on_hand_non_negative", "on_hand_qty >= 0"),
    DQRule("in_transit_non_negative", "in_transit_qty >= 0"),
    DQRule("reserved_non_negative", "reserved_qty >= 0"),
]

WEATHER_DQ_RULES = [
    DQRule("date_not_null", "date IS NOT NULL"),
    DQRule("city_not_null", "city IS NOT NULL AND length(city) > 0"),
    DQRule("precip_non_negative", "precip_mm >= 0"),
    # Decision D6: flag extreme precipitation outliers (> 500mm) as warning, not quarantine
    DQRule("precip_outlier_warning", "precip_mm <= 500", severity="warning"),
]

SPECIAL_EVENTS_DQ_RULES = [
    DQRule("event_id_not_null", "event_id IS NOT NULL"),
    DQRule("date_not_null", "date IS NOT NULL"),
    DQRule("city_not_null", "city IS NOT NULL AND length(city) > 0"),
    DQRule("impact_level_non_negative", "impact_level >= 0"),
]

PRODUCT_SCD2_TRACKED = [
    "product_code",
    "product_name",
    "category",
    "uom",
    "is_active",
    "pro_currency",
    "base_price",
    "base_cost",
    "holding_cost_rate",
]

SUPPLIER_SCD2_TRACKED = [
    "supplier_name",
    "supplier_city",
    "supplier_country",
    "is_active",
]


# =============================================================================
# Reusable transformation primitives (imported directly by Phase 4 unit tests)
# =============================================================================
def deduplicate_by_key(
    df: DataFrame, key_columns: list[str], order_columns: list[str]
) -> DataFrame:
    """Keep the latest record per `key_columns` using `row_number()`."""
    window = Window.partitionBy(*[F.col(c) for c in key_columns]).orderBy(
        *[F.col(c).desc_nulls_last() for c in order_columns]
    )
    return (
        df.withColumn("_dedup_rn", F.row_number().over(window))
        .filter(F.col("_dedup_rn") == 1)
        .drop("_dedup_rn")
    )


def mask_pii_column(df: DataFrame, source_col: str, target_col: str, salt: str) -> DataFrame:
    """Replace a sensitive string column with a deterministic salted SHA-256 hash."""
    return df.withColumn(
        target_col,
        F.sha2(F.concat(F.coalesce(F.col(source_col), F.lit("")), F.lit(salt)), 256),
    ).drop(source_col)


def apply_scd2_merge(
    spark: SparkSession,
    incoming_df: DataFrame,
    *,
    table_name: str,
    natural_key: str,
    surrogate_key_col: str,
    tracked_columns: list[str],
    ref_date: str,
    settings: Settings,
) -> int:
    """Maintain an SCD Type 2 Delta dimension table using an atomic `MERGE INTO`.

    - First load: initializes all rows as current (`is_current = true`), setting
      `effective_from = least(to_date(updated_at), ref_date)` so historical
      point-in-time joins cover opening backlog orders (e.g. 2024-12-17).
    - Incremental loads: compares `_attr_hash` against active rows; expires
      changed rows (`effective_to = ref_date - 1d, is_current = false`) and
      inserts new active versions in a single atomic Delta `MERGE INTO`.
    - Idempotent: re-running the same `ref_date` with identical attributes
      produces zero duplicate versions.
    """
    attr_hash_expr = F.sha2(
        F.concat_ws(
            "||",
            *[F.coalesce(F.col(c).cast("string"), F.lit("__NULL__")) for c in tracked_columns],
        ),
        256,
    )

    business_cols = [natural_key, *tracked_columns]
    exists = delta_table_exists(spark, "silver", table_name, settings)

    if not exists:
        if "updated_at" in incoming_df.columns:
            eff_from = F.least(F.to_date(F.col("updated_at")), F.to_date(F.lit(ref_date)))
        else:
            eff_from = F.to_date(F.lit(ref_date))

        initial_df = (
            incoming_df.select(
                *business_cols, *(["updated_at"] if "updated_at" in incoming_df.columns else [])
            )
            .withColumn("effective_from", eff_from)
            .withColumn("effective_to", F.to_date(F.lit(END_OF_TIME)))
            .withColumn("is_current", F.lit(True))
            .withColumn("_attr_hash", attr_hash_expr)
            .withColumn(
                surrogate_key_col,
                F.sha2(
                    F.concat_ws(
                        "|",
                        F.col(natural_key).cast("string"),
                        F.col("effective_from").cast("string"),
                    ),
                    256,
                ),
            )
            .withColumn("_silver_updated_at", F.current_timestamp())
            .select(
                surrogate_key_col,
                *business_cols,
                "effective_from",
                "effective_to",
                "is_current",
                "_attr_hash",
                "_silver_updated_at",
            )
        )
        write_delta_overwrite(initial_df, "silver", table_name, settings, overwrite_schema=True)
        count = initial_df.count()
        logger.info("Initialized SCD2 %s with %d rows.", table_name, count)
        return count

    # Incremental SCD2 merge
    prepared = (
        incoming_df.select(*business_cols)
        .withColumn("_attr_hash", attr_hash_expr)
        .withColumn("effective_from", F.to_date(F.lit(ref_date)))
        .withColumn("effective_to", F.to_date(F.lit(END_OF_TIME)))
        .withColumn("is_current", F.lit(True))
        .withColumn(
            surrogate_key_col,
            F.sha2(
                F.concat_ws(
                    "|",
                    F.col(natural_key).cast("string"),
                    F.col("effective_from").cast("string"),
                ),
                256,
            ),
        )
        .withColumn("_silver_updated_at", F.current_timestamp())
    )

    if prepared.isEmpty():
        logger.info("SCD2 %s: 0 incoming rows for ref_date=%s (no-op).", table_name, ref_date)
        return 0

    current_target = (
        read_delta(spark, "silver", table_name, settings)
        .filter(F.col("is_current"))
        .select(
            F.col(natural_key).alias("_t_key"),
            F.col("_attr_hash").alias("_t_hash"),
            F.col("effective_from").alias("_t_eff_from"),
        )
    )

    joined = prepared.join(
        current_target, prepared[natural_key] == current_target["_t_key"], how="left"
    )

    # New entities (not yet in target)
    new_rows = joined.filter(F.col("_t_key").isNull()).select(prepared.columns)

    # Existing entities whose tracked attributes actually changed on a strictly later date
    changed_rows = joined.filter(
        F.col("_t_key").isNotNull()
        & (F.col("_attr_hash") != F.col("_t_hash"))
        & (F.col("effective_from") > F.col("_t_eff_from"))
    ).select(prepared.columns)

    # Rows with non-null `_merge_key` match & expire existing active rows;
    # rows with NULL `_merge_key` always hit `WHEN NOT MATCHED` and insert new versions.
    expire_rows = changed_rows.withColumn("_merge_key", F.col(natural_key))
    insert_rows = new_rows.unionByName(changed_rows).withColumn(
        "_merge_key", F.lit(None).cast(prepared.schema[natural_key].dataType)
    )
    staged_updates = expire_rows.unionByName(insert_rows)

    staged_count = staged_updates.count()
    if staged_count == 0:
        logger.info("SCD2 %s: no attribute changes detected for ref_date=%s.", table_name, ref_date)
        return 0

    view_name = f"_stg_scd2_{table_name}"
    staged_updates.createOrReplaceTempView(view_name)

    target_cols = [
        surrogate_key_col,
        *business_cols,
        "effective_from",
        "effective_to",
        "is_current",
        "_attr_hash",
        "_silver_updated_at",
    ]
    cols_csv = ", ".join(target_cols)
    vals_csv = ", ".join(f"s.{c}" for c in target_cols)
    target_ref = sql_table_ref("silver", table_name, settings)

    spark.sql(
        f"""
        MERGE INTO {target_ref} AS t
        USING {view_name} AS s
        ON t.{natural_key} = s._merge_key AND t.is_current = true
        WHEN MATCHED THEN UPDATE SET
            t.effective_to = date_sub(s.effective_from, 1),
            t.is_current = false,
            t._silver_updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT ({cols_csv}) VALUES ({vals_csv})
        """
    )
    logger.info(
        "SCD2 %s merged for ref_date=%s (staged actions=%d).", table_name, ref_date, staged_count
    )
    return staged_count


# =============================================================================
# Bronze slice reader helper
# =============================================================================
def _read_bronze_slice(
    spark: SparkSession, table_name: str, ref_date: str, settings: Settings
) -> DataFrame:
    return read_delta(spark, "bronze", table_name, settings).filter(
        F.col("_ref_date") == F.to_date(F.lit(ref_date))
    )


# =============================================================================
# Main Silver orchestrator
# =============================================================================
def transform_silver_batch(
    spark: SparkSession,
    ref_date: str,
    *,
    settings: Settings | None = None,
) -> list[DQResult]:
    """Run all Silver transformations for `ref_date`, writing Quarantine + SCD2 + Upserts."""
    cfg = settings or get_settings()
    dq_results: list[DQResult] = []
    threshold = cfg.dq_invalid_rate_threshold

    # ------------------------------------------------------------------
    # 1. Master SCD Type 2: Products & Suppliers
    # ------------------------------------------------------------------
    prod_df = (
        _read_bronze_slice(spark, "bronze_products", ref_date, cfg)
        .withColumn("product_code", F.trim("product_code"))
        .withColumn("product_name", F.trim("product_name"))
        .withColumn("category", F.trim("category"))
        .withColumn("uom", F.upper(F.trim("uom")))
        .withColumn("pro_currency", F.upper(F.trim("pro_currency")))
        .withColumn("base_price", F.col("base_price").cast(DECIMAL_MONEY))
        .withColumn("base_cost", F.col("base_cost").cast(DECIMAL_MONEY))
        .withColumn("holding_cost_rate", F.col("holding_cost_rate").cast(T.DecimalType(6, 4)))
    )
    prod_dedup = deduplicate_by_key(prod_df, ["product_id"], ["updated_at", "_ingested_at"])
    prod_dq = evaluate_dq_rules(
        spark,
        prod_dedup,
        source_table="silver_products",
        key_columns=["product_id"],
        rules=PRODUCT_DQ_RULES,
        ref_date=ref_date,
        invalid_rate_threshold=threshold,
    )
    dq_results.append(prod_dq)
    apply_scd2_merge(
        spark,
        prod_dq.valid_df,
        table_name="dim_products_scd2",
        natural_key="product_id",
        surrogate_key_col="product_sk",
        tracked_columns=PRODUCT_SCD2_TRACKED,
        ref_date=ref_date,
        settings=cfg,
    )

    sup_df = (
        _read_bronze_slice(spark, "bronze_suppliers", ref_date, cfg)
        .withColumn("supplier_name", F.trim("supplier_name"))
        .withColumn("supplier_city", F.lower(F.trim("supplier_city")))
        .withColumn("supplier_country", F.trim("supplier_country"))
    )
    sup_dedup = deduplicate_by_key(sup_df, ["supplier_id"], ["updated_at", "_ingested_at"])
    sup_dq = evaluate_dq_rules(
        spark,
        sup_dedup,
        source_table="silver_suppliers",
        key_columns=["supplier_id"],
        rules=SUPPLIER_DQ_RULES,
        ref_date=ref_date,
        invalid_rate_threshold=threshold,
    )
    dq_results.append(sup_dq)
    apply_scd2_merge(
        spark,
        sup_dq.valid_df,
        table_name="dim_suppliers_scd2",
        natural_key="supplier_id",
        surrogate_key_col="supplier_sk",
        tracked_columns=SUPPLIER_SCD2_TRACKED,
        ref_date=ref_date,
        settings=cfg,
    )

    # ------------------------------------------------------------------
    # 2. Conformed Master / Reference Upserts
    # ------------------------------------------------------------------
    ps_df = deduplicate_by_key(
        _read_bronze_slice(spark, "bronze_product_suppliers", ref_date, cfg),
        ["product_supplier_id"],
        ["updated_at", "_ingested_at"],
    ).select(
        "product_supplier_id",
        "product_id",
        "supplier_id",
        "is_primary",
        "min_order_qty",
        "updated_at",
        F.current_timestamp().alias("_silver_updated_at"),
    )
    merge_delta_upsert(
        spark, ps_df, "silver", "silver_product_suppliers", ["product_supplier_id"], cfg
    )

    routes_df = deduplicate_by_key(
        _read_bronze_slice(spark, "bronze_supply_routes", ref_date, cfg)
        .withColumn("origin_city", F.lower(F.trim("origin_city")))
        .withColumn("destination_city", F.lower(F.trim("destination_city")))
        .withColumn("transport_mode", F.lower(F.trim("transport_mode")))
        .withColumn("shipment_cost", F.col("shipment_cost").cast(DECIMAL_MONEY)),
        ["route_id"],
        ["updated_at", "_ingested_at"],
    ).select(
        "route_id",
        "supplier_id",
        "origin_city",
        "destination_city",
        "transport_mode",
        "lead_time_mean_days",
        "lead_time_std_days",
        "shipment_cost",
        "updated_at",
        F.current_timestamp().alias("_silver_updated_at"),
    )
    merge_delta_upsert(spark, routes_df, "silver", "silver_supply_routes", ["route_id"], cfg)

    # Decision D5: mask customer_name with salted SHA-256
    cust_raw = deduplicate_by_key(
        _read_bronze_slice(spark, "bronze_customers", ref_date, cfg)
        .withColumn("customer_name", F.trim("customer_name"))
        .withColumn("customer_city", F.trim("customer_city"))
        .withColumn("customer_segment", F.trim("customer_segment")),
        ["customer_id"],
        ["updated_at", "_ingested_at"],
    )
    cust_df = mask_pii_column(
        cust_raw, "customer_name", "customer_name_hash", cfg.pii_hash_salt
    ).select(
        "customer_id",
        "customer_name_hash",
        "customer_city",
        "customer_segment",
        "updated_at",
        F.current_timestamp().alias("_silver_updated_at"),
    )
    merge_delta_upsert(spark, cust_df, "silver", "silver_customers", ["customer_id"], cfg)

    chan_df = deduplicate_by_key(
        _read_bronze_slice(spark, "bronze_sales_channels", ref_date, cfg)
        .withColumn("channel_name", F.trim("channel_name"))
        .withColumn("fulfillment_type", F.trim("fulfillment_type"))
        .withColumn("ship_mode", F.trim("ship_mode")),
        ["channel_id"],
        ["updated_at", "_ingested_at"],
    ).select(
        "channel_id",
        "channel_name",
        "fulfillment_type",
        "ship_mode",
        "sla_days",
        "updated_at",
        F.current_timestamp().alias("_silver_updated_at"),
    )
    merge_delta_upsert(spark, chan_df, "silver", "silver_sales_channels", ["channel_id"], cfg)

    cal_df = deduplicate_by_key(
        _read_bronze_slice(spark, "bronze_calendar", ref_date, cfg),
        ["date"],
        ["_ingested_at"],
    ).select("date", "dow", "week_of_year", "month", "is_weekend")
    merge_delta_upsert(spark, cal_df, "silver", "silver_calendar", ["date"], cfg)

    # Decision D3: ABC segment reference
    abc_df = deduplicate_by_key(
        _read_bronze_slice(spark, "bronze_abc_segment", ref_date, cfg).withColumn(
            "abc_class", F.upper(F.trim("abc_class"))
        ),
        ["abc_id"],
        ["_ingested_at"],
    ).select("abc_id", "product_id", "period_start", "period_end", "abc_class")
    merge_delta_upsert(spark, abc_df, "silver", "silver_abc_segment", ["abc_id"], cfg)

    # ------------------------------------------------------------------
    # 3. Transactional / Operational Tables (Dedup -> DQ Gate -> Upsert)
    # ------------------------------------------------------------------
    po_df = (
        _read_bronze_slice(spark, "bronze_purchasing", ref_date, cfg)
        .withColumn("unit_cost", F.col("unit_cost").cast(DECIMAL_MONEY))
        .withColumn("purch_currency", F.upper(F.trim("purch_currency")))
    )
    po_dedup = deduplicate_by_key(
        po_df, ["po_line_id"], ["updated_at", "_ingested_at", "erp_row_id"]
    )
    po_dq = evaluate_dq_rules(
        spark,
        po_dedup,
        source_table="silver_purchasing",
        key_columns=["po_line_id"],
        rules=PURCHASING_DQ_RULES,
        ref_date=ref_date,
        invalid_rate_threshold=threshold,
    )
    dq_results.append(po_dq)
    po_valid = po_dq.valid_df.select(
        "po_line_id",
        "product_id",
        "supplier_id",
        "route_id",
        "order_date",
        "receipt_date",
        "qty_ordered",
        "qty_received",
        "unit_cost",
        "purch_currency",
        "created_at",
        "updated_at",
        F.current_timestamp().alias("_silver_updated_at"),
    )
    merge_delta_upsert(spark, po_valid, "silver", "silver_purchasing", ["po_line_id"], cfg)

    sales_df = (
        _read_bronze_slice(spark, "bronze_sales", ref_date, cfg)
        .withColumn("unit_price", F.col("unit_price").cast(DECIMAL_MONEY))
        .withColumn("discount_rate", F.col("discount_rate").cast(T.DecimalType(12, 10)))
        .withColumn("sale_currency", F.upper(F.trim("sale_currency")))
    )
    sales_dedup = deduplicate_by_key(sales_df, ["sales_id"], ["updated_at", "_ingested_at"])
    sales_dq = evaluate_dq_rules(
        spark,
        sales_dedup,
        source_table="silver_sales",
        key_columns=["sales_id"],
        rules=SALES_DQ_RULES,
        ref_date=ref_date,
        invalid_rate_threshold=threshold,
    )
    dq_results.append(sales_dq)
    sales_valid = sales_dq.valid_df.select(
        "sales_id",
        "product_id",
        "customer_id",
        "channel_id",
        "order_date",
        "qty",
        "unit_price",
        "discount_rate",
        "sale_currency",
        "created_at",
        "updated_at",
        F.current_timestamp().alias("_silver_updated_at"),
    )
    merge_delta_upsert(spark, sales_valid, "silver", "silver_sales", ["sales_id"], cfg)

    stock_dedup = deduplicate_by_key(
        _read_bronze_slice(spark, "bronze_daily_stock", ref_date, cfg),
        ["product_id", "date"],
        ["_ingested_at"],
    )
    stock_dq = evaluate_dq_rules(
        spark,
        stock_dedup,
        source_table="silver_daily_stock",
        key_columns=["product_id", "date"],
        rules=DAILY_STOCK_DQ_RULES,
        ref_date=ref_date,
        invalid_rate_threshold=threshold,
    )
    dq_results.append(stock_dq)
    stock_valid = stock_dq.valid_df.select(
        "product_id",
        "date",
        "on_hand_qty",
        "in_transit_qty",
        "reserved_qty",
        F.current_timestamp().alias("_silver_updated_at"),
    )
    merge_delta_upsert(
        spark, stock_valid, "silver", "silver_daily_stock", ["product_id", "date"], cfg
    )

    weather_dedup = deduplicate_by_key(
        _read_bronze_slice(spark, "bronze_weather", ref_date, cfg)
        .withColumn("city", F.lower(F.trim("city")))
        .withColumn("temp_c", F.col("temp_c").cast(T.DecimalType(8, 2)))
        .withColumn("precip_mm", F.col("precip_mm").cast(T.DecimalType(8, 2))),
        ["city", "date"],
        ["_ingested_at"],
    )
    weather_dq = evaluate_dq_rules(
        spark,
        weather_dedup,
        source_table="silver_weather",
        key_columns=["city", "date"],
        rules=WEATHER_DQ_RULES,
        ref_date=ref_date,
        invalid_rate_threshold=threshold,
    )
    dq_results.append(weather_dq)
    weather_valid = weather_dq.valid_df.select(
        "date",
        "city",
        "temp_c",
        "precip_mm",
        "is_extreme",
        F.current_timestamp().alias("_silver_updated_at"),
    )
    merge_delta_upsert(spark, weather_valid, "silver", "silver_weather", ["city", "date"], cfg)

    events_dedup = deduplicate_by_key(
        _read_bronze_slice(spark, "bronze_special_events", ref_date, cfg)
        .withColumn("city", F.lower(F.trim("city")))
        .withColumn("event_name", F.trim("event_name"))
        .withColumn("event_type", F.upper(F.trim("event_type")))
        .withColumn("impact_level", F.col("impact_level").cast(T.DecimalType(6, 4))),
        ["event_id"],
        ["_ingested_at"],
    )
    events_dq = evaluate_dq_rules(
        spark,
        events_dedup,
        source_table="silver_special_events",
        key_columns=["event_id"],
        rules=SPECIAL_EVENTS_DQ_RULES,
        ref_date=ref_date,
        invalid_rate_threshold=threshold,
    )
    dq_results.append(events_dq)
    events_valid = events_dq.valid_df.select(
        "event_id",
        "date",
        "event_name",
        "event_type",
        "city",
        "impact_level",
        F.current_timestamp().alias("_silver_updated_at"),
    )
    merge_delta_upsert(spark, events_valid, "silver", "silver_special_events", ["event_id"], cfg)

    # ------------------------------------------------------------------
    # 4. Persist Quarantine & DQ Audit Metrics (idempotent replaceWhere)
    # ------------------------------------------------------------------
    replace_where = f"_ref_date = '{ref_date}'"
    # Use bound method dispatch (`a.unionByName(b)`) rather than `DataFrame.unionByName`
    # so Spark Connect DataFrames on Databricks Serverless do not hit classic JVM `_jdf`.
    quarantine_union = (
        reduce(lambda a, b: a.unionByName(b), [r.quarantine_df for r in dq_results])
        if dq_results
        else spark.createDataFrame([], schema=QUARANTINE_SCHEMA)
    )
    metrics_union = (
        reduce(lambda a, b: a.unionByName(b), [r.metrics_df for r in dq_results])
        if dq_results
        else spark.createDataFrame([], schema=DQ_METRICS_SCHEMA)
    )

    write_delta_replace_where(
        spark,
        quarantine_union,
        "silver",
        "silver_quarantine",
        replace_where,
        cfg,
        partition_by=["_ref_date"],
    )
    write_delta_replace_where(
        spark,
        metrics_union,
        "silver",
        "silver_dq_metrics",
        replace_where,
        cfg,
        partition_by=["_ref_date"],
    )

    # Hard fail AFTER saving quarantine & metrics so audit evidence is preserved
    for res in dq_results:
        res.raise_if_breached()

    return dq_results


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Transform Bronze Delta tables into Silver.")
    parser.add_argument(
        "--ref-date",
        required=True,
        type=date.fromisoformat,
        help="Operational date to transform (YYYY-MM-DD)",
    )
    args = parser.parse_args(argv)

    settings = get_settings()
    spark = get_spark_session("silver-transform", settings=settings)
    try:
        transform_silver_batch(spark, args.ref_date.isoformat(), settings=settings)
    finally:
        if settings.execution_mode == "local":
            spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
