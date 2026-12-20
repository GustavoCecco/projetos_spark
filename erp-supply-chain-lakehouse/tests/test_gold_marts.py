"""Unit tests for Gold Star Schema facts (point-in-time SCD2/ABC) and Business Marts."""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal

from chispa.dataframe_comparer import assert_df_equality
from pyspark.sql import SparkSession
from pyspark.sql import types as T

from src.jobs.gold_modeling import (
    build_dim_date,
    build_fct_inventory_daily_snapshot,
    build_fct_purchasing,
    build_fct_sales,
    build_mart_data_quality_observability,
    build_mart_inventory_risk_health,
    build_mart_supplier_otif_performance,
)


def _sample_dim_product(spark: SparkSession):
    schema = T.StructType(
        [
            T.StructField("product_sk", T.StringType(), False),
            T.StructField("product_id", T.IntegerType(), False),
            T.StructField("category", T.StringType(), False),
            T.StructField("base_price", T.DecimalType(18, 2), False),
            T.StructField("base_cost", T.DecimalType(18, 2), False),
            T.StructField("holding_cost_rate", T.DecimalType(6, 4), False),
            T.StructField("effective_from", T.DateType(), False),
            T.StructField("effective_to", T.DateType(), False),
            T.StructField("is_current", T.BooleanType(), False),
        ]
    )
    return spark.createDataFrame(
        [
            (
                "sk_p1_v1",
                1,
                "CAT_01",
                Decimal("100.00"),
                Decimal("60.00"),
                Decimal("0.3650"),
                date(2024, 12, 17),
                date(2025, 1, 3),
                False,
            ),
            (
                "sk_p1_v2",
                1,
                "CAT_01",
                Decimal("120.00"),
                Decimal("70.00"),
                Decimal("0.3650"),
                date(2025, 1, 4),
                date(9999, 12, 31),
                True,
            ),
        ],
        schema=schema,
    )


def test_fct_purchasing_point_in_time_scd2_and_surcharge_d1(spark: SparkSession) -> None:
    """Verifies point-in-time SCD2 base_cost, Decision D1 surcharge/discount, and OTIF."""
    dim_product = _sample_dim_product(spark)
    dim_supplier = spark.createDataFrame(
        [
            (
                "sk_s1",
                10,
                "Supplier Alpha",
                "China",
                date(2024, 12, 17),
                date(9999, 12, 31),
                True,
            )
        ],
        schema=[
            "supplier_sk",
            "supplier_id",
            "supplier_name",
            "supplier_country",
            "effective_from",
            "effective_to",
            "is_current",
        ],
    )
    dim_route = spark.createDataFrame(
        [(100, 10, "ningbo", "istanbul", "air", 3, 1, Decimal("500.00"))],
        schema=T.StructType(
            [
                T.StructField("route_id", T.IntegerType(), False),
                T.StructField("supplier_id", T.IntegerType(), False),
                T.StructField("origin_city", T.StringType(), False),
                T.StructField("destination_city", T.StringType(), False),
                T.StructField("transport_mode", T.StringType(), False),
                T.StructField("lead_time_mean_days", T.IntegerType(), False),
                T.StructField("lead_time_std_days", T.IntegerType(), False),
                T.StructField("shipment_cost", T.DecimalType(18, 2), False),
            ]
        ),
    )
    purchasing = spark.createDataFrame(
        [
            # PO 1 on 2025-01-02 -> hits v1 base_cost=60.00; unit_cost=75.00 -> surcharge=15.00;
            # actual_lt=3 <= sla(4), full qty -> OTIF = True
            (1, 1, 10, 100, date(2025, 1, 2), date(2025, 1, 5), 100, 100, Decimal("75.00"), "USD"),
            # PO 2 on 2025-01-05 -> hits v2 base_cost=70.00; unit_cost=65.00 -> surcharge=0, discount=5;
            # actual_lt=6 > sla(4), partial 80/100 -> OTIF = False
            (2, 1, 10, 100, date(2025, 1, 5), date(2025, 1, 11), 100, 80, Decimal("65.00"), "USD"),
        ],
        schema=T.StructType(
            [
                T.StructField("po_line_id", T.IntegerType(), False),
                T.StructField("product_id", T.IntegerType(), False),
                T.StructField("supplier_id", T.IntegerType(), False),
                T.StructField("route_id", T.IntegerType(), False),
                T.StructField("order_date", T.DateType(), False),
                T.StructField("receipt_date", T.DateType(), True),
                T.StructField("qty_ordered", T.IntegerType(), False),
                T.StructField("qty_received", T.IntegerType(), True),
                T.StructField("unit_cost", T.DecimalType(18, 2), False),
                T.StructField("purch_currency", T.StringType(), False),
            ]
        ),
    )
    weather = spark.createDataFrame(
        [("ningbo", date(2025, 1, 2), True)],
        schema=["city", "date", "is_extreme"],
    )
    events = spark.createDataFrame(
        [],
        schema=T.StructType(
            [
                T.StructField("city", T.StringType(), False),
                T.StructField("date", T.DateType(), False),
                T.StructField("impact_level", T.DecimalType(6, 4), False),
            ]
        ),
    )
    calendar = spark.createDataFrame(
        [
            (date(2025, 1, 2), 3, 1, 1, False),
            (date(2025, 1, 5), 6, 1, 1, True),
        ],
        schema=["date", "dow", "week_of_year", "month", "is_weekend"],
    )
    dim_date = build_dim_date(calendar)

    fct_po = build_fct_purchasing(purchasing, dim_product, dim_supplier, dim_route, weather, events)
    by_id = {r["po_line_id"]: r for r in fct_po.collect()}

    assert by_id[1]["product_sk"] == "sk_p1_v1"
    assert by_id[1]["base_cost_at_order"] == Decimal("60.00")
    assert by_id[1]["surcharge_per_unit"] == Decimal("15.00")
    assert by_id[1]["discount_per_unit"] == Decimal("0.00")
    assert by_id[1]["total_surcharge_cost"] == Decimal("1500.00")
    assert by_id[1]["is_otif"] is True
    assert by_id[1]["has_extreme_weather"] is True

    assert by_id[2]["product_sk"] == "sk_p1_v2"
    assert by_id[2]["base_cost_at_order"] == Decimal("70.00")
    assert by_id[2]["surcharge_per_unit"] == Decimal("0.00")
    assert by_id[2]["discount_per_unit"] == Decimal("5.00")
    assert by_id[2]["is_partial_delivery"] is True
    assert by_id[2]["is_on_time"] is False
    assert by_id[2]["is_otif"] is False

    mart_otif = build_mart_supplier_otif_performance(fct_po, dim_supplier, dim_route, dim_date)
    otif_row = mart_otif.collect()[0]
    assert otif_row["quarter_label"] == "2025-Q1"
    assert otif_row["total_pos"] == 2
    assert otif_row["otif_pos"] == 1
    assert otif_row["otif_rate_pct"] == Decimal("50.00")
    assert otif_row["partial_delivery_rate_pct"] == Decimal("50.00")
    assert otif_row["total_surcharge_cost"] == Decimal("1500.00")
    assert otif_row["extreme_weather_surcharge_cost"] == Decimal("1500.00")


def test_inventory_and_sales_marts_with_abc_enrichment_d3(spark: SparkSession) -> None:
    """Verifies Decision D3 point-in-time ABC class enrichment and inventory risk mart."""
    dim_product = _sample_dim_product(spark)
    abc_df = spark.createDataFrame(
        [(1, 1, date(2025, 1, 1), date(2025, 1, 31), "A")],
        schema=["abc_id", "product_id", "period_start", "period_end", "abc_class"],
    )
    ps_df = spark.createDataFrame(
        [(1, 1, 10, True, 200)],  # safety_stock = max(200*0.25, 25) = 50
        schema=["product_supplier_id", "product_id", "supplier_id", "is_primary", "min_order_qty"],
    )
    stock_df = spark.createDataFrame(
        [
            (1, date(2025, 1, 3), 100, 0, 10),  # available=90 >= 50, value=100*60=6000
            (1, date(2025, 1, 4), 0, 50, 0),  # stockout! below safety, value=0
        ],
        schema=["product_id", "date", "on_hand_qty", "in_transit_qty", "reserved_qty"],
    )
    sales_df = spark.createDataFrame(
        [
            (1, 1, 5, 1, date(2025, 1, 3), 10, Decimal("100.00"), Decimal("0.1000000000"), "USD"),
        ],
        schema=T.StructType(
            [
                T.StructField("sales_id", T.IntegerType(), False),
                T.StructField("product_id", T.IntegerType(), False),
                T.StructField("customer_id", T.IntegerType(), False),
                T.StructField("channel_id", T.IntegerType(), False),
                T.StructField("order_date", T.DateType(), False),
                T.StructField("qty", T.IntegerType(), False),
                T.StructField("unit_price", T.DecimalType(18, 2), False),
                T.StructField("discount_rate", T.DecimalType(12, 10), False),
                T.StructField("sale_currency", T.StringType(), False),
            ]
        ),
    )

    fct_sales = build_fct_sales(sales_df, dim_product, abc_df)
    sale = fct_sales.collect()[0]
    assert sale["abc_class"] == "A"
    assert sale["net_revenue"] == Decimal("900.00")
    assert sale["cogs"] == Decimal("600.00")
    assert sale["gross_margin"] == Decimal("300.00")

    fct_inv = build_fct_inventory_daily_snapshot(stock_df, dim_product, ps_df, abc_df)
    mart_inv = build_mart_inventory_risk_health(fct_inv, fct_sales)
    row = mart_inv.collect()[0]
    assert row["category"] == "CAT_01"
    assert row["abc_class"] == "A"
    assert row["snapshot_days"] == 2
    assert row["stockout_days"] == 1
    assert row["stockout_rate_pct"] == Decimal("50.00")
    assert row["skus_below_safety_stock"] == 1
    assert row["avg_inventory_value"] == Decimal("3000.00")
    assert row["total_cogs"] == Decimal("600.00")
    assert row["inventory_turnover"] == Decimal("0.2000")


def test_mart_data_quality_observability(spark: SparkSession) -> None:
    metrics_df = spark.createDataFrame(
        [
            (
                "silver_sales",
                date(2025, 1, 4),
                100,
                97,
                3,
                0,
                0.03,
                False,
                datetime(2025, 1, 4, 23, 0),
            )
        ],
        schema=[
            "source_table",
            "_ref_date",
            "total_rows",
            "valid_rows",
            "quarantined_rows",
            "warning_rows",
            "invalid_rate",
            "threshold_breached",
            "_audited_at",
        ],
    )
    quarantine_df = spark.createDataFrame(
        [
            ("silver_sales", "1", ["qty_positive"], "{}", date(2025, 1, 4)),
            (
                "silver_sales",
                "2",
                ["qty_positive", "unit_price_non_negative"],
                "{}",
                date(2025, 1, 4),
            ),
            ("silver_sales", "3", ["unit_price_non_negative"], "{}", date(2025, 1, 4)),
        ],
        schema=["source_table", "record_key", "failed_rules", "raw_payload_json", "_ref_date"],
    )

    mart = build_mart_data_quality_observability(metrics_df, quarantine_df)
    expected = spark.createDataFrame(
        [
            (
                date(2025, 1, 4),
                "silver_sales",
                100,
                97,
                3,
                0,
                Decimal("3.00"),
                False,
                "qty_positive",  # tie (2 vs 2) broken alphabetically -> qty_positive
                2,
                datetime(2025, 1, 4, 23, 0),
            )
        ],
        schema=T.StructType(
            [
                T.StructField("_ref_date", T.DateType(), True),
                T.StructField("source_table", T.StringType(), True),
                T.StructField("total_rows", T.LongType(), True),
                T.StructField("valid_rows", T.LongType(), True),
                T.StructField("quarantined_rows", T.LongType(), True),
                T.StructField("warning_rows", T.LongType(), True),
                T.StructField("invalid_rate_pct", T.DecimalType(10, 2), True),
                T.StructField("threshold_breached", T.BooleanType(), True),
                T.StructField("top_failing_rule", T.StringType(), True),
                T.StructField("top_failing_rule_count", T.LongType(), False),
                T.StructField("_audited_at", T.TimestampType(), True),
            ]
        ),
    )

    assert_df_equality(mart, expected, ignore_nullable=True)
