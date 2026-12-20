"""Unit tests for Silver deduplication, PII masking, and SCD Type 2 Delta MERGE."""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal

from chispa.dataframe_comparer import assert_df_equality
from pyspark.sql import SparkSession
from pyspark.sql import types as T

from src.config.settings import Settings
from src.jobs.common.io_utils import read_delta
from src.jobs.silver_transform import (
    PRODUCT_SCD2_TRACKED,
    apply_scd2_merge,
    deduplicate_by_key,
    mask_pii_column,
)

PRODUCT_SCHEMA = T.StructType(
    [
        T.StructField("product_id", T.IntegerType(), False),
        T.StructField("product_code", T.StringType(), False),
        T.StructField("product_name", T.StringType(), False),
        T.StructField("category", T.StringType(), False),
        T.StructField("uom", T.StringType(), False),
        T.StructField("is_active", T.BooleanType(), False),
        T.StructField("pro_currency", T.StringType(), False),
        T.StructField("base_price", T.DecimalType(18, 2), False),
        T.StructField("base_cost", T.DecimalType(18, 2), False),
        T.StructField("holding_cost_rate", T.DecimalType(6, 4), False),
        T.StructField("updated_at", T.TimestampType(), False),
    ]
)


def test_deduplicate_by_key_keeps_latest_record(spark: SparkSession) -> None:
    df = spark.createDataFrame(
        [
            (101, 50, datetime(2025, 1, 3, 10, 0), datetime(2025, 1, 3, 10, 5)),
            (101, 55, datetime(2025, 1, 3, 22, 0), datetime(2025, 1, 3, 22, 5)),  # newest
            (102, 80, datetime(2025, 1, 3, 12, 0), datetime(2025, 1, 3, 12, 5)),
        ],
        schema=["po_line_id", "qty_received", "updated_at", "_ingested_at"],
    )

    deduped = deduplicate_by_key(df, ["po_line_id"], ["updated_at", "_ingested_at"])
    expected = spark.createDataFrame(
        [
            (101, 55, datetime(2025, 1, 3, 22, 0), datetime(2025, 1, 3, 22, 5)),
            (102, 80, datetime(2025, 1, 3, 12, 0), datetime(2025, 1, 3, 12, 5)),
        ],
        schema=["po_line_id", "qty_received", "updated_at", "_ingested_at"],
    )

    assert_df_equality(deduped, expected, ignore_row_order=True)


def test_mask_pii_column_deterministic_salted_sha256(spark: SparkSession) -> None:
    df = spark.createDataFrame(
        [(1, "Customer_Corp_1"), (2, "Customer_Corp_2")],
        schema=["customer_id", "customer_name"],
    )

    masked_a = mask_pii_column(df, "customer_name", "customer_name_hash", salt="salt-1")
    masked_b = mask_pii_column(df, "customer_name", "customer_name_hash", salt="salt-1")
    masked_diff = mask_pii_column(df, "customer_name", "customer_name_hash", salt="salt-2")

    assert "customer_name" not in masked_a.columns
    assert "customer_name_hash" in masked_a.columns
    assert_df_equality(masked_a, masked_b, ignore_row_order=True)

    rows_a = {r["customer_id"]: r["customer_name_hash"] for r in masked_a.collect()}
    rows_diff = {r["customer_id"]: r["customer_name_hash"] for r in masked_diff.collect()}
    assert len(rows_a[1]) == 64  # SHA-256 hex length
    assert rows_a[1] != rows_a[2]
    assert rows_a[1] != rows_diff[1]


def test_scd2_merge_lifecycle_and_idempotency(
    spark: SparkSession, local_settings: Settings
) -> None:
    # Day 1: initial load (2 products seeded at 2024-12-17)
    day1_df = spark.createDataFrame(
        [
            (
                1,
                "PRD-0001",
                "Widget A",
                "CAT_01",
                "EA",
                True,
                "USD",
                Decimal("100.00"),
                Decimal("60.00"),
                Decimal("0.2000"),
                datetime(2024, 12, 17, 0, 0),
            ),
            (
                2,
                "PRD-0002",
                "Widget B",
                "CAT_02",
                "KG",
                True,
                "EUR",
                Decimal("200.00"),
                Decimal("120.00"),
                Decimal("0.1800"),
                datetime(2024, 12, 17, 0, 0),
            ),
        ],
        schema=PRODUCT_SCHEMA,
    )
    apply_scd2_merge(
        spark,
        day1_df,
        table_name="dim_products_scd2",
        natural_key="product_id",
        surrogate_key_col="product_sk",
        tracked_columns=PRODUCT_SCD2_TRACKED,
        ref_date="2025-01-03",
        settings=local_settings,
    )

    dim_d1 = read_delta(spark, "silver", "dim_products_scd2", local_settings)
    assert dim_d1.count() == 2
    assert dim_d1.filter("is_current = true").count() == 2
    assert {r["effective_from"] for r in dim_d1.collect()} == {date(2024, 12, 17)}

    # Day 2 (2025-01-04): product 1 changes price/cost, product 2 unchanged, product 3 is new
    day2_df = spark.createDataFrame(
        [
            (
                1,
                "PRD-0001",
                "Widget A",
                "CAT_01",
                "EA",
                True,
                "USD",
                Decimal("110.00"),
                Decimal("65.00"),
                Decimal("0.2000"),
                datetime(2025, 1, 4, 22, 0),
            ),
            (
                2,
                "PRD-0002",
                "Widget B",
                "CAT_02",
                "KG",
                True,
                "EUR",
                Decimal("200.00"),
                Decimal("120.00"),
                Decimal("0.1800"),
                datetime(2024, 12, 17, 0, 0),
            ),
            (
                3,
                "PRD-0003",
                "Widget C",
                "CAT_03",
                "EA",
                True,
                "TRY",
                Decimal("50.00"),
                Decimal("30.00"),
                Decimal("0.1500"),
                datetime(2025, 1, 4, 10, 0),
            ),
        ],
        schema=PRODUCT_SCHEMA,
    )
    apply_scd2_merge(
        spark,
        day2_df,
        table_name="dim_products_scd2",
        natural_key="product_id",
        surrogate_key_col="product_sk",
        tracked_columns=PRODUCT_SCD2_TRACKED,
        ref_date="2025-01-04",
        settings=local_settings,
    )

    # Re-run Day 2 with identical data -> MUST be idempotent (0 new rows!)
    staged_rerun = apply_scd2_merge(
        spark,
        day2_df,
        table_name="dim_products_scd2",
        natural_key="product_id",
        surrogate_key_col="product_sk",
        tracked_columns=PRODUCT_SCD2_TRACKED,
        ref_date="2025-01-04",
        settings=local_settings,
    )
    assert staged_rerun == 0

    dim_d2 = read_delta(spark, "silver", "dim_products_scd2", local_settings)
    assert dim_d2.count() == 4  # 2 versions of prod 1 + 1 of prod 2 + 1 of prod 3

    prod1_versions = (
        dim_d2.filter("product_id = 1")
        .select("base_price", "base_cost", "effective_from", "effective_to", "is_current")
        .orderBy("effective_from")
        .collect()
    )
    assert len(prod1_versions) == 2
    assert prod1_versions[0].asDict() == {
        "base_price": Decimal("100.00"),
        "base_cost": Decimal("60.00"),
        "effective_from": date(2024, 12, 17),
        "effective_to": date(2025, 1, 3),
        "is_current": False,
    }
    assert prod1_versions[1].asDict() == {
        "base_price": Decimal("110.00"),
        "base_cost": Decimal("65.00"),
        "effective_from": date(2025, 1, 4),
        "effective_to": date(9999, 12, 31),
        "is_current": True,
    }
