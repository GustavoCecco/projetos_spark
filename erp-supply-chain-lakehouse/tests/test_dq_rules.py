"""Unit tests for the declarative Data Quality Engine and weather CSV cleaner."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pytest
from chispa.dataframe_comparer import assert_df_equality
from pyspark.sql import SparkSession
from pyspark.sql import types as T

from src.jobs.common.dq_rules import (
    DataQualityThresholdExceeded,
    DQRule,
    evaluate_dq_rules,
)
from src.replay.load_daily_erp import read_clean_weather_csv


def test_dq_splits_valid_and_quarantined_rows(spark: SparkSession) -> None:
    schema = T.StructType(
        [
            T.StructField("po_line_id", T.IntegerType(), True),
            T.StructField("supplier_id", T.IntegerType(), True),
            T.StructField("qty_ordered", T.IntegerType(), True),
            T.StructField("qty_received", T.IntegerType(), True),
            T.StructField("order_date", T.DateType(), True),
            T.StructField("receipt_date", T.DateType(), True),
        ]
    )
    rows = [
        (1, 10, 100, 100, date(2025, 1, 1), date(2025, 1, 5)),  # valid
        (2, 11, 50, None, date(2025, 1, 2), None),  # valid open PO
        (3, None, 100, -5, date(2025, 1, 3), date(2025, 1, 1)),  # fails 3 rules
    ]
    df = spark.createDataFrame(rows, schema=schema)
    rules = [
        DQRule("supplier_id_not_null", "supplier_id IS NOT NULL"),
        DQRule("qty_ordered_positive", "qty_ordered > 0"),
        DQRule("qty_received_non_negative", "qty_received IS NULL OR qty_received >= 0"),
        DQRule("receipt_after_order", "receipt_date IS NULL OR receipt_date >= order_date"),
    ]

    result = evaluate_dq_rules(
        spark,
        df,
        source_table="silver_purchasing",
        key_columns=["po_line_id"],
        rules=rules,
        ref_date="2025-01-04",
        invalid_rate_threshold=0.50,
    )

    assert result.total_rows == 3
    assert result.valid_rows == 2
    assert result.quarantined_rows == 1
    assert result.threshold_breached is False

    expected_valid = spark.createDataFrame(rows[:2], schema=schema)
    assert_df_equality(result.valid_df, expected_valid, ignore_row_order=True)

    q_rows = result.quarantine_df.collect()
    assert len(q_rows) == 1
    assert q_rows[0]["source_table"] == "silver_purchasing"
    assert q_rows[0]["record_key"] == "3"
    assert set(q_rows[0]["failed_rules"]) == {
        "supplier_id_not_null",
        "qty_received_non_negative",
        "receipt_after_order",
    }
    payload = json.loads(q_rows[0]["raw_payload_json"])
    assert payload["po_line_id"] == 3
    assert payload["qty_received"] == -5


def test_dq_warning_rule_does_not_quarantine(spark: SparkSession) -> None:
    """Decision D6: precip_mm > 500 is logged as a warning, not quarantined."""
    df = spark.createDataFrame(
        [
            ("tokyo", date(2025, 1, 3), 12.5),
            ("ningbo", date(2025, 1, 3), 1160.8),  # extreme outlier -> warning only
        ],
        schema=["city", "date", "precip_mm"],
    )
    rules = [
        DQRule("precip_non_negative", "precip_mm >= 0", severity="quarantine"),
        DQRule("precip_outlier_warning", "precip_mm <= 500", severity="warning"),
    ]

    result = evaluate_dq_rules(
        spark,
        df,
        source_table="silver_weather",
        key_columns=["city", "date"],
        rules=rules,
        ref_date="2025-01-03",
    )

    assert result.total_rows == 2
    assert result.valid_rows == 2
    assert result.quarantined_rows == 0
    assert result.warning_rows == 1
    assert result.invalid_rate == 0.0


def test_dq_raises_when_invalid_rate_exceeds_threshold(spark: SparkSession) -> None:
    df = spark.createDataFrame(
        [(1, 10), (2, -5), (3, -1)],
        schema=["product_id", "on_hand_qty"],
    )
    rules = [DQRule("on_hand_non_negative", "on_hand_qty >= 0")]

    with pytest.raises(DataQualityThresholdExceeded) as exc_info:
        evaluate_dq_rules(
            spark,
            df,
            source_table="silver_daily_stock",
            key_columns=["product_id"],
            rules=rules,
            ref_date="2025-01-04",
            invalid_rate_threshold=0.10,
            raise_on_breach=True,
        )

    assert exc_info.value.source_table == "silver_daily_stock"
    assert exc_info.value.invalid_rate == pytest.approx(2 / 3)


def test_dq_handles_empty_dataframe(spark: SparkSession) -> None:
    schema = T.StructType(
        [
            T.StructField("event_id", T.IntegerType(), True),
            T.StructField("impact_level", T.DoubleType(), True),
        ]
    )
    empty_df = spark.createDataFrame([], schema=schema)
    rules = [DQRule("impact_non_negative", "impact_level >= 0")]

    result = evaluate_dq_rules(
        spark,
        empty_df,
        source_table="silver_special_events",
        key_columns=["event_id"],
        rules=rules,
        ref_date="2025-01-03",
        raise_on_breach=True,
    )

    assert result.total_rows == 0
    assert result.quarantined_rows == 0
    assert result.invalid_rate == 0.0
    assert result.quarantine_df.count() == 0
    assert result.metrics_df.count() == 1


def test_read_clean_weather_csv_discards_embedded_foreign_header(tmp_path: Path) -> None:
    """Decision D2: dynamically detect and discard embedded ABC_SEGMENT tail."""
    corrupted = tmp_path / "WEATHER_CLEAN.csv"
    corrupted.write_text(
        "\n".join(
            [
                "date,city,temp_c,precip_mm,is_extreme",
                "2025-01-01,istanbul,8.4,0.0,0",
                "2025-01-02,tokyo,5.1,12.3,1",
                "abc_id,product_id,period_start,period_end,abc_class",
                "1,1,2025-01-01,2025-01-31,A",
                "2,2,2025-01-01,2025-01-31,B",
            ]
        ),
        encoding="utf-8",
    )

    header, clean_rows, discarded = read_clean_weather_csv(corrupted)

    assert header == ["date", "city", "temp_c", "precip_mm", "is_extreme"]
    assert len(clean_rows) == 2
    assert discarded == 2
    assert {r["city"] for r in clean_rows} == {"istanbul", "tokyo"}
