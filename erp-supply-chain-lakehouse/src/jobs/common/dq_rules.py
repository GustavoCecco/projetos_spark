"""Declarative PySpark Data Quality Engine & Quarantine Pattern.

Evaluates SQL-expressed rules using pure Spark DataFrame expressions (no Python
UDFs, no RDDs — 100% Databricks Serverless / Spark Connect compatible).

Each evaluation splits an input DataFrame into:
  - `valid_df`      : records passing all `quarantine`-severity rules
  - `quarantine_df` : failing records routed to `silver_quarantine` with
                      `failed_rules` and `raw_payload_json`
  - `metrics_df`    : single-row audit summary for `silver_dq_metrics` and
                      `mart_data_quality_observability`
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Literal

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

logger = logging.getLogger("jobs.common.dq_rules")

QUARANTINE_SCHEMA = T.StructType(
    [
        T.StructField("source_table", T.StringType(), nullable=False),
        T.StructField("record_key", T.StringType(), nullable=True),
        T.StructField("failed_rules", T.ArrayType(T.StringType()), nullable=False),
        T.StructField("raw_payload_json", T.StringType(), nullable=False),
        T.StructField("_ref_date", T.DateType(), nullable=False),
        T.StructField("_quarantined_at", T.TimestampType(), nullable=False),
    ]
)

DQ_METRICS_SCHEMA = T.StructType(
    [
        T.StructField("source_table", T.StringType(), nullable=False),
        T.StructField("_ref_date", T.DateType(), nullable=False),
        T.StructField("total_rows", T.LongType(), nullable=False),
        T.StructField("valid_rows", T.LongType(), nullable=False),
        T.StructField("quarantined_rows", T.LongType(), nullable=False),
        T.StructField("warning_rows", T.LongType(), nullable=False),
        T.StructField("invalid_rate", T.DoubleType(), nullable=False),
        T.StructField("threshold_breached", T.BooleanType(), nullable=False),
        T.StructField("_audited_at", T.TimestampType(), nullable=False),
    ]
)


class DataQualityThresholdExceeded(RuntimeError):  # noqa: N818 - exact name specified in SPEC.MD
    """Raised when the quarantined row ratio exceeds the configured hard limit."""

    def __init__(self, source_table: str, invalid_rate: float, threshold: float, ref_date: str):
        self.source_table = source_table
        self.invalid_rate = invalid_rate
        self.threshold = threshold
        self.ref_date = ref_date
        super().__init__(
            f"Data quality threshold breached on {source_table} (ref_date={ref_date}): "
            f"invalid_rate={invalid_rate:.2%} > threshold={threshold:.2%}"
        )


@dataclass(frozen=True)
class DQRule:
    """Single declarative data quality expectation.

    `condition_sql` must evaluate to TRUE for valid rows (NULL is treated as
    failing unless explicitly allowed inside the expression).
    """

    name: str
    condition_sql: str
    severity: Literal["quarantine", "warning"] = "quarantine"


@dataclass
class DQResult:
    """Output bundle returned by `evaluate_dq_rules`."""

    source_table: str
    ref_date: str
    total_rows: int
    valid_rows: int
    quarantined_rows: int
    warning_rows: int
    invalid_rate: float
    threshold: float
    threshold_breached: bool
    valid_df: DataFrame
    quarantine_df: DataFrame
    metrics_df: DataFrame

    def raise_if_breached(self) -> None:
        if self.threshold_breached:
            raise DataQualityThresholdExceeded(
                self.source_table, self.invalid_rate, self.threshold, self.ref_date
            )


def evaluate_dq_rules(
    spark: SparkSession,
    df: DataFrame,
    *,
    source_table: str,
    key_columns: list[str],
    rules: list[DQRule],
    ref_date: str,
    invalid_rate_threshold: float = 0.10,
    raise_on_breach: bool = False,
) -> DQResult:
    """Evaluate declarative DQ rules and split `df` into valid + quarantine DataFrames."""
    original_cols = df.columns
    quarantine_rules = [r for r in rules if r.severity == "quarantine"]
    warning_rules = [r for r in rules if r.severity == "warning"]

    if quarantine_rules:
        q_exprs = [
            F.when(~F.coalesce(F.expr(r.condition_sql), F.lit(False)), F.lit(r.name))
            for r in quarantine_rules
        ]
        failed_rules_col = F.array_compact(F.array(*q_exprs))
    else:
        failed_rules_col = F.array().cast(T.ArrayType(T.StringType()))

    if warning_rules:
        w_exprs = [
            F.when(~F.coalesce(F.expr(r.condition_sql), F.lit(False)), F.lit(r.name))
            for r in warning_rules
        ]
        warning_rules_col = F.array_compact(F.array(*w_exprs))
    else:
        warning_rules_col = F.array().cast(T.ArrayType(T.StringType()))

    annotated = df.withColumn("_dq_failed_rules", failed_rules_col).withColumn(
        "_dq_warning_rules", warning_rules_col
    )

    counts_row = annotated.agg(
        F.count(F.lit(1)).alias("total_rows"),
        F.sum(F.when(F.size("_dq_failed_rules") == 0, 1).otherwise(0)).alias("valid_rows"),
        F.sum(F.when(F.size("_dq_failed_rules") > 0, 1).otherwise(0)).alias("quarantined_rows"),
        F.sum(F.when(F.size("_dq_warning_rules") > 0, 1).otherwise(0)).alias("warning_rows"),
    ).collect()[0]

    total_rows = int(counts_row["total_rows"] or 0)
    valid_rows = int(counts_row["valid_rows"] or 0)
    quarantined_rows = int(counts_row["quarantined_rows"] or 0)
    warning_rows = int(counts_row["warning_rows"] or 0)
    invalid_rate = (quarantined_rows / total_rows) if total_rows > 0 else 0.0
    threshold_breached = total_rows > 0 and invalid_rate > invalid_rate_threshold

    valid_df = annotated.filter(F.size("_dq_failed_rules") == 0).select(*original_cols)

    record_key_col = F.concat_ws(
        "|", *[F.coalesce(F.col(k).cast("string"), F.lit("NULL")) for k in key_columns]
    )
    quarantine_df = annotated.filter(F.size("_dq_failed_rules") > 0).select(
        F.lit(source_table).alias("source_table"),
        record_key_col.alias("record_key"),
        F.col("_dq_failed_rules").alias("failed_rules"),
        F.to_json(F.struct(*[F.col(c) for c in original_cols])).alias("raw_payload_json"),
        F.to_date(F.lit(ref_date)).alias("_ref_date"),
        F.current_timestamp().alias("_quarantined_at"),
    )

    metrics_df = spark.createDataFrame(
        [
            (
                source_table,
                ref_date,
                total_rows,
                valid_rows,
                quarantined_rows,
                warning_rows,
                float(invalid_rate),
                bool(threshold_breached),
            )
        ],
        schema=T.StructType(
            [
                T.StructField("source_table", T.StringType(), False),
                T.StructField("_ref_date_str", T.StringType(), False),
                T.StructField("total_rows", T.LongType(), False),
                T.StructField("valid_rows", T.LongType(), False),
                T.StructField("quarantined_rows", T.LongType(), False),
                T.StructField("warning_rows", T.LongType(), False),
                T.StructField("invalid_rate", T.DoubleType(), False),
                T.StructField("threshold_breached", T.BooleanType(), False),
            ]
        ),
    ).select(
        "source_table",
        F.to_date("_ref_date_str").alias("_ref_date"),
        "total_rows",
        "valid_rows",
        "quarantined_rows",
        "warning_rows",
        "invalid_rate",
        "threshold_breached",
        F.current_timestamp().alias("_audited_at"),
    )

    log_fn = logger.warning if quarantined_rows > 0 or warning_rows > 0 else logger.info
    log_fn(
        "DQ %-22s | ref_date=%s | total=%5d | valid=%5d | quarantined=%4d (%.2f%%) | warnings=%4d",
        source_table,
        ref_date,
        total_rows,
        valid_rows,
        quarantined_rows,
        invalid_rate * 100,
        warning_rows,
    )

    result = DQResult(
        source_table=source_table,
        ref_date=ref_date,
        total_rows=total_rows,
        valid_rows=valid_rows,
        quarantined_rows=quarantined_rows,
        warning_rows=warning_rows,
        invalid_rate=invalid_rate,
        threshold=invalid_rate_threshold,
        threshold_breached=threshold_breached,
        valid_df=valid_df,
        quarantine_df=quarantine_df,
        metrics_df=metrics_df,
    )
    if raise_on_breach:
        result.raise_if_breached()
    return result
