"""Daily Data Quality Audit Summary job (invoked by Airflow `tg_dq_audit_summary`).

Reads `gold.mart_data_quality_observability` for `--ref-date YYYY-MM-DD`, logs
per-table processed vs. quarantined counts and top failing rules, and raises
`DataQualityThresholdExceeded` if any table breached the configured threshold.

Usage:
    python -m src.jobs.dq_audit_summary --ref-date 2025-01-04
"""

from __future__ import annotations

import argparse
import logging
from datetime import date

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.config.settings import Settings, get_settings
from src.jobs.common.dq_rules import DataQualityThresholdExceeded
from src.jobs.common.io_utils import read_delta
from src.jobs.common.spark_session import get_spark_session

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
)
logger = logging.getLogger("jobs.dq_audit_summary")


def run_dq_audit(
    spark: SparkSession,
    ref_date: str,
    *,
    settings: Settings | None = None,
) -> dict[str, int]:
    """Log daily DQ metrics from Gold observability mart and fail on threshold breaches."""
    cfg = settings or get_settings()
    mart_df = read_delta(spark, "gold", "mart_data_quality_observability", cfg).filter(
        F.col("_ref_date") == F.to_date(F.lit(ref_date))
    )
    rows = mart_df.orderBy("source_table").collect()
    if not rows:
        logger.warning(
            "No DQ audit rows found in mart_data_quality_observability for %s.", ref_date
        )
        return {"tables_audited": 0, "total_rows": 0, "quarantined_rows": 0}

    total_all = 0
    quarantined_all = 0
    breached: list[tuple[str, float]] = []

    logger.info("=== DQ AUDIT SUMMARY (ref_date=%s) ===", ref_date)
    for r in rows:
        total = int(r["total_rows"])
        valid = int(r["valid_rows"])
        quarantined = int(r["quarantined_rows"])
        warnings = int(r["warning_rows"])
        rate_pct = float(r["invalid_rate_pct"] or 0.0)
        top_rule = r["top_failing_rule"] or "-"
        total_all += total
        quarantined_all += quarantined

        logger.info(
            "  %-22s | total=%5d | valid=%5d | quarantined=%4d (%5.2f%%) | warnings=%3d | top_rule=%s",
            r["source_table"],
            total,
            valid,
            quarantined,
            rate_pct,
            warnings,
            top_rule,
        )
        if r["threshold_breached"]:
            breached.append((r["source_table"], rate_pct / 100.0))

    logger.info(
        "=== TOTALS (ref_date=%s): tables=%d | total_rows=%d | quarantined=%d ===",
        ref_date,
        len(rows),
        total_all,
        quarantined_all,
    )

    if breached:
        table_name, rate = breached[0]
        raise DataQualityThresholdExceeded(
            table_name, rate, cfg.dq_invalid_rate_threshold, ref_date
        )

    return {
        "tables_audited": len(rows),
        "total_rows": total_all,
        "quarantined_rows": quarantined_all,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Audit daily DQ metrics from Gold mart.")
    parser.add_argument(
        "--ref-date",
        required=True,
        type=date.fromisoformat,
        help="Operational date to audit (YYYY-MM-DD)",
    )
    args = parser.parse_args(argv)

    settings = get_settings()
    spark = get_spark_session("dq-audit-summary", settings=settings)
    try:
        run_dq_audit(spark, args.ref_date.isoformat(), settings=settings)
    finally:
        if settings.execution_mode == "local":
            spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
