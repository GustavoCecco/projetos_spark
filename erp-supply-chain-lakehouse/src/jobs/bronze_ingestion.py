"""Bronze Layer Ingestion Job (Landing Parquet -> Bronze Delta Lake).

Reads all 13 daily Landing Parquet partitions for `--ref-date YYYY-MM-DD`,
attaches audit metadata (`_ingested_at`, `_ref_date`, `_source_system`,
`_batch_id`), and writes idempotently to Bronze Delta tables partitioned by
`_ref_date` via `replaceWhere`.

Dual-mode: works identically on local Delta Lake and Databricks Unity Catalog.

Usage:
    python -m src.jobs.bronze_ingestion --ref-date 2025-01-03
"""

from __future__ import annotations

import argparse
import logging
from dataclasses import dataclass
from datetime import date
from uuid import uuid4

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.config.settings import Settings, get_settings
from src.jobs.common.io_utils import read_landing_parquet, write_delta_replace_where
from src.jobs.common.spark_session import get_spark_session

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
)
logger = logging.getLogger("jobs.bronze_ingestion")


@dataclass(frozen=True)
class BronzeEntitySpec:
    landing_source: str
    landing_entity: str
    bronze_table: str
    source_system: str


BRONZE_ENTITIES: tuple[BronzeEntitySpec, ...] = (
    # ERP transactional DB extracts
    BronzeEntitySpec("erp", "products", "bronze_products", "erp_postgres"),
    BronzeEntitySpec("erp", "suppliers", "bronze_suppliers", "erp_postgres"),
    BronzeEntitySpec("erp", "product_suppliers", "bronze_product_suppliers", "erp_postgres"),
    BronzeEntitySpec("erp", "supply_routes", "bronze_supply_routes", "erp_postgres"),
    BronzeEntitySpec("erp", "customers", "bronze_customers", "erp_postgres"),
    BronzeEntitySpec("erp", "sales_channels", "bronze_sales_channels", "erp_postgres"),
    BronzeEntitySpec("erp", "purchasing", "bronze_purchasing", "erp_postgres"),
    BronzeEntitySpec("erp", "sales", "bronze_sales", "erp_postgres"),
    # WMS & external event drops
    BronzeEntitySpec("wms", "daily_stock", "bronze_daily_stock", "wms_files"),
    BronzeEntitySpec("wms", "weather_clean", "bronze_weather", "wms_files"),
    BronzeEntitySpec("wms", "special_events", "bronze_special_events", "wms_files"),
    # Reference tables (calendar + Decision D3 ABC segments)
    BronzeEntitySpec("reference", "calendar", "bronze_calendar", "reference_files"),
    BronzeEntitySpec("reference", "abc_segment", "bronze_abc_segment", "reference_files"),
)


def ingest_bronze_batch(
    spark: SparkSession,
    ref_date: str,
    *,
    batch_id: str | None = None,
    settings: Settings | None = None,
) -> dict[str, int]:
    """Ingest all 13 Landing Parquet slices for `ref_date` into Bronze Delta tables."""
    cfg = settings or get_settings()
    run_batch_id = batch_id or f"bronze_{ref_date}_{uuid4().hex[:8]}"
    replace_where = f"_ref_date = '{ref_date}'"
    counts: dict[str, int] = {}

    for spec in BRONZE_ENTITIES:
        raw_df = read_landing_parquet(
            spark, spec.landing_source, spec.landing_entity, ref_date, cfg
        )
        enriched_df = (
            raw_df.withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_ref_date", F.to_date(F.lit(ref_date)))
            .withColumn("_source_system", F.lit(spec.source_system))
            .withColumn("_batch_id", F.lit(run_batch_id))
        )
        row_count = enriched_df.count()
        write_delta_replace_where(
            spark,
            enriched_df,
            "bronze",
            spec.bronze_table,
            replace_where,
            cfg,
            partition_by=["_ref_date"],
        )
        counts[spec.bronze_table] = row_count
        logger.info(
            "Bronze %-26s | ref_date=%s | rows=%5d | batch_id=%s",
            spec.bronze_table,
            ref_date,
            row_count,
            run_batch_id,
        )

    return counts


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Ingest Landing Parquet into Bronze Delta Lake.")
    parser.add_argument(
        "--ref-date",
        required=True,
        type=date.fromisoformat,
        help="Operational date to ingest (YYYY-MM-DD)",
    )
    parser.add_argument(
        "--batch-id",
        default=None,
        help="Optional explicit batch identifier (defaults to auto-generated ID)",
    )
    args = parser.parse_args(argv)

    settings = get_settings()
    spark = get_spark_session("bronze-ingestion", settings=settings)
    try:
        ingest_bronze_batch(
            spark,
            args.ref_date.isoformat(),
            batch_id=args.batch_id,
            settings=settings,
        )
    finally:
        if settings.execution_mode == "local":
            spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
