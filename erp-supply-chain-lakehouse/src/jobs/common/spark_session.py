"""Dual-mode SparkSession factory (Local Delta Lake vs Databricks Serverless).

CRITICAL CONSTRAINT: No RDD APIs (`sparkContext`, `.rdd`, `.map`) are used
anywhere in the codebase so every job runs identically on local PySpark and
Databricks Serverless / Spark Connect.
"""

from __future__ import annotations

import logging

from pyspark.sql import SparkSession

from src.config.settings import Settings, get_settings

logger = logging.getLogger("jobs.common.spark_session")


def get_spark_session(
    app_name: str = "erp-supply-chain-lakehouse",
    *,
    settings: Settings | None = None,
    shuffle_partitions: int = 4,
) -> SparkSession:
    """Create or attach to a SparkSession configured for Delta Lake.

    - In `databricks` mode: attaches to the pre-configured Serverless session.
    - In `local` mode: configures local PySpark with Delta Lake 3.2 extensions.
    """
    cfg = settings or get_settings()

    if cfg.execution_mode == "databricks":
        logger.info("Attaching to Databricks Serverless SparkSession (%s).", app_name)
        spark = SparkSession.builder.appName(app_name).getOrCreate()
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        return spark

    from delta import configure_spark_with_delta_pip

    logger.info("Starting local PySpark + Delta Lake session (%s).", app_name)
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.ui.enabled", "false")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()
