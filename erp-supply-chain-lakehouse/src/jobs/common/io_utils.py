"""Unified Dual-Mode Delta Lake & Landing Parquet I/O utilities.

Abstracts storage differences between:
  - `local`      : Delta folders under `data/lakehouse/<layer>/<table>`
  - `databricks` : Unity Catalog managed tables `<catalog>.<layer>.<table>`
                   and Unity Catalog Volumes `/Volumes/<catalog>/landing/raw_files/...`

Uses pure Spark DataFrame API and Spark SQL (`MERGE INTO`), guaranteeing 100%
compatibility with Databricks Serverless / Spark Connect.
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Literal

from pyspark.sql import DataFrame, SparkSession

from src.config.settings import Settings, get_settings

logger = logging.getLogger("jobs.common.io_utils")

Layer = Literal["bronze", "silver", "gold"]


# =============================================================================
# Target resolution
# =============================================================================
def local_delta_path(layer: Layer, table_name: str, settings: Settings) -> Path:
    """Return local filesystem path for a Delta table."""
    return settings.lakehouse_dir / layer / table_name


def uc_table_name(layer: Layer, table_name: str, settings: Settings) -> str:
    """Return fully-qualified Unity Catalog table name."""
    return f"{settings.databricks_catalog}.{layer}.{table_name}"


def sql_table_ref(layer: Layer, table_name: str, settings: Settings) -> str:
    """Return a Spark SQL table reference usable in `MERGE INTO` / `SELECT`."""
    if settings.execution_mode == "databricks":
        return uc_table_name(layer, table_name, settings)
    posix_path = local_delta_path(layer, table_name, settings).as_posix()
    return f"delta.`{posix_path}`"


def delta_table_exists(
    spark: SparkSession, layer: Layer, table_name: str, settings: Settings | None = None
) -> bool:
    """Check whether a Delta table already exists in the active execution mode."""
    cfg = settings or get_settings()
    if cfg.execution_mode == "databricks":
        return spark.catalog.tableExists(uc_table_name(layer, table_name, cfg))
    path = local_delta_path(layer, table_name, cfg)
    return (path / "_delta_log").is_dir()


# =============================================================================
# Reads
# =============================================================================
def read_landing_parquet(
    spark: SparkSession,
    source: str,
    entity: str,
    ref_date: str,
    settings: Settings | None = None,
) -> DataFrame:
    """Read a daily Landing Parquet partition (local path or UC Volume)."""
    cfg = settings or get_settings()
    if cfg.execution_mode == "databricks":
        uri = cfg.databricks_volume_path(source, entity, ref_date)
    else:
        uri = str(cfg.local_landing_path(source, entity, ref_date))
    logger.info("Reading landing parquet: %s", uri)
    return spark.read.parquet(uri)


def read_delta(
    spark: SparkSession, layer: Layer, table_name: str, settings: Settings | None = None
) -> DataFrame:
    """Read a Delta table from local lakehouse or Unity Catalog."""
    cfg = settings or get_settings()
    if cfg.execution_mode == "databricks":
        return spark.read.table(uc_table_name(layer, table_name, cfg))
    return spark.read.format("delta").load(str(local_delta_path(layer, table_name, cfg)))


# =============================================================================
# Writes
# =============================================================================
def write_delta_overwrite(
    df: DataFrame,
    layer: Layer,
    table_name: str,
    settings: Settings | None = None,
    *,
    partition_by: list[str] | None = None,
    overwrite_schema: bool = True,
) -> None:
    """Overwrite a full Delta table (used for Gold dimensions, facts, and marts)."""
    cfg = settings or get_settings()
    writer = df.write.format("delta").mode("overwrite")
    if overwrite_schema:
        writer = writer.option("overwriteSchema", "true")
    if partition_by:
        writer = writer.partitionBy(*partition_by)

    if cfg.execution_mode == "databricks":
        target = uc_table_name(layer, table_name, cfg)
        writer.saveAsTable(target)
    else:
        target = str(local_delta_path(layer, table_name, cfg))
        writer.save(target)
    logger.info("Wrote Delta overwrite -> %s.%s (%s)", layer, table_name, target)


def write_delta_replace_where(
    spark: SparkSession,
    df: DataFrame,
    layer: Layer,
    table_name: str,
    replace_where: str,
    settings: Settings | None = None,
    *,
    partition_by: list[str] | None = None,
) -> None:
    """Idempotently replace a partition slice via Delta `replaceWhere`.

    On the very first write (table does not exist yet), creates the table with
    standard `overwrite`; on subsequent runs replaces only rows matching
    `replace_where`.
    """
    cfg = settings or get_settings()
    exists = delta_table_exists(spark, layer, table_name, cfg)

    writer = df.write.format("delta").mode("overwrite")
    if exists:
        writer = writer.option("replaceWhere", replace_where)
    elif partition_by:
        writer = writer.partitionBy(*partition_by)

    if cfg.execution_mode == "databricks":
        target = uc_table_name(layer, table_name, cfg)
        writer.saveAsTable(target)
    else:
        target = str(local_delta_path(layer, table_name, cfg))
        writer.save(target)
    logger.info(
        "Wrote Delta replaceWhere (%s) -> %s.%s (existed=%s)",
        replace_where,
        layer,
        table_name,
        exists,
    )


def merge_delta_upsert(
    spark: SparkSession,
    source_df: DataFrame,
    layer: Layer,
    table_name: str,
    key_columns: list[str],
    settings: Settings | None = None,
    *,
    partition_by: list[str] | None = None,
) -> None:
    """Idempotently upsert `source_df` into a Delta table using Spark SQL `MERGE INTO`.

    Creates the target table on first run; on subsequent runs updates matched
    rows (`UPDATE SET *`) and inserts new rows (`INSERT *`).
    """
    cfg = settings or get_settings()
    if not delta_table_exists(spark, layer, table_name, cfg):
        write_delta_overwrite(
            source_df, layer, table_name, cfg, partition_by=partition_by, overwrite_schema=True
        )
        return

    view_name = f"_stg_upsert_{layer}_{table_name}"
    source_df.createOrReplaceTempView(view_name)

    target_ref = sql_table_ref(layer, table_name, cfg)
    on_clause = " AND ".join(f"t.{col} = s.{col}" for col in key_columns)
    spark.sql(
        f"""
        MERGE INTO {target_ref} AS t
        USING {view_name} AS s
        ON {on_clause}
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    logger.info("Merged upsert -> %s.%s (keys=%s)", layer, table_name, key_columns)
