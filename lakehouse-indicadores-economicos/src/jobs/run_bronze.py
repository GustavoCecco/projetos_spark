"""Entrypoint do Databricks Job Serverless para a camada Bronze."""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from collections.abc import Sequence
from datetime import date
from pathlib import Path
from typing import Any


def _resolve_project_root() -> Path:
    if "__file__" in globals():
        return Path(__file__).resolve().parents[2]
    cwd = Path.cwd().resolve()
    for candidate in (cwd, *cwd.parents):
        if (candidate / "src").is_dir():
            return candidate
    return cwd


PROJECT_ROOT = _resolve_project_root()
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from pyspark.sql import DataFrame, SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from src.transformations.bronze import (  # noqa: E402
    AWESOMEAPI_RAW_SCHEMA,
    BCB_RAW_SCHEMA,
    transform_awesomeapi_bronze,
    transform_bcb_bronze,
)

logger = logging.getLogger(__name__)


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Executa a carga da camada Bronze.")
    parser.add_argument("--catalog", required=True, help="Catalogo Unity Catalog (ex.: workspace).")
    parser.add_argument(
        "--execution_date",
        required=True,
        help="Data logica da execucao no formato YYYY-MM-DD.",
    )
    return parser.parse_args(argv)


def _write_partitioned_delta(
    spark: SparkSession,
    df: DataFrame,
    table_name: str,
    execution_date: str,
) -> int:
    """Grava particao por _execution_date de forma idempotente via Delta replaceWhere."""
    row_count = df.count()
    if not spark.catalog.tableExists(table_name):
        logger.info("Criando tabela Delta Bronze | tabela=%s | linhas=%s", table_name, row_count)
        (
            df.write.format("delta")
            .mode("overwrite")
            .partitionBy("_execution_date")
            .saveAsTable(table_name)
        )
    else:
        logger.info(
            "Sobrescrevendo particao Bronze | tabela=%s | _execution_date=%s | linhas=%s",
            table_name,
            execution_date,
            row_count,
        )
        (
            df.write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", f"_execution_date = '{execution_date}'")
            .saveAsTable(table_name)
        )
    return row_count


def run_bronze(spark: SparkSession, catalog: str, execution_date: str) -> dict[str, Any]:
    """Le os JSONs da Landing no Volume e persiste as tabelas Delta da camada Bronze."""
    started_at = time.monotonic()
    normalized_date = date.fromisoformat(execution_date).isoformat()
    volume_root = f"/Volumes/{catalog}/landing/raw_files"

    bcb_glob = f"{volume_root}/bcb/*/dt={normalized_date}/payload.json"
    awesome_glob = f"{volume_root}/awesomeapi/*/dt={normalized_date}/payload.json"

    logger.info("Lendo payloads BCB | path=%s", bcb_glob)
    bcb_raw = (
        spark.read.option("multiLine", "true")
        .schema(BCB_RAW_SCHEMA)
        .json(bcb_glob)
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )
    bcb_bronze = transform_bcb_bronze(bcb_raw, execution_date=normalized_date)

    logger.info("Lendo payloads AwesomeAPI | path=%s", awesome_glob)
    awesome_raw = (
        spark.read.option("multiLine", "true")
        .schema(AWESOMEAPI_RAW_SCHEMA)
        .json(awesome_glob)
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )
    awesome_bronze = transform_awesomeapi_bronze(awesome_raw, execution_date=normalized_date)

    bcb_table = f"{catalog}.bronze.bcb_sgs_raw"
    awesome_table = f"{catalog}.bronze.awesomeapi_cotacoes_raw"

    bcb_rows = _write_partitioned_delta(spark, bcb_bronze, bcb_table, normalized_date)
    awesome_rows = _write_partitioned_delta(spark, awesome_bronze, awesome_table, normalized_date)

    summary: dict[str, Any] = {
        "layer": "bronze",
        "catalog": catalog,
        "execution_date": normalized_date,
        "duration_seconds": round(time.monotonic() - started_at, 2),
        "rows_read": bcb_rows + awesome_rows,
        "rows_written": bcb_rows + awesome_rows,
        "tables": {
            bcb_table: bcb_rows,
            awesome_table: awesome_rows,
        },
    }
    logger.info("JOB_SUMMARY %s", json.dumps(summary, ensure_ascii=False))
    return summary


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )
    args = _parse_args(argv)
    spark = SparkSession.builder.appName("lakehouse-run-bronze").getOrCreate()
    run_bronze(spark=spark, catalog=args.catalog, execution_date=args.execution_date)
    return 0


if __name__ == "__main__":
    main()
