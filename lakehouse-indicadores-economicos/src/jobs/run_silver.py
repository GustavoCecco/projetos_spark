"""Entrypoint do Databricks Job Serverless para a camada Silver + Quarentena."""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Sequence
from datetime import date
from pathlib import Path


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

from src.transformations.silver import (  # noqa: E402
    merge_into_delta_table,
    transform_awesomeapi_silver,
    transform_bcb_silver,
)

logger = logging.getLogger(__name__)


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Executa a carga da camada Silver.")
    parser.add_argument("--catalog", required=True, help="Catalogo Unity Catalog (ex.: workspace).")
    parser.add_argument(
        "--execution_date",
        required=True,
        help="Data logica da execucao no formato YYYY-MM-DD.",
    )
    return parser.parse_args(argv)


def _write_quarantine(
    spark: SparkSession,
    quarantine_df: DataFrame,
    table_name: str,
    execution_date: str,
) -> int:
    """Persiste registros rejeitados na tabela de quarentena de forma idempotente por data."""
    quarantined_count = quarantine_df.count()
    if not spark.catalog.tableExists(table_name):
        logger.info(
            "Criando tabela de quarentena | tabela=%s | rejeitados=%s",
            table_name,
            quarantined_count,
        )
        (
            quarantine_df.write.format("delta")
            .mode("overwrite")
            .partitionBy("_execution_date")
            .saveAsTable(table_name)
        )
    else:
        logger.info(
            "Atualizando quarentena | tabela=%s | _execution_date=%s | rejeitados=%s",
            table_name,
            execution_date,
            quarantined_count,
        )
        (
            quarantine_df.write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", f"_execution_date = '{execution_date}'")
            .saveAsTable(table_name)
        )
    return quarantined_count


def run_silver(spark: SparkSession, catalog: str, execution_date: str) -> dict[str, int]:
    """Processa a particao do dia da Bronze para a Silver com MERGE INTO e quarentena."""
    normalized_date = date.fromisoformat(execution_date).isoformat()

    bcb_bronze = spark.table(f"{catalog}.bronze.bcb_sgs_raw").filter(
        F.col("_execution_date") == F.lit(normalized_date).cast("date")
    )
    awesome_bronze = spark.table(f"{catalog}.bronze.awesomeapi_cotacoes_raw").filter(
        F.col("_execution_date") == F.lit(normalized_date).cast("date")
    )

    bcb_read = bcb_bronze.count()
    awesome_read = awesome_bronze.count()

    bcb_silver, bcb_quarantine = transform_bcb_silver(bcb_bronze)
    awesome_silver, awesome_quarantine = transform_awesomeapi_silver(awesome_bronze)

    bcb_valid_count = bcb_silver.count()
    awesome_valid_count = awesome_silver.count()

    bcb_target = f"{catalog}.silver.indicadores_bcb"
    awesome_target = f"{catalog}.silver.cotacoes_mercado"
    quarantine_target = f"{catalog}.silver.quarantine_registros"

    merge_into_delta_table(
        spark=spark,
        source_df=bcb_silver,
        target_table=bcb_target,
        key_columns=("codigo_serie", "data_referencia"),
    )
    merge_into_delta_table(
        spark=spark,
        source_df=awesome_silver,
        target_table=awesome_target,
        key_columns=("par_moeda", "data_referencia"),
    )

    all_quarantine = bcb_quarantine.unionByName(awesome_quarantine)
    quarantined_total = _write_quarantine(
        spark=spark,
        quarantine_df=all_quarantine,
        table_name=quarantine_target,
        execution_date=normalized_date,
    )

    summary = {
        "bcb_lidos": bcb_read,
        "bcb_upsert": bcb_valid_count,
        "awesomeapi_lidos": awesome_read,
        "awesomeapi_upsert": awesome_valid_count,
        "quarentena": quarantined_total,
    }
    logger.info(
        "Camada Silver finalizada | catalog=%s | execution_date=%s | resumo=%s",
        catalog,
        normalized_date,
        summary,
    )
    return summary


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )
    args = _parse_args(argv)
    spark = SparkSession.builder.appName("lakehouse-run-silver").getOrCreate()
    run_silver(spark=spark, catalog=args.catalog, execution_date=args.execution_date)
    return 0


if __name__ == "__main__":
    main()
