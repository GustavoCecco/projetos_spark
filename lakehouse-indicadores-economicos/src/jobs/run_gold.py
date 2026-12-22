"""Entrypoint do Databricks Job Serverless para a camada Gold (Star Schema analitico)."""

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

from pyspark.sql import SparkSession  # noqa: E402

from src.transformations.gold import (  # noqa: E402
    build_dim_calendario,
    build_dim_indicadores,
    build_fato_indicadores_diarios,
    build_fato_spread_dolar_diario,
    resolve_calendar_bounds,
)
from src.transformations.silver import merge_into_delta_table  # noqa: E402

logger = logging.getLogger(__name__)


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Executa a carga da camada Gold.")
    parser.add_argument("--catalog", required=True, help="Catalogo Unity Catalog (ex.: workspace).")
    parser.add_argument(
        "--execution_date",
        required=True,
        help="Data logica da execucao no formato YYYY-MM-DD.",
    )
    return parser.parse_args(argv)


def run_gold(spark: SparkSession, catalog: str, execution_date: str) -> dict[str, Any]:
    """Constroi e atualiza via MERGE INTO as dimensoes e fatos da camada Gold."""
    started_at = time.monotonic()
    normalized_date = date.fromisoformat(execution_date).isoformat()

    silver_bcb = spark.table(f"{catalog}.silver.indicadores_bcb")
    silver_cotacoes = spark.table(f"{catalog}.silver.cotacoes_mercado")
    silver_bcb_count = silver_bcb.count()
    silver_cotacoes_count = silver_cotacoes.count()

    start_dt, end_dt = resolve_calendar_bounds(silver_bcb, silver_cotacoes)
    logger.info(
        "Construindo camada Gold | catalog=%s | execution_date=%s | calendario=%s..%s",
        catalog,
        normalized_date,
        start_dt.isoformat(),
        end_dt.isoformat(),
    )

    dim_calendario = build_dim_calendario(spark, start_date=start_dt, end_date=end_dt)
    dim_indicadores = build_dim_indicadores(spark)
    fato_indicadores = build_fato_indicadores_diarios(
        dim_calendario=dim_calendario,
        dim_indicadores=dim_indicadores,
        silver_bcb=silver_bcb,
        silver_cotacoes=silver_cotacoes,
    )
    fato_spread = build_fato_spread_dolar_diario(fato_indicadores)

    targets = (
        (f"{catalog}.gold.dim_calendario", dim_calendario, ("data_referencia",)),
        (f"{catalog}.gold.dim_indicadores", dim_indicadores, ("id_indicador",)),
        (
            f"{catalog}.gold.fato_indicadores_diarios",
            fato_indicadores,
            ("data_referencia", "id_indicador"),
        ),
        (f"{catalog}.gold.fato_spread_dolar_diario", fato_spread, ("data_referencia",)),
    )

    upserted_tables: dict[str, int] = {}
    for table_name, df, keys in targets:
        row_count = df.count()
        merge_into_delta_table(
            spark=spark,
            source_df=df,
            target_table=table_name,
            key_columns=keys,
        )
        upserted_tables[table_name] = row_count

    summary: dict[str, Any] = {
        "layer": "gold",
        "catalog": catalog,
        "execution_date": normalized_date,
        "duration_seconds": round(time.monotonic() - started_at, 2),
        "calendar_range": {
            "start": start_dt.isoformat(),
            "end": end_dt.isoformat(),
        },
        "rows_read": {
            f"{catalog}.silver.indicadores_bcb": silver_bcb_count,
            f"{catalog}.silver.cotacoes_mercado": silver_cotacoes_count,
        },
        "rows_upserted": upserted_tables,
    }
    logger.info("JOB_SUMMARY %s", json.dumps(summary, ensure_ascii=False))
    return summary


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )
    args = _parse_args(argv)
    spark = SparkSession.builder.appName("lakehouse-run-gold").getOrCreate()
    run_gold(spark=spark, catalog=args.catalog, execution_date=args.execution_date)
    return 0


if __name__ == "__main__":
    main()
