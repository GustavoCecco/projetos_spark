"""Transformacoes PySpark puras da camada Bronze (fiel a origem + metadados de auditoria)."""

from __future__ import annotations

from datetime import UTC, date, datetime

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

BCB_RAW_SCHEMA = StructType(
    [
        StructField("data", StringType(), nullable=True),
        StructField("valor", StringType(), nullable=True),
    ]
)

AWESOMEAPI_RAW_SCHEMA = StructType(
    [
        StructField("code", StringType(), nullable=True),
        StructField("codein", StringType(), nullable=True),
        StructField("name", StringType(), nullable=True),
        StructField("high", StringType(), nullable=True),
        StructField("low", StringType(), nullable=True),
        StructField("varBid", StringType(), nullable=True),
        StructField("pctChange", StringType(), nullable=True),
        StructField("bid", StringType(), nullable=True),
        StructField("ask", StringType(), nullable=True),
        StructField("timestamp", StringType(), nullable=True),
        StructField("create_date", StringType(), nullable=True),
    ]
)

BCB_BRONZE_COLUMNS = (
    "data",
    "valor",
    "_ingested_at",
    "_execution_date",
    "_source_system",
    "_source_file",
)

AWESOMEAPI_BRONZE_COLUMNS = (
    "code",
    "codein",
    "name",
    "high",
    "low",
    "varBid",
    "pctChange",
    "bid",
    "ask",
    "timestamp",
    "create_date",
    "_ingested_at",
    "_execution_date",
    "_source_system",
    "_source_file",
)


def _normalize_execution_date(execution_date: date | str) -> date:
    """Converte a data logica de execucao para datetime.date."""
    if isinstance(execution_date, date):
        return execution_date
    return date.fromisoformat(execution_date)


def add_bronze_metadata(
    df: DataFrame,
    execution_date: date | str,
    source_system: str,
    ingested_at: datetime | None = None,
) -> DataFrame:
    """Adiciona colunas tecnicas obrigatorias de rastreabilidade da camada Bronze."""
    exec_date = _normalize_execution_date(execution_date)
    ts = ingested_at or datetime.now(UTC).replace(tzinfo=None)

    source_file_expr = (
        F.col("_source_file").cast(StringType())
        if "_source_file" in df.columns
        else F.input_file_name().cast(StringType())
    )

    return (
        df.withColumn("_ingested_at", F.lit(ts).cast("timestamp"))
        .withColumn("_execution_date", F.lit(exec_date).cast("date"))
        .withColumn("_source_system", F.lit(source_system).cast("string"))
        .withColumn("_source_file", source_file_expr)
    )


def _ensure_string_columns(df: DataFrame, expected_columns: tuple[str, ...]) -> DataFrame:
    """Garante que todas as colunas esperadas existam no DataFrame como StringType."""
    result = df
    for col_name in expected_columns:
        if col_name not in result.columns:
            result = result.withColumn(col_name, F.lit(None).cast(StringType()))
        else:
            result = result.withColumn(col_name, F.col(col_name).cast(StringType()))
    return result


def transform_bcb_bronze(
    raw_df: DataFrame,
    execution_date: date | str,
    ingested_at: datetime | None = None,
) -> DataFrame:
    """Prepara o DataFrame Bronze das series temporais do BCB SGS."""
    prepared = _ensure_string_columns(raw_df, ("data", "valor"))
    enriched = add_bronze_metadata(
        df=prepared,
        execution_date=execution_date,
        source_system="bcb_sgs",
        ingested_at=ingested_at,
    )
    return enriched.select(*BCB_BRONZE_COLUMNS)


def transform_awesomeapi_bronze(
    raw_df: DataFrame,
    execution_date: date | str,
    ingested_at: datetime | None = None,
) -> DataFrame:
    """Prepara o DataFrame Bronze das cotacoes de moedas e cripto da AwesomeAPI."""
    raw_columns = (
        "code",
        "codein",
        "name",
        "high",
        "low",
        "varBid",
        "pctChange",
        "bid",
        "ask",
        "timestamp",
        "create_date",
    )
    prepared = _ensure_string_columns(raw_df, raw_columns)
    enriched = add_bronze_metadata(
        df=prepared,
        execution_date=execution_date,
        source_system="awesomeapi",
        ingested_at=ingested_at,
    )
    return enriched.select(*AWESOMEAPI_BRONZE_COLUMNS)
