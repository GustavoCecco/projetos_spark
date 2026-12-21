"""Transformacoes PySpark puras da camada Silver (tipagem Decimal, deduplicacao e MERGE)."""

from __future__ import annotations

import logging
import re
from collections.abc import Sequence
from datetime import UTC, datetime
from itertools import chain

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from src.transformations.quality import ValidationRule, split_valid_and_quarantine

logger = logging.getLogger(__name__)

DECIMAL_TYPE = DecimalType(18, 6)

BCB_INDICATOR_NAMES: dict[int, str] = {
    1: "Dólar PTAX (Venda)",
    11: "Taxa Selic Diária",
    433: "IPCA Mensal",
}

# Series que representam precos ou taxas estritamente positivas (IPCA 433 permite deflacao <= 0).
BCB_POSITIVE_ONLY_SERIES: tuple[int, ...] = (1, 11)

SILVER_BCB_COLUMNS = (
    "codigo_serie",
    "nome_indicador",
    "data_referencia",
    "valor",
    "updated_at",
)

SILVER_COTACOES_COLUMNS = (
    "par_moeda",
    "data_referencia",
    "bid",
    "ask",
    "high",
    "low",
    "timestamp_cotacao",
    "updated_at",
)

_IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z0-9_.`]+$")


def _validate_identifier(name: str, label: str) -> str:
    """Valida nomes de tabela/coluna usados na construcao do SQL de MERGE."""
    if not name or not _IDENTIFIER_PATTERN.match(name):
        raise ValueError(f"Identificador SQL invalido para {label}: {name!r}")
    return name


def transform_bcb_silver(
    bronze_df: DataFrame,
    updated_at: datetime | None = None,
) -> tuple[DataFrame, DataFrame]:
    """Limpa, valida, tipa em Decimal(18, 6) e deduplica series do BCB SGS."""
    ts = updated_at or datetime.now(UTC).replace(tzinfo=None)
    mapping_expr = F.create_map([F.lit(item) for item in chain(*BCB_INDICATOR_NAMES.items())])

    extracted_serie = F.expr(
        "try_cast(nullif(regexp_extract(_source_file, 'serie_([0-9]+)', 1), '') as int)"
    )
    codigo_serie_expr = (
        F.coalesce(F.expr("try_cast(codigo_serie as int)"), extracted_serie)
        if "codigo_serie" in bronze_df.columns
        else extracted_serie
    )

    parse_bcb_date_expr = F.expr(
        """
        try_cast(
            CASE
                WHEN trim(data) RLIKE '^[0-9]{2}/[0-9]{2}/[0-9]{4}$'
                THEN concat(
                    substring(trim(data), 7, 4), '-',
                    substring(trim(data), 4, 2), '-',
                    substring(trim(data), 1, 2)
                )
            END
            AS date
        )
        """
    )

    staged = (
        bronze_df.withColumn("_codigo_serie", codigo_serie_expr)
        .withColumn("_nome_indicador", mapping_expr[F.col("_codigo_serie")])
        .withColumn("_data_referencia", parse_bcb_date_expr)
        .withColumn(
            "_valor",
            F.expr("try_cast(replace(trim(valor), ',', '.') as decimal(18, 6))"),
        )
    )

    rules = [
        ValidationRule(
            invalid_condition=F.col("_codigo_serie").isNull() | F.col("_nome_indicador").isNull(),
            reason="codigo_serie_invalido",
        ),
        ValidationRule(
            invalid_condition=F.col("_data_referencia").isNull(),
            reason="data_referencia_invalida",
        ),
        ValidationRule(
            invalid_condition=F.col("_valor").isNull(),
            reason="valor_invalido",
        ),
        ValidationRule(
            invalid_condition=(
                F.col("_codigo_serie").isin(*BCB_POSITIVE_ONLY_SERIES)
                & F.col("_valor").isNotNull()
                & (F.col("_valor") <= F.lit(0))
            ),
            reason="valor_nao_positivo",
        ),
    ]

    payload_cols = [c for c in ("data", "valor", "_source_file") if c in bronze_df.columns]
    valid_df, quarantine_df = split_valid_and_quarantine(
        df=staged,
        rules=rules,
        source_table="bronze.bcb_sgs_raw",
        payload_columns=payload_cols,
        quarantined_at=ts,
    )

    dedup_window = Window.partitionBy("_codigo_serie", "_data_referencia").orderBy(
        F.col("_ingested_at").desc_nulls_last(),
        F.col("_execution_date").desc_nulls_last(),
    )

    silver_df = (
        valid_df.withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .select(
            F.col("_codigo_serie").cast("int").alias("codigo_serie"),
            F.col("_nome_indicador").cast("string").alias("nome_indicador"),
            F.col("_data_referencia").cast("date").alias("data_referencia"),
            F.col("_valor").cast(DECIMAL_TYPE).alias("valor"),
            F.lit(ts).cast("timestamp").alias("updated_at"),
        )
        .select(*SILVER_BCB_COLUMNS)
    )

    return silver_df, quarantine_df


def transform_awesomeapi_silver(
    bronze_df: DataFrame,
    updated_at: datetime | None = None,
) -> tuple[DataFrame, DataFrame]:
    """Limpa, valida, tipa em Decimal(18, 6) e deduplica cotacoes da AwesomeAPI."""
    ts = updated_at or datetime.now(UTC).replace(tzinfo=None)

    pair_from_file = F.nullif(
        F.regexp_extract(F.col("_source_file"), r"/awesomeapi/([^/]+)/", 1),
        F.lit(""),
    )
    pair_from_fields = F.when(
        F.col("code").isNotNull()
        & (F.trim(F.col("code")) != "")
        & F.col("codein").isNotNull()
        & (F.trim(F.col("codein")) != ""),
        F.concat_ws("-", F.trim(F.col("code")), F.trim(F.col("codein"))),
    )

    epoch_seconds = F.expr("try_cast(trim(timestamp) as bigint)")
    timestamp_cotacao_expr = F.when(
        epoch_seconds.isNotNull() & (epoch_seconds > F.lit(0)),
        F.to_timestamp(F.from_unixtime(epoch_seconds)),
    )

    staged = (
        bronze_df.withColumn(
            "_par_moeda", F.upper(F.trim(F.coalesce(pair_from_file, pair_from_fields)))
        )
        .withColumn("_timestamp_cotacao", timestamp_cotacao_expr)
        .withColumn("_data_referencia", F.to_date(F.col("_timestamp_cotacao")))
        .withColumn("_bid", F.expr("try_cast(replace(trim(bid), ',', '.') as decimal(18, 6))"))
        .withColumn("_ask", F.expr("try_cast(replace(trim(ask), ',', '.') as decimal(18, 6))"))
        .withColumn("_high", F.expr("try_cast(replace(trim(high), ',', '.') as decimal(18, 6))"))
        .withColumn("_low", F.expr("try_cast(replace(trim(low), ',', '.') as decimal(18, 6))"))
    )

    any_quote_null = (
        F.col("_bid").isNull()
        | F.col("_ask").isNull()
        | F.col("_high").isNull()
        | F.col("_low").isNull()
    )
    any_quote_non_positive = (
        (F.col("_bid").isNotNull() & (F.col("_bid") <= F.lit(0)))
        | (F.col("_ask").isNotNull() & (F.col("_ask") <= F.lit(0)))
        | (F.col("_high").isNotNull() & (F.col("_high") <= F.lit(0)))
        | (F.col("_low").isNotNull() & (F.col("_low") <= F.lit(0)))
    )

    rules = [
        ValidationRule(
            invalid_condition=F.col("_par_moeda").isNull() | (F.col("_par_moeda") == ""),
            reason="par_moeda_invalido",
        ),
        ValidationRule(
            invalid_condition=(
                F.col("_timestamp_cotacao").isNull() | F.col("_data_referencia").isNull()
            ),
            reason="timestamp_invalido",
        ),
        ValidationRule(
            invalid_condition=any_quote_null,
            reason="cotacao_nula_ou_invalida",
        ),
        ValidationRule(
            invalid_condition=any_quote_non_positive,
            reason="cotacao_nao_positiva",
        ),
        ValidationRule(
            invalid_condition=(
                F.col("_low").isNotNull()
                & F.col("_high").isNotNull()
                & (F.col("_low") > F.col("_high"))
            ),
            reason="low_maior_que_high",
        ),
    ]

    payload_cols = [
        c
        for c in ("code", "codein", "bid", "ask", "high", "low", "timestamp", "_source_file")
        if c in bronze_df.columns
    ]
    valid_df, quarantine_df = split_valid_and_quarantine(
        df=staged,
        rules=rules,
        source_table="bronze.awesomeapi_cotacoes_raw",
        payload_columns=payload_cols,
        quarantined_at=ts,
    )

    dedup_window = Window.partitionBy("_par_moeda", "_data_referencia").orderBy(
        F.col("_timestamp_cotacao").desc_nulls_last(),
        F.col("_ingested_at").desc_nulls_last(),
        F.col("_execution_date").desc_nulls_last(),
    )

    silver_df = (
        valid_df.withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .select(
            F.col("_par_moeda").cast("string").alias("par_moeda"),
            F.col("_data_referencia").cast("date").alias("data_referencia"),
            F.col("_bid").cast(DECIMAL_TYPE).alias("bid"),
            F.col("_ask").cast(DECIMAL_TYPE).alias("ask"),
            F.col("_high").cast(DECIMAL_TYPE).alias("high"),
            F.col("_low").cast(DECIMAL_TYPE).alias("low"),
            F.col("_timestamp_cotacao").cast("timestamp").alias("timestamp_cotacao"),
            F.lit(ts).cast("timestamp").alias("updated_at"),
        )
        .select(*SILVER_COTACOES_COLUMNS)
    )

    return silver_df, quarantine_df


def merge_into_delta_table(
    spark: SparkSession,
    source_df: DataFrame,
    target_table: str,
    key_columns: Sequence[str],
) -> None:
    """Executa upsert idempotente em tabela Delta via MERGE INTO (criando na primeira carga)."""
    safe_table = _validate_identifier(target_table, "target_table")
    if not key_columns:
        raise ValueError("key_columns nao pode ser vazio para MERGE INTO.")

    safe_keys = [_validate_identifier(col, "key_column") for col in key_columns]

    if not spark.catalog.tableExists(safe_table):
        logger.info("Criando tabela Delta inicial | tabela=%s", safe_table)
        source_df.write.format("delta").mode("overwrite").saveAsTable(safe_table)
        return

    view_name = f"_tmp_merge_{re.sub(r'[^A-Za-z0-9_]', '_', safe_table)}"
    source_df.createOrReplaceTempView(view_name)
    join_condition = " AND ".join(f"target.{k} = source.{k}" for k in safe_keys)

    merge_sql = f"""
        MERGE INTO {safe_table} AS target
        USING {view_name} AS source
        ON {join_condition}
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """
    logger.info("Executando Delta MERGE INTO | tabela=%s | chaves=%s", safe_table, safe_keys)
    spark.sql(merge_sql)
