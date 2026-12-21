"""Regras de qualidade de dados e roteamento para tabela de quarentena (Dead Letter Table)."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

QUARANTINE_COLUMNS = (
    "tabela_origem",
    "payload_bruto",
    "motivo_rejeicao",
    "_execution_date",
    "_quarantined_at",
)


@dataclass(frozen=True)
class ValidationRule:
    """Define uma regra de rejeicao: quando `invalid_condition` e verdadeira, registra `reason`."""

    invalid_condition: Column
    reason: str


def split_valid_and_quarantine(
    df: DataFrame,
    rules: Sequence[ValidationRule],
    source_table: str,
    payload_columns: Sequence[str],
    execution_date_col: str = "_execution_date",
    quarantined_at: datetime | None = None,
) -> tuple[DataFrame, DataFrame]:
    """Separa registros validos e invalidos, gerando justificativa consolidada para quarentena."""
    if not rules:
        raise ValueError("Ao menos uma ValidationRule deve ser fornecida.")

    ts = quarantined_at or datetime.now(UTC).replace(tzinfo=None)
    reason_expressions = [
        F.when(rule.invalid_condition, F.lit(rule.reason)).otherwise(F.lit(None)) for rule in rules
    ]

    evaluated = df.withColumn("_motivo_rejeicao", F.concat_ws("; ", *reason_expressions))

    valid_df = evaluated.filter(F.col("_motivo_rejeicao") == F.lit("")).drop("_motivo_rejeicao")

    quarantine_df = evaluated.filter(F.col("_motivo_rejeicao") != F.lit("")).select(
        F.lit(source_table).cast("string").alias("tabela_origem"),
        F.to_json(F.struct(*[F.col(c) for c in payload_columns])).alias("payload_bruto"),
        F.col("_motivo_rejeicao").cast("string").alias("motivo_rejeicao"),
        F.col(execution_date_col).cast("date").alias("_execution_date"),
        F.lit(ts).cast("timestamp").alias("_quarantined_at"),
    )

    return valid_df, quarantine_df
