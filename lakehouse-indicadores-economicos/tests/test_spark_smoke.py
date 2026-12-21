"""Teste smoke para validar a inicializacao da SparkSession local."""

from __future__ import annotations

from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql.types import DecimalType, StringType, StructField, StructType


def test_spark_session_smoke(spark: SparkSession) -> None:
    """Garante que o Spark local inicializa e preserva precisao Decimal(18, 6)."""
    schema = StructType(
        [
            StructField("indicador", StringType(), nullable=False),
            StructField("valor", DecimalType(18, 6), nullable=False),
        ]
    )
    rows = [
        ("PTAX_VENDA", Decimal("5.432100")),
        ("SELIC_DIARIA", Decimal("0.041957")),
    ]

    df = spark.createDataFrame(rows, schema=schema)
    collected = df.orderBy("indicador").collect()

    assert len(collected) == 2
    assert collected[0]["indicador"] == "PTAX_VENDA"
    assert collected[0]["valor"] == Decimal("5.432100")
    assert collected[1]["indicador"] == "SELIC_DIARIA"
    assert collected[1]["valor"] == Decimal("0.041957")
