"""Testes unitarios PySpark para a camada Gold (calendario, forward fill, MM e spread)."""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DateType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.transformations.gold import (
    build_dim_calendario,
    build_dim_indicadores,
    build_fato_indicadores_diarios,
    build_fato_spread_dolar_diario,
    resolve_calendar_bounds,
)


def _silver_bcb_schema() -> StructType:
    return StructType(
        [
            StructField("codigo_serie", IntegerType(), False),
            StructField("nome_indicador", StringType(), False),
            StructField("data_referencia", DateType(), False),
            StructField("valor", DecimalType(18, 6), False),
            StructField("updated_at", TimestampType(), False),
        ]
    )


def _silver_cotacoes_schema() -> StructType:
    return StructType(
        [
            StructField("par_moeda", StringType(), False),
            StructField("data_referencia", DateType(), False),
            StructField("bid", DecimalType(18, 6), False),
            StructField("ask", DecimalType(18, 6), False),
            StructField("high", DecimalType(18, 6), False),
            StructField("low", DecimalType(18, 6), False),
            StructField("timestamp_cotacao", TimestampType(), False),
            StructField("updated_at", TimestampType(), False),
        ]
    )


def test_dim_calendario_continuous_dates_and_weekends(spark: SparkSession) -> None:
    # 2025-01-03 (sexta) ate 2025-01-06 (segunda)
    cal = build_dim_calendario(spark, date(2025, 1, 3), date(2025, 1, 6))
    rows = {r["data_referencia"]: r for r in cal.collect()}

    assert len(rows) == 4
    assert rows[date(2025, 1, 3)]["is_fim_de_semana"] is False
    assert rows[date(2025, 1, 4)]["is_fim_de_semana"] is True
    assert rows[date(2025, 1, 5)]["is_fim_de_semana"] is True
    assert rows[date(2025, 1, 6)]["is_fim_de_semana"] is False
    assert rows[date(2025, 1, 3)]["ano_mes"] == "2025-01"


def test_dim_indicadores_contains_all_six_metrics(spark: SparkSession) -> None:
    dim = build_dim_indicadores(spark)
    ids = {r["id_indicador"] for r in dim.collect()}
    assert ids == {
        "BCB_PTAX_USD",
        "BCB_SELIC",
        "BCB_IPCA",
        "AWESOME_USD_BRL",
        "AWESOME_EUR_BRL",
        "AWESOME_BTC_BRL",
    }


def test_fato_indicadores_forward_fill_variation_moving_avg_and_decimal(
    spark: SparkSession,
) -> None:
    ts = datetime(2025, 1, 7, 12, 0, 0)
    # PTAX publicada sexta (03/01 = 5.00) e segunda (06/01 = 6.00); sabado e domingo sem BCB.
    silver_bcb = spark.createDataFrame(
        [
            (1, "Dólar PTAX (Venda)", date(2025, 1, 3), Decimal("5.000000"), ts),
            (1, "Dólar PTAX (Venda)", date(2025, 1, 6), Decimal("6.000000"), ts),
        ],
        schema=_silver_bcb_schema(),
    )
    silver_cotacoes = spark.createDataFrame([], schema=_silver_cotacoes_schema())

    start_dt, end_dt = resolve_calendar_bounds(silver_bcb, silver_cotacoes)
    dim_cal = build_dim_calendario(spark, start_dt, end_dt)
    dim_ind = build_dim_indicadores(spark)

    fato = build_fato_indicadores_diarios(dim_cal, dim_ind, silver_bcb, silver_cotacoes)

    # Guardrail 1: nenhuma coluna numerica pode ser FloatType ou DoubleType.
    for field in fato.schema.fields:
        assert not isinstance(field.dataType, (FloatType, DoubleType))

    for col_name in (
        "valor",
        "variacao_d1_pct",
        "media_movel_7d",
        "media_movel_30d",
        "volatilidade_30d",
    ):
        assert fato.schema[col_name].dataType == DecimalType(18, 6)

    rows = {r["data_referencia"]: r for r in fato.collect()}
    assert len(rows) == 4

    # Sexta: valor original, sem variacao D-1
    assert rows[date(2025, 1, 3)]["valor"] == Decimal("5.000000")
    assert rows[date(2025, 1, 3)]["is_valor_propagado"] is False
    assert rows[date(2025, 1, 3)]["variacao_d1_pct"] is None

    # Sabado e domingo: forward fill de 5.00 com flag propagada True e variacao 0%
    for weekend_dt in (date(2025, 1, 4), date(2025, 1, 5)):
        assert rows[weekend_dt]["valor"] == Decimal("5.000000")
        assert rows[weekend_dt]["is_valor_propagado"] is True
        assert rows[weekend_dt]["variacao_d1_pct"] == Decimal("0.000000")

    # Segunda: valor original 6.00, variacao D-1 = ((6 - 5)/5)*100 = 20%, MM = (5+5+5+6)/4 = 5.25
    monday = rows[date(2025, 1, 6)]
    assert monday["valor"] == Decimal("6.000000")
    assert monday["is_valor_propagado"] is False
    assert monday["variacao_d1_pct"] == Decimal("20.000000")
    assert monday["media_movel_7d"] == Decimal("5.250000")
    assert monday["media_movel_30d"] == Decimal("5.250000")
    assert monday["volatilidade_30d"] == Decimal("0.500000")


def test_fato_spread_dolar_diario_weekday_and_weekend(spark: SparkSession) -> None:
    ts = datetime(2025, 1, 7, 12, 0, 0)
    silver_bcb = spark.createDataFrame(
        [
            (1, "Dólar PTAX (Venda)", date(2025, 1, 3), Decimal("5.000000"), ts),
            (1, "Dólar PTAX (Venda)", date(2025, 1, 6), Decimal("5.100000"), ts),
        ],
        schema=_silver_bcb_schema(),
    )
    silver_cotacoes = spark.createDataFrame(
        [
            (
                "USD-BRL",
                date(2025, 1, 3),
                Decimal("5.050000"),
                Decimal("5.060000"),
                Decimal("5.080000"),
                Decimal("5.020000"),
                ts,
                ts,
            ),
            (
                "USD-BRL",
                date(2025, 1, 6),
                Decimal("5.202000"),
                Decimal("5.210000"),
                Decimal("5.220000"),
                Decimal("5.150000"),
                ts,
                ts,
            ),
        ],
        schema=_silver_cotacoes_schema(),
    )

    dim_cal = build_dim_calendario(spark, date(2025, 1, 3), date(2025, 1, 6))
    dim_ind = build_dim_indicadores(spark)
    fato_ind = build_fato_indicadores_diarios(dim_cal, dim_ind, silver_bcb, silver_cotacoes)
    spread = build_fato_spread_dolar_diario(fato_ind)

    for col_name in ("dolar_ptax", "dolar_comercial", "spread_absoluto", "spread_percentual"):
        assert spread.schema[col_name].dataType == DecimalType(18, 6)

    rows = {r["data_referencia"]: r for r in spread.collect()}
    assert len(rows) == 4

    # Sexta: comercial 5.05 - ptax 5.00 = +0.05 (+1.000000%)
    friday = rows[date(2025, 1, 3)]
    assert friday["spread_absoluto"] == Decimal("0.050000")
    assert friday["spread_percentual"] == Decimal("1.000000")
    assert friday["is_ptax_propagado"] is False

    # Sabado: ambos propagados mantendo o spread de sexta
    saturday = rows[date(2025, 1, 4)]
    assert saturday["spread_absoluto"] == Decimal("0.050000")
    assert saturday["is_ptax_propagado"] is True
    assert saturday["is_comercial_propagado"] is True

    # Segunda: comercial 5.202 - ptax 5.100 = +0.102 (+2.000000%)
    monday = rows[date(2025, 1, 6)]
    assert monday["spread_absoluto"] == Decimal("0.102000")
    assert monday["spread_percentual"] == Decimal("2.000000")
