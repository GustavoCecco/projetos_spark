"""Transformacoes PySpark puras da camada Gold (Star Schema, Forward Fill, MM e Spread)."""

from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, StringType, StructField, StructType

DECIMAL_TYPE = DecimalType(18, 6)

INDICATOR_CATALOG: tuple[tuple[str, str, str, str, str, str, str], ...] = (
    ("BCB_PTAX_USD", "1", "Dólar PTAX (Venda)", "Câmbio", "Diária", "BRL", "BCB_SGS"),
    ("BCB_SELIC", "11", "Taxa Selic Diária", "Juros", "Diária", "% a.d.", "BCB_SGS"),
    ("BCB_IPCA", "433", "IPCA Mensal", "Inflação", "Mensal", "% a.m.", "BCB_SGS"),
    (
        "AWESOME_USD_BRL",
        "USD-BRL",
        "Dólar Comercial (Bid)",
        "Câmbio",
        "Diária",
        "BRL",
        "AWESOMEAPI",
    ),
    ("AWESOME_EUR_BRL", "EUR-BRL", "Euro Comercial (Bid)", "Câmbio", "Diária", "BRL", "AWESOMEAPI"),
    ("AWESOME_BTC_BRL", "BTC-BRL", "Bitcoin (Bid)", "Cripto", "Diária", "BRL", "AWESOMEAPI"),
)

DIM_INDICADORES_SCHEMA = StructType(
    [
        StructField("id_indicador", StringType(), nullable=False),
        StructField("codigo_origem", StringType(), nullable=False),
        StructField("nome", StringType(), nullable=False),
        StructField("categoria", StringType(), nullable=False),
        StructField("frequencia", StringType(), nullable=False),
        StructField("unidade_medida", StringType(), nullable=False),
        StructField("fonte", StringType(), nullable=False),
    ]
)


def build_dim_indicadores(spark: SparkSession) -> DataFrame:
    """Constroi a dimensao de catalogo de indicadores economicos e cambio."""
    return spark.createDataFrame(list(INDICATOR_CATALOG), schema=DIM_INDICADORES_SCHEMA)


def resolve_calendar_bounds(*dataframes: DataFrame) -> tuple[date, date]:
    """Identifica o menor e maior `data_referencia` dentre os DataFrames Silver fornecidos."""
    min_dates: list[date] = []
    max_dates: list[date] = []

    for df in dataframes:
        bounds = df.agg(
            F.min("data_referencia").alias("min_dt"),
            F.max("data_referencia").alias("max_dt"),
        ).collect()[0]
        if bounds["min_dt"] is not None:
            min_dates.append(bounds["min_dt"])
        if bounds["max_dt"] is not None:
            max_dates.append(bounds["max_dt"])

    if not min_dates or not max_dates:
        raise ValueError("Nao ha datas validas nos DataFrames Silver para gerar dim_calendario.")

    return min(min_dates), max(max_dates)


def build_dim_calendario(
    spark: SparkSession,
    start_date: date,
    end_date: date,
) -> DataFrame:
    """Constroi a dimensao de calendario continuo sem lacunas de fins de semana ou feriados."""
    if start_date > end_date:
        raise ValueError(
            f"start_date ({start_date.isoformat()}) nao pode ser maior que "
            f"end_date ({end_date.isoformat()})."
        )

    dates_df = spark.range(1).select(
        F.explode(
            F.sequence(
                F.lit(start_date).cast("date"),
                F.lit(end_date).cast("date"),
                F.expr("interval 1 day"),
            )
        ).alias("data_referencia")
    )

    return dates_df.select(
        F.col("data_referencia"),
        F.year("data_referencia").cast("int").alias("ano"),
        F.month("data_referencia").cast("int").alias("mes"),
        F.dayofmonth("data_referencia").cast("int").alias("dia"),
        F.dayofweek("data_referencia").cast("int").alias("dia_semana"),
        F.dayofweek("data_referencia").isin(1, 7).alias("is_fim_de_semana"),
        F.date_format("data_referencia", "yyyy-MM").alias("ano_mes"),
    )


def build_fato_indicadores_diarios(
    dim_calendario: DataFrame,
    dim_indicadores: DataFrame,
    silver_bcb: DataFrame,
    silver_cotacoes: DataFrame,
) -> DataFrame:
    """Constroi a tabela fato diaria com Forward Fill, variacao D-1, MM 7d/30d e volatilidade."""
    bcb_mapped = silver_bcb.select(
        F.col("data_referencia").cast("date").alias("data_referencia"),
        F.col("codigo_serie").cast("string").alias("codigo_origem"),
        F.lit("BCB_SGS").alias("fonte"),
        F.col("valor").cast(DECIMAL_TYPE).alias("valor_original"),
    )

    awesome_mapped = silver_cotacoes.select(
        F.col("data_referencia").cast("date").alias("data_referencia"),
        F.col("par_moeda").cast("string").alias("codigo_origem"),
        F.lit("AWESOMEAPI").alias("fonte"),
        F.col("bid").cast(DECIMAL_TYPE).alias("valor_original"),
    )

    unified = bcb_mapped.unionByName(awesome_mapped).join(
        dim_indicadores.select("id_indicador", "codigo_origem", "fonte"),
        on=["codigo_origem", "fonte"],
        how="inner",
    )

    first_valid_dates = unified.groupBy("id_indicador").agg(
        F.min("data_referencia").alias("_first_valid_date")
    )

    # Gera grade continua (calendario x indicador) a partir da primeira observacao de cada serie.
    spine = (
        dim_calendario.select("data_referencia")
        .crossJoin(first_valid_dates)
        .filter(F.col("data_referencia") >= F.col("_first_valid_date"))
    )

    joined = spine.join(
        unified.select("data_referencia", "id_indicador", "valor_original"),
        on=["data_referencia", "id_indicador"],
        how="left",
    )

    ffill_window = (
        Window.partitionBy("id_indicador")
        .orderBy("data_referencia")
        .rowsBetween(Window.unboundedPreceding, 0)
    )
    order_window = Window.partitionBy("id_indicador").orderBy("data_referencia")
    window_7d = order_window.rowsBetween(-6, 0)
    window_30d = order_window.rowsBetween(-29, 0)

    filled = (
        joined.withColumn(
            "valor",
            F.last("valor_original", ignorenulls=True).over(ffill_window).cast(DECIMAL_TYPE),
        )
        .withColumn(
            "is_valor_propagado",
            F.col("valor_original").isNull() & F.col("valor").isNotNull(),
        )
        .withColumn("_valor_d_minus_1", F.lag("valor", 1).over(order_window))
    )

    variacao_d1_expr = F.when(
        F.col("_valor_d_minus_1").isNotNull() & (F.col("_valor_d_minus_1") != F.lit(0)),
        ((F.col("valor") - F.col("_valor_d_minus_1")) / F.col("_valor_d_minus_1")) * F.lit(100),
    ).cast(DECIMAL_TYPE)

    return filled.select(
        F.col("data_referencia"),
        F.col("id_indicador"),
        F.col("valor").cast(DECIMAL_TYPE).alias("valor"),
        F.col("is_valor_propagado").cast("boolean").alias("is_valor_propagado"),
        variacao_d1_expr.alias("variacao_d1_pct"),
        F.avg("valor").over(window_7d).cast(DECIMAL_TYPE).alias("media_movel_7d"),
        F.avg("valor").over(window_30d).cast(DECIMAL_TYPE).alias("media_movel_30d"),
        F.stddev_samp("valor").over(window_30d).cast(DECIMAL_TYPE).alias("volatilidade_30d"),
    )


def build_fato_spread_dolar_diario(fato_indicadores: DataFrame) -> DataFrame:
    """Calcula diariamente o spread absoluto e percentual entre Dolar Comercial e Dolar PTAX."""
    ptax = fato_indicadores.filter(F.col("id_indicador") == "BCB_PTAX_USD").select(
        F.col("data_referencia"),
        F.col("valor").cast(DECIMAL_TYPE).alias("dolar_ptax"),
        F.col("is_valor_propagado").alias("is_ptax_propagado"),
    )

    comercial = fato_indicadores.filter(F.col("id_indicador") == "AWESOME_USD_BRL").select(
        F.col("data_referencia"),
        F.col("valor").cast(DECIMAL_TYPE).alias("dolar_comercial"),
        F.col("is_valor_propagado").alias("is_comercial_propagado"),
    )

    spread_abs = (F.col("dolar_comercial") - F.col("dolar_ptax")).cast(DECIMAL_TYPE)
    spread_pct = F.when(
        F.col("dolar_ptax").isNotNull() & (F.col("dolar_ptax") != F.lit(0)),
        ((F.col("dolar_comercial") - F.col("dolar_ptax")) / F.col("dolar_ptax")) * F.lit(100),
    ).cast(DECIMAL_TYPE)

    return ptax.join(comercial, on="data_referencia", how="inner").select(
        F.col("data_referencia"),
        F.col("dolar_ptax"),
        F.col("dolar_comercial"),
        spread_abs.alias("spread_absoluto"),
        spread_pct.alias("spread_percentual"),
        F.col("is_ptax_propagado"),
        F.col("is_comercial_propagado"),
    )
