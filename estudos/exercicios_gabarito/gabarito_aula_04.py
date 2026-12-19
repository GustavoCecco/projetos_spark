"""
GABARITO — AULA 04: Agregações, Agrupamentos e Pivot
====================================================
Respostas comentadas dos 3 exercícios propostos em:
    aulas/aula_04_agregacoes_e_agrupamentos.py

Execução:
    python exercicios_gabarito/gabarito_aula_04.py
"""

import os
import sys

from pyspark.sql import SparkSession, functions as F

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("Gabarito_Aula04")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # =========================================================================
    # EXERCÍCIO 1: Top 10 produtos mais vendidos em itens_pedido.tsv
    # =========================================================================
    print("\n=== GABARITO EXERCÍCIO 1: Top 10 produtos mais vendidos ===")
    df_itens = (
        spark.read
        .option("header", True)
        .option("sep", "\t")
        .option("inferSchema", True)
        .csv("dados/raw/itens_pedido.tsv")
    )
    (
        df_itens
        .groupBy("id_produto")
        .agg(
            F.sum("quantidade").alias("qtd_total_vendida"),
            F.countDistinct("id_pedido").alias("qtd_pedidos_distintos"),
            F.round(F.avg("preco_unitario"), 2).alias("preco_medio"),
        )
        .orderBy(F.col("qtd_total_vendida").desc())
        .show(10, truncate=False)
    )

    # =========================================================================
    # EXERCÍCIO 2: Faturamento mensal > R$ 30.000 (filtro pós-agregação)
    # =========================================================================
    print("\n=== GABARITO EXERCÍCIO 2: Meses com faturamento > R$ 30.000 ===")
    df_pedidos = (
        spark.read.parquet("dados/raw/pedidos.parquet")
        .filter(F.col("valor_total").isNotNull() & (F.col("valor_total") > 0))
    )
    (
        df_pedidos
        .withColumn("ano", F.year("data_pedido"))
        .withColumn("mes", F.month("data_pedido"))
        .groupBy("ano", "mes")
        .agg(
            F.count("id_pedido").alias("total_pedidos"),
            F.round(F.sum("valor_total"), 2).alias("faturamento_mensal"),
        )
        .filter(F.col("faturamento_mensal") > 30000.0)
        .orderBy("ano", "mes")
        .show(truncate=False)
    )

    # =========================================================================
    # EXERCÍCIO 3: Pivot transportadora x status_entrega em entregas_log.jsonl
    # =========================================================================
    print("\n=== GABARITO EXERCÍCIO 3: Pivot Transportadora x Status de Entrega ===")
    df_entregas = (
        spark.read.json("dados/raw/entregas_log.jsonl")
        .dropDuplicates(["id_evento"])
    )
    status_possiveis = ["COLETADO", "EM_TRANSITO", "SAIU_PARA_ENTREGA", "ENTREGUE", "ATRASADO"]
    (
        df_entregas
        .groupBy("transportadora")
        .pivot("status_entrega", status_possiveis)
        .agg(F.count("id_evento"))
        .na.fill(0)
        .orderBy("transportadora")
        .show(truncate=False)
    )

    spark.stop()


if __name__ == "__main__":
    main()
