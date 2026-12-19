"""
GABARITO — AULA 02: Seleção, Filtros, Colunas e Ordenação
=========================================================
Respostas comentadas dos 3 exercícios propostos em:
    aulas/aula_02_selecao_filtros_e_colunas.py

Execução:
    python exercicios_gabarito/gabarito_aula_02.py
"""

import os
import sys

from pyspark.sql import SparkSession, functions as F

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("Gabarito_Aula02")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # =========================================================================
    # EXERCÍCIO 1: Produtos ativos de Eletronicos/Perifericos entre R$ 200 e 2500
    # =========================================================================
    print("\n=== GABARITO EXERCÍCIO 1: Filtro combinado em produtos.json ===")
    df_produtos = spark.read.option("multiLine", True).json("dados/raw/produtos.json")
    (
        df_produtos
        .filter(
            (F.col("ativo") == True)  # noqa: E712
            & F.col("categoria").isin("Eletronicos", "Perifericos")
            & F.col("preco_unitario").between(200.0, 2500.0)
        )
        .select("id_produto", "nome_produto", "categoria", "preco_unitario")
        .orderBy(F.col("preco_unitario").desc())
        .show(truncate=False)
    )

    # =========================================================================
    # EXERCÍCIO 2: Colunas derivadas, lit, renomeação e drop em itens_pedido.tsv
    # =========================================================================
    print("\n=== GABARITO EXERCÍCIO 2: Transformações em itens_pedido.tsv ===")
    df_itens = (
        spark.read
        .option("header", True)
        .option("sep", "\t")
        .option("inferSchema", True)
        .csv("dados/raw/itens_pedido.tsv")
    )
    (
        df_itens
        .withColumn("valor_bruto_item", F.round(F.col("quantidade") * F.col("preco_unitario"), 2))
        .withColumn("origem_dados", F.lit("erp_ecommerce"))
        .withColumnRenamed("quantidade", "qtd_vendida")
        .drop("desconto_pct")
        .orderBy(F.col("valor_bruto_item").desc())
        .show(10, truncate=False)
    )

    # =========================================================================
    # EXERCÍCIO 3: Formas de pagamento distintas em pedidos CANCELADO > R$ 500
    # =========================================================================
    print("\n=== GABARITO EXERCÍCIO 3: Formas de pagamento em pedidos cancelados > 500 ===")
    df_pedidos = spark.read.parquet("dados/raw/pedidos.parquet")
    (
        df_pedidos
        .filter((F.col("status") == "CANCELADO") & (F.col("valor_total") > 500.0))
        .select("forma_pagamento")
        .distinct()
        .orderBy("forma_pagamento")
        .show(truncate=False)
    )

    spark.stop()


if __name__ == "__main__":
    main()
