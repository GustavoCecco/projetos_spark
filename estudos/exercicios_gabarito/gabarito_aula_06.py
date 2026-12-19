"""
GABARITO — AULA 06: JSON Aninhado (Structs) e Arrays
====================================================
Respostas comentadas dos 3 exercícios propostos em:
    aulas/aula_06_json_aninhado_e_arrays.py

Execução:
    python exercicios_gabarito/gabarito_aula_06.py
"""

import os
import sys

from pyspark.sql import SparkSession, functions as F

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("Gabarito_Aula06")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    df_produtos = spark.read.option("multiLine", True).json("dados/raw/produtos.json")

    # =========================================================================
    # EXERCÍCIO 1: Métricas por país do fornecedor (navegando em structs)
    # =========================================================================
    print("\n=== GABARITO EXERCÍCIO 1: Produtos, peso médio e preço médio por país ===")
    (
        df_produtos
        .groupBy(F.col("fornecedor.pais").alias("pais_fornecedor"))
        .agg(
            F.count("id_produto").alias("qtd_produtos"),
            F.round(F.avg("dimensoes.peso_kg"), 2).alias("peso_medio_kg"),
            F.round(F.avg("preco_unitario"), 2).alias("preco_medio_brl"),
        )
        .orderBy(F.col("qtd_produtos").desc())
        .show(truncate=False)
    )

    # =========================================================================
    # EXERCÍCIO 2: explode("tags") + agregação por (categoria, tag) >= 2 produtos
    # =========================================================================
    print("\n=== GABARITO EXERCÍCIO 2: Preço médio por (categoria, tag) com >= 2 produtos ===")
    (
        df_produtos
        .select("id_produto", "categoria", "preco_unitario", F.explode("tags").alias("tag"))
        .groupBy("categoria", "tag")
        .agg(
            F.countDistinct("id_produto").alias("qtd_produtos"),
            F.round(F.avg("preco_unitario"), 2).alias("preco_medio"),
        )
        .filter(F.col("qtd_produtos") >= 2)
        .orderBy("categoria", F.col("qtd_produtos").desc())
        .show(30, truncate=False)
    )

    # =========================================================================
    # EXERCÍCIO 3: Reconstruindo estruturas por pedido com struct, collect_set e collect_list
    # =========================================================================
    print("\n=== GABARITO EXERCÍCIO 3: Pedidos aninhados com struct + collect_list ===")
    df_itens = (
        spark.read.option("header", True).option("sep", "\t").option("inferSchema", True)
        .csv("dados/raw/itens_pedido.tsv")
    )
    (
        df_itens
        .withColumn(
            "item_struct",
            F.struct("id_produto", "quantidade", "preco_unitario"),
        )
        .groupBy("id_pedido")
        .agg(
            F.collect_set("id_produto").alias("produtos_comprados"),
            F.collect_list("item_struct").alias("detalhes_itens"),
        )
        .withColumn("qtd_linhas_itens", F.size("detalhes_itens"))
        .filter(F.col("qtd_linhas_itens") >= 2)
        .orderBy(F.col("qtd_linhas_itens").desc(), "id_pedido")
        .show(5, truncate=False)
    )

    spark.stop()


if __name__ == "__main__":
    main()
