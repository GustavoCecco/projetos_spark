"""
GABARITO — AULA 05: Joins, Uniões e Broadcast Join
==================================================
Respostas comentadas dos 3 exercícios propostos em:
    aulas/aula_05_joins_e_unioes.py

Execução:
    python exercicios_gabarito/gabarito_aula_05.py
"""

import os
import sys

from pyspark.sql import SparkSession, functions as F

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("Gabarito_Aula05")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    df_pedidos = spark.read.parquet("dados/raw/pedidos.parquet")
    df_entregas = spark.read.json("dados/raw/entregas_log.jsonl").dropDuplicates(["id_evento"])
    df_clientes = (
        spark.read.option("header", True).option("sep", ";").option("nullValue", "")
        .csv("dados/raw/clientes.csv")
        .dropDuplicates(["id_cliente"])
        .withColumn("estado", F.upper(F.trim("estado")))
    )
    df_itens = (
        spark.read.option("header", True).option("sep", "\t").option("inferSchema", True)
        .csv("dados/raw/itens_pedido.tsv")
    )
    df_produtos = spark.read.option("multiLine", True).json("dados/raw/produtos.json")

    # =========================================================================
    # EXERCÍCIO 1: left_anti para achar pedidos ativos sem evento de entrega
    # =========================================================================
    print("\n=== GABARITO EXERCÍCIO 1: Pedidos não cancelados sem evento de entrega ===")
    df_sem_entrega = (
        df_pedidos
        .filter(F.col("status") != "CANCELADO")
        .join(df_entregas.select("id_pedido").distinct(), on="id_pedido", how="left_anti")
    )
    print(f"Total de pedidos sem evento de entrega: {df_sem_entrega.count()}")
    df_sem_entrega.select("id_pedido", "id_cliente", "data_pedido", "status", "valor_total").show(10, truncate=False)

    # =========================================================================
    # EXERCÍCIO 2: Faturamento entregue por estado do cliente
    # =========================================================================
    print("\n=== GABARITO EXERCÍCIO 2: Faturamento entregue por estado ===")
    (
        df_pedidos
        .filter((F.col("status") == "ENTREGUE") & (F.col("valor_total") > 0))
        .join(df_clientes.select("id_cliente", "estado"), on="id_cliente", how="inner")
        .groupBy("estado")
        .agg(
            F.count("id_pedido").alias("qtd_pedidos"),
            F.round(F.sum("valor_total"), 2).alias("faturamento_total"),
        )
        .orderBy(F.col("faturamento_total").desc())
        .show(truncate=False)
    )

    # =========================================================================
    # EXERCÍCIO 3: Receita líquida por categoria com Broadcast Join
    # =========================================================================
    print("\n=== GABARITO EXERCÍCIO 3: Receita líquida por categoria (Broadcast Join) ===")
    df_pedidos_ativos = df_pedidos.filter(F.col("status") != "CANCELADO").select("id_pedido")
    df_produtos_dim = df_produtos.select("id_produto", "categoria")

    (
        df_itens
        .join(df_pedidos_ativos, on="id_pedido", how="inner")
        .join(F.broadcast(df_produtos_dim), on="id_produto", how="inner")
        .withColumn(
            "receita_liquida_item",
            F.col("quantidade") * F.col("preco_unitario") * (F.lit(1.0) - F.coalesce(F.col("desconto_pct"), F.lit(0.0))),
        )
        .groupBy("categoria")
        .agg(
            F.sum("quantidade").alias("qtd_itens"),
            F.round(F.sum("receita_liquida_item"), 2).alias("receita_liquida_total"),
        )
        .orderBy(F.col("receita_liquida_total").desc())
        .show(truncate=False)
    )

    spark.stop()


if __name__ == "__main__":
    main()
