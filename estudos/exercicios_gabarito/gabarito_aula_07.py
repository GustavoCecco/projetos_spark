"""
GABARITO — AULA 07: Window Functions e Spark SQL
================================================
Respostas comentadas dos 3 exercícios propostos em:
    aulas/aula_07_window_functions_e_spark_sql.py

Execução:
    python exercicios_gabarito/gabarito_aula_07.py
"""

import os
import sys

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("Gabarito_Aula07")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    df_pedidos = (
        spark.read.parquet("dados/raw/pedidos.parquet")
        .filter(F.col("valor_total").isNotNull() & (F.col("valor_total") > 0))
    )
    df_produtos = spark.read.option("multiLine", True).json("dados/raw/produtos.json")

    # =========================================================================
    # EXERCÍCIO 1: Primeiro e último pedido de cada cliente usando Window Functions
    # =========================================================================
    print("\n=== GABARITO EXERCÍCIO 1: Primeiro e último pedido por cliente ===")
    w_asc = Window.partitionBy("id_cliente").orderBy(F.col("data_pedido").asc(), F.col("id_pedido").asc())
    w_desc = Window.partitionBy("id_cliente").orderBy(F.col("data_pedido").desc(), F.col("id_pedido").desc())

    df_primeiro = (
        df_pedidos
        .withColumn("rn", F.row_number().over(w_asc))
        .filter(F.col("rn") == 1)
        .select(
            "id_cliente",
            F.col("id_pedido").alias("primeiro_pedido"),
            F.col("data_pedido").alias("data_primeiro_pedido"),
        )
    )
    df_ultimo = (
        df_pedidos
        .withColumn("rn", F.row_number().over(w_desc))
        .filter(F.col("rn") == 1)
        .select(
            "id_cliente",
            F.col("id_pedido").alias("ultimo_pedido"),
            F.col("data_pedido").alias("data_ultimo_pedido"),
        )
    )
    (
        df_primeiro
        .join(df_ultimo, on="id_cliente", how="inner")
        .orderBy("id_cliente")
        .show(10, truncate=False)
    )

    # =========================================================================
    # EXERCÍCIO 2: Dias entre compras consecutivas do mesmo cliente (lag)
    # =========================================================================
    print("\n=== GABARITO EXERCÍCIO 2: Intervalo em dias entre pedidos do cliente ===")
    w_cliente_tempo = Window.partitionBy("id_cliente").orderBy("data_pedido", "id_pedido")
    (
        df_pedidos
        .filter(F.col("status") != "CANCELADO")
        .withColumn("data_pedido_anterior", F.lag("data_pedido", 1).over(w_cliente_tempo))
        .withColumn("dias_entre_pedidos", F.datediff("data_pedido", "data_pedido_anterior"))
        .filter(F.col("dias_entre_pedidos").isNotNull())
        .select("id_cliente", "id_pedido", "data_pedido_anterior", "data_pedido", "dias_entre_pedidos")
        .orderBy("id_cliente", "data_pedido")
        .show(12, truncate=False)
    )

    # =========================================================================
    # EXERCÍCIO 3: Top 3 produtos mais baratos por categoria usando Spark SQL
    # =========================================================================
    print("\n=== GABARITO EXERCÍCIO 3: Top 3 produtos mais baratos por categoria (Spark SQL) ===")
    df_produtos.createOrReplaceTempView("vw_produtos")
    spark.sql("""
        WITH rankeado AS (
            SELECT
                categoria,
                id_produto,
                nome_produto,
                preco_unitario,
                ROW_NUMBER() OVER (PARTITION BY categoria ORDER BY preco_unitario ASC) AS pos_barato
            FROM vw_produtos
        )
        SELECT
            categoria,
            pos_barato,
            id_produto,
            nome_produto,
            preco_unitario
        FROM rankeado
        WHERE pos_barato <= 3
        ORDER BY categoria, pos_barato
    """).show(20, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
