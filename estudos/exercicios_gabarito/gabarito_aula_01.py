"""
GABARITO — AULA 01: Primeiros Passos, Leitura e Schemas
=======================================================
Respostas comentadas dos 3 exercícios propostos em:
    aulas/aula_01_primeiros_passos_e_leitura.py

Execução:
    python exercicios_gabarito/gabarito_aula_01.py
"""

import os
import sys

from pyspark.sql import SparkSession, types as T

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("Gabarito_Aula01")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # =========================================================================
    # EXERCÍCIO 1: Leitura de vendas_sujas.csv com inferSchema=True
    # =========================================================================
    print("\n=== GABARITO EXERCÍCIO 1: vendas_sujas.csv com inferSchema=True ===")
    df_sujas = (
        spark.read
        .option("header", True)
        .option("sep", ",")
        .option("inferSchema", True)
        .csv("dados/raw/vendas_sujas.csv")
    )
    df_sujas.printSchema()
    print(f"Total de linhas: {df_sujas.count()}")
    df_sujas.show(10, truncate=False)
    # Explicação: `valor_bruto` veio como `string` porque contém caracteres não numéricos
    # ("R$", vírgula decimal, "N/A"). Sempre que há sujeira em um CSV, o inferSchema
    # faz fallback para string — por isso limpamos e convertemos na Aula 03!

    # =========================================================================
    # EXERCÍCIO 2: Schema explícito para clientes.csv (data_cadastro como DateType)
    # =========================================================================
    print("\n=== GABARITO EXERCÍCIO 2: clientes.csv com Schema Explícito ===")
    schema_clientes = T.StructType([
        T.StructField("id_cliente", T.StringType(), nullable=False),
        T.StructField("nome", T.StringType(), nullable=True),
        T.StructField("email", T.StringType(), nullable=True),
        T.StructField("cidade", T.StringType(), nullable=True),
        T.StructField("estado", T.StringType(), nullable=True),
        T.StructField("segmento", T.StringType(), nullable=True),
        T.StructField("data_cadastro", T.DateType(), nullable=True),
    ])
    df_clientes = (
        spark.read
        .option("header", True)
        .option("sep", ";")
        .option("dateFormat", "yyyy-MM-dd")
        .schema(schema_clientes)
        .csv("dados/raw/clientes.csv")
    )
    df_clientes.printSchema()
    df_clientes.show(5, truncate=False)

    # =========================================================================
    # EXERCÍCIO 3: Estatísticas de itens_pedido.tsv com describe()
    # =========================================================================
    print("\n=== GABARITO EXERCÍCIO 3: describe() em itens_pedido.tsv ===")
    schema_itens = T.StructType([
        T.StructField("id_item", T.StringType(), nullable=False),
        T.StructField("id_pedido", T.StringType(), nullable=False),
        T.StructField("id_produto", T.StringType(), nullable=False),
        T.StructField("quantidade", T.IntegerType(), nullable=True),
        T.StructField("preco_unitario", T.DoubleType(), nullable=True),
        T.StructField("desconto_pct", T.DoubleType(), nullable=True),
    ])
    df_itens = (
        spark.read
        .option("header", True)
        .option("sep", "\t")
        .schema(schema_itens)
        .csv("dados/raw/itens_pedido.tsv")
    )
    df_itens.describe("quantidade", "preco_unitario").show()

    spark.stop()


if __name__ == "__main__":
    main()
