"""
AULA 01: Primeiros Passos, SparkSession, Leitura de Arquivos e Schemas
======================================================================

Objetivos desta aula:
1. Criar e configurar uma SparkSession (ponto de entrada do PySpark).
2. Entender na prática o conceito de Lazy Evaluation (Transformações vs. Ações).
3. Ler os 5 formatos mais comuns em Engenharia de Dados: CSV, TSV, JSON, JSONL e Parquet.
4. Inspecionar DataFrames com show(), printSchema(), count(), columns e describe().
5. Comparar inferSchema=True vs. Schema explícito (StructType / StructField).

Execução:
    python aulas/aula_01_primeiros_passos_e_leitura.py
"""

import os
import sys

from pyspark.sql import SparkSession, types as T

# Boa prática no Windows: garante que os workers do Spark usem o mesmo Python do .venv
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


def main() -> None:
    # =========================================================================
    # EXEMPLO 1: Criando a SparkSession
    # =========================================================================
    # A SparkSession unifica todos os pontos de entrada do Spark (DataFrame API e Spark SQL).
    # - appName: nome que aparece na Spark UI e nos logs do cluster.
    # - master("local[*]"): roda localmente usando todos os núcleos de CPU disponíveis.
    print("\n=== EXEMPLO 1: Criando a SparkSession ===")
    spark = (
        SparkSession.builder
        .appName("Aula01_PrimeirosPassos_e_Leitura")
        .master("local[*]")
        # Reduz o número padrão de partições de shuffle (200 -> 4) para execução local rápida
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    # Reduz ruído de logs INFO no terminal para facilitar o aprendizado
    spark.sparkContext.setLogLevel("WARN")
    print(f"SparkSession ativa! Versão do Spark: {spark.version}")

    # =========================================================================
    # CONCEITO-CHAVE: Lazy Evaluation (Avaliação Preguiçosa)
    # =========================================================================
    # No Spark, existem dois tipos de operações:
    # - TRANSFORMAÇÕES (ex.: read, select, filter, groupBy): NÃO processam os dados na hora!
    #   Elas apenas registram um plano lógico (DAG) do que precisa ser feito.
    # - AÇÕES (ex.: show, count, collect, write): disparam a execução real do plano otimizado
    #   pelo Catalyst Optimizer do Spark.

    # =========================================================================
    # EXEMPLO 2: Lendo CSV (delimitado por ';') e TSV (delimitado por '\t')
    # =========================================================================
    print("\n=== EXEMPLO 2: Leitura de CSV (;) e TSV (\\t) ===")
    df_clientes_padrao = (
        spark.read
        .option("header", True)   # Primeira linha contém os nomes das colunas
        .option("sep", ";")       # Separador brasileiro/europeu comum
        .csv("dados/raw/clientes.csv")
    )

    print("Colunas de clientes.csv:", df_clientes_padrao.columns)
    print("\nSchema SEM inferSchema (tudo vem como string):")
    df_clientes_padrao.printSchema()

    # Ação: count() percorre o arquivo para contar as linhas; show() exibe uma amostra
    print(f"Total de linhas em clientes.csv: {df_clientes_padrao.count()}")
    df_clientes_padrao.show(5, truncate=False)

    # Leitura de TSV (Tab-Separated Values) com inferSchema=True
    # ATENÇÃO: inferSchema=True obriga o Spark a fazer uma leitura extra dos dados
    # para adivinhar os tipos. Em arquivos gigantes de produção, prefira schema explícito!
    df_itens_infer = (
        spark.read
        .option("header", True)
        .option("sep", "\t")
        .option("inferSchema", True)
        .csv("dados/raw/itens_pedido.tsv")
    )
    print("\nSchema de itens_pedido.tsv COM inferSchema=True:")
    df_itens_infer.printSchema()
    df_itens_infer.show(5, truncate=False)

    # =========================================================================
    # EXEMPLO 3: Schema Explícito com StructType e StructField (Boa Prática!)
    # =========================================================================
    # Por que definir schema explícito em produção?
    # 1. Performance: evita uma leitura extra só para inferir tipos.
    # 2. Contrato de dados: garante exatamente o tipo esperado (ex.: DoubleType vs Decimal/Int).
    # 3. Previsibilidade: evita que uma coluna de CEP ou ID vire número e perca zeros à esquerda.
    print("\n=== EXEMPLO 3: Leitura de itens_pedido.tsv com Schema Explícito ===")
    schema_itens = T.StructType([
        T.StructField("id_item", T.StringType(), nullable=False),
        T.StructField("id_pedido", T.StringType(), nullable=False),
        T.StructField("id_produto", T.StringType(), nullable=False),
        T.StructField("quantidade", T.IntegerType(), nullable=True),
        T.StructField("preco_unitario", T.DoubleType(), nullable=True),
        T.StructField("desconto_pct", T.DoubleType(), nullable=True),
    ])

    df_itens_explicito = (
        spark.read
        .option("header", True)
        .option("sep", "\t")
        .schema(schema_itens)
        .csv("dados/raw/itens_pedido.tsv")
    )
    df_itens_explicito.printSchema()
    df_itens_explicito.show(5)

    # =========================================================================
    # EXEMPLO 4: Lendo JSON Estruturado (multiLine=True) vs. JSON Lines (.jsonl)
    # =========================================================================
    # Diferença crucial no Spark:
    # - JSON tradicional (array indentado em várias linhas) exige .option("multiLine", True).
    # - JSON Lines (.jsonl — 1 objeto JSON por linha) é o formato nativo/distribuível do Spark
    #   e NÃO precisa de multiLine=True (permite que vários executores leiam o arquivo em paralelo).
    print("\n=== EXEMPLO 4: Leitura de produtos.json (multiLine) e entregas_log.jsonl ===")
    df_produtos = (
        spark.read
        .option("multiLine", True)
        .json("dados/raw/produtos.json")
    )
    print("Schema aninhado de produtos.json (repare nos tipos struct e array):")
    df_produtos.printSchema()
    df_produtos.select("id_produto", "nome_produto", "categoria", "preco_unitario", "tags").show(5, truncate=False)

    df_entregas = spark.read.json("dados/raw/entregas_log.jsonl")
    print(f"Total de eventos em entregas_log.jsonl: {df_entregas.count()}")
    df_entregas.printSchema()
    df_entregas.show(5, truncate=False)

    # =========================================================================
    # EXEMPLO 5: Lendo Parquet e usando describe() para resumo estatístico
    # =========================================================================
    # Parquet é o formato colunar padrão de Data Lakes:
    # - Já carrega o schema e os tipos nativos no rodapé do arquivo (não precisa inferSchema!).
    # - É altamente compactado e permite ler apenas as colunas necessárias (column pruning).
    print("\n=== EXEMPLO 5: Leitura de pedidos.parquet e Estatísticas com describe() ===")
    df_pedidos = spark.read.parquet("dados/raw/pedidos.parquet")
    df_pedidos.printSchema()
    df_pedidos.show(5, truncate=False)

    # describe() calcula count, mean, stddev, min e max (também é uma Transformação que retorna DataFrame!)
    print("Resumo estatístico de pedidos.parquet:")
    df_pedidos.describe("valor_total", "status").show()

    # Sempre encerre a SparkSession ao final do script para liberar memória e recursos da JVM
    spark.stop()
    print("\nSessão Spark encerrada com sucesso!")


if __name__ == "__main__":
    main()

# =============================================================================
# EXERCÍCIOS PARA PRATICAR (Tente resolver antes de olhar o gabarito!)
# =============================================================================
# Exercício 1:
#   Leia o arquivo `dados/raw/vendas_sujas.csv` (delimitado por `,` e com cabeçalho)
#   usando `inferSchema=True`. Imprima o schema, a contagem total de linhas e as
#   10 primeiras linhas sem truncar (`truncate=False`). Repare qual tipo o Spark
#   atribuiu à coluna `valor_bruto` e por quê!
#
# Exercício 2:
#   Crie um schema explícito com `StructType`/`StructField` para o arquivo
#   `dados/raw/clientes.csv`, garantindo que `data_cadastro` seja lida já como
#   `DateType` e as demais colunas como `StringType`. Exiba o schema e 5 linhas.
#
# Exercício 3:
#   Leia `dados/raw/itens_pedido.tsv` com schema explícito e use `describe()`
#   para descobrir a quantidade mínima, máxima e média vendida por item, bem como
#   o menor e maior `preco_unitario`.
#
# Gabarito disponível em: exercicios_gabarito/gabarito_aula_01.py
