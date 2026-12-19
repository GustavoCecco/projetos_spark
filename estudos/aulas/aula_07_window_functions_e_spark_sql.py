"""
AULA 07: Window Functions (Funções de Janela) e Spark SQL
=========================================================

Objetivos desta aula:
1. Entender a diferença entre groupBy (colapsa linhas) e Window Functions (mantém
   todas as linhas adicionando cálculos por partição).
2. Usar Window.partitionBy().orderBy() com row_number(), rank() e dense_rank().
3. Comparar linhas anteriores/posteriores com lag() e lead().
4. Calcular soma acumulada (running total) com rowsBetween(Window.unboundedPreceding, 0).
5. Criar Views Temporárias (createOrReplaceTempView) e consultar com spark.sql().
6. Saber quando combinar Spark SQL com a DataFrame API no mesmo pipeline.

Execução:
    python aulas/aula_07_window_functions_e_spark_sql.py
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
        .appName("Aula07_WindowFunctions_e_SparkSQL")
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
    df_entregas = (
        spark.read.json("dados/raw/entregas_log.jsonl")
        .dropDuplicates(["id_evento"])
        .withColumn("ts_evento", F.to_timestamp("timestamp_evento", "yyyy-MM-dd HH:mm:ss"))
    )

    # =========================================================================
    # EXEMPLO 1: row_number(), rank() e dense_rank() — Top N por Grupo
    # =========================================================================
    # Pergunta clássica de entrevista e dia a dia:
    # "Quais são os 2 produtos mais caros de CADA categoria?"
    # Diferença entre funções de ranking quando há empates:
    # - row_number(): 1, 2, 3, 4 (sempre único, desempate arbitrário)
    # - rank():       1, 2, 2, 4 (pula o número após empate)
    # - dense_rank(): 1, 2, 2, 3 (não pula números)
    print("\n=== EXEMPLO 1: Top 2 Produtos Mais Caros por Categoria ===")
    janela_cat = Window.partitionBy("categoria").orderBy(F.col("preco_unitario").desc())

    df_ranking = (
        df_produtos
        .select("categoria", "id_produto", "nome_produto", "preco_unitario")
        .withColumn("row_num", F.row_number().over(janela_cat))
        .withColumn("rk", F.rank().over(janela_cat))
        .withColumn("dense_rk", F.dense_rank().over(janela_cat))
    )
    df_ranking.filter(F.col("row_num") <= 2).orderBy("categoria", "row_num").show(20, truncate=False)

    # =========================================================================
    # EXEMPLO 2: lag() e lead() — Comparando Eventos Consecutivos
    # =========================================================================
    # Em entregas_log.jsonl, cada pedido tem vários eventos logísticos em ordem temporal.
    # Com lag() podemos pegar o timestamp do evento ANTERIOR do mesmo pedido e calcular
    # exatamente quantas horas se passaram entre uma etapa e outra!
    print("\n=== EXEMPLO 2: lag() e lead() na Linha do Tempo de Entregas ===")
    janela_entrega = Window.partitionBy("id_pedido").orderBy("ts_evento")

    df_timeline = (
        df_entregas
        .withColumn("etapa_anterior", F.lag("status_entrega", 1).over(janela_entrega))
        .withColumn("ts_anterior", F.lag("ts_evento", 1).over(janela_entrega))
        .withColumn("proxima_etapa", F.lead("status_entrega", 1).over(janela_entrega))
        .withColumn(
            "horas_desde_etapa_anterior",
            F.round(
                (F.unix_timestamp("ts_evento") - F.unix_timestamp("ts_anterior")) / F.lit(3600.0),
                2,
            ),
        )
        .select(
            "id_pedido", "status_entrega", "etapa_anterior",
            "proxima_etapa", "ts_evento", "horas_desde_etapa_anterior",
        )
        .orderBy("id_pedido", "ts_evento")
    )
    df_timeline.show(12, truncate=False)

    # =========================================================================
    # EXEMPLO 3: Soma Acumulada (Running Total) e Participação Percentual
    # =========================================================================
    # Para soma acumulada mês a mês, definimos explicitamente o frame da janela:
    # rowsBetween(Window.unboundedPreceding, Window.currentRow)
    print("\n=== EXEMPLO 3: Faturamento Mensal + Soma Acumulada no Ano ===")
    df_mensal = (
        df_pedidos
        .filter(F.col("status") != "CANCELADO")
        .withColumn("ano", F.year("data_pedido"))
        .withColumn("mes", F.month("data_pedido"))
        .groupBy("ano", "mes")
        .agg(F.round(F.sum("valor_total"), 2).alias("receita_mes"))
    )

    janela_acumulada = (
        Window.partitionBy("ano")
        .orderBy("mes")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    janela_ano_inteiro = Window.partitionBy("ano")

    df_evolucao = (
        df_mensal
        .withColumn("receita_acumulada_ano", F.round(F.sum("receita_mes").over(janela_acumulada), 2))
        .withColumn("receita_total_ano", F.round(F.sum("receita_mes").over(janela_ano_inteiro), 2))
        .withColumn(
            "participacao_ano_pct",
            F.round((F.col("receita_mes") / F.col("receita_total_ano")) * 100, 2),
        )
        .orderBy("ano", "mes")
    )
    df_evolucao.show(20, truncate=False)

    # =========================================================================
    # EXEMPLO 4: Spark SQL com createOrReplaceTempView()
    # =========================================================================
    # IMPORTANTE: Spark SQL e DataFrame API compilam para o MESMO plano físico no
    # Catalyst Optimizer — a performance é IDÊNTICA!
    # Quando usar cada um?
    # - Spark SQL: excelente para queries analíticas complexas com CTEs, CASE WHEN
    #   extensos, múltiplos joins legíveis para analistas de BI/Analytics.
    # - DataFrame API: excelente para pipelines parametrizáveis, loops de colunas,
    #   reaproveitamento de funções Python e testes unitários.
    # Melhor dos dois mundos: combine ambos no mesmo script!
    print("\n=== EXEMPLO 4: Consultas com Spark SQL (TempView + CTE + Window) ===")
    df_pedidos.createOrReplaceTempView("vw_pedidos")
    df_entregas.createOrReplaceTempView("vw_entregas")

    query_sql = """
        WITH ultimo_evento AS (
            SELECT
                id_pedido,
                transportadora,
                status_entrega,
                ts_evento,
                ROW_NUMBER() OVER (PARTITION BY id_pedido ORDER BY ts_evento DESC) AS rn
            FROM vw_entregas
        )
        SELECT
            e.transportadora,
            e.status_entrega AS ultimo_status_logistica,
            COUNT(DISTINCT p.id_pedido) AS qtd_pedidos,
            ROUND(SUM(p.valor_total), 2) AS valor_total_transportado
        FROM vw_pedidos p
        INNER JOIN ultimo_evento e
            ON p.id_pedido = e.id_pedido
        WHERE e.rn = 1
        GROUP BY e.transportadora, e.status_entrega
        ORDER BY e.transportadora, qtd_pedidos DESC
    """
    df_resultado_sql = spark.sql(query_sql)
    df_resultado_sql.show(20, truncate=False)

    # Combinando SQL -> DataFrame API: o retorno de spark.sql() É um DataFrame comum!
    print("Encadeando DataFrame API diretamente sobre o resultado do spark.sql():")
    (
        df_resultado_sql
        .filter(F.col("ultimo_status_logistica") == "ENTREGUE")
        .withColumn("ticket_medio_entrega", F.round(F.col("valor_total_transportado") / F.col("qtd_pedidos"), 2))
        .orderBy(F.col("valor_total_transportado").desc())
        .show(truncate=False)
    )

    spark.stop()
    print("\nSessão Spark encerrada com sucesso!")


if __name__ == "__main__":
    main()

# =============================================================================
# EXERCÍCIOS PARA PRATICAR
# =============================================================================
# Exercício 1:
#   Usando Window Functions em `dados/raw/pedidos.parquet` (apenas pedidos com
#   `valor_total > 0`), descubra para cada `id_cliente` qual foi o seu PRIMEIRO
#   pedido (`data_pedido` mais antiga) e qual foi o seu ÚLTIMO pedido.
#   Dica: use `row_number()` ordenado por `data_pedido` ASC para achar o primeiro.
#   Mostre os 10 primeiros clientes (ordenados por `id_cliente`).
#
# Exercício 2:
#   Usando `lag()` em `dados/raw/pedidos.parquet` (filtrando `status != "CANCELADO"`
#   e `valor_total > 0`), calcule para cada cliente o número de dias entre um pedido
#   e o pedido anterior (`datediff(data_pedido, data_pedido_anterior)`).
#   Exiba apenas linhas onde o cliente já tinha um pedido anterior (ou seja,
#   `dias_entre_pedidos` não nulo), mostrando os 12 primeiros registros.
#
# Exercício 3:
#   Crie uma TempView `vw_produtos` a partir de `dados/raw/produtos.json` e escreva
#   uma query em `spark.sql()` que retorne, para cada `categoria`, o nome do
#   produto mais barato e o nome do produto mais caro (ou o ranking completo dos
#   3 mais baratos por categoria usando CTE + `ROW_NUMBER()`).
#
# Gabarito disponível em: exercicios_gabarito/gabarito_aula_07.py
