"""
AULA 04: Agregações, Agrupamentos, Pivot e Filtros Pós-Agregação
================================================================

Objetivos desta aula:
1. Agrupar dados com groupBy() e calcular múltiplas métricas em um único agg().
2. Usar sum(), avg(), min(), max(), count(), countDistinct() e round().
3. Criar matrizes cruzadas (tabelas dinâmicas) com pivot().
4. Aplicar filtros pós-agregação (equivalente ao HAVING do SQL).
5. Entender o impacto de Shuffle em operações de agregação.

Execução:
    python aulas/aula_04_agregacoes_e_agrupamentos.py
"""

import os
import sys

from pyspark.sql import SparkSession, functions as F

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("Aula04_Agregacoes_e_Agrupamentos")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # Lê pedidos e já remove valores nulos/negativos antes de agregar (boa prática!)
    df_pedidos = (
        spark.read.parquet("dados/raw/pedidos.parquet")
        .filter(F.col("valor_total").isNotNull() & (F.col("valor_total") > 0))
    )

    # =========================================================================
    # EXEMPLO 1: Agregação Global (sem groupBy)
    # =========================================================================
    # Chamar .agg() direto no DataFrame calcula métricas sobre a tabela inteira.
    print("\n=== EXEMPLO 1: Resumo Geral de Pedidos (Agregação Global) ===")
    df_pedidos.agg(
        F.count("*").alias("total_pedidos"),
        F.countDistinct("id_cliente").alias("clientes_unicos"),
        F.round(F.sum("valor_total"), 2).alias("faturamento_total"),
        F.round(F.avg("valor_total"), 2).alias("ticket_medio"),
        F.round(F.min("valor_total"), 2).alias("menor_pedido"),
        F.round(F.max("valor_total"), 2).alias("maior_pedido"),
    ).show(truncate=False)

    # =========================================================================
    # EXEMPLO 2: groupBy() + agg() com Múltiplas Métricas
    # =========================================================================
    # groupBy() é uma transformação WIDE (exige Shuffle: redistribui chaves iguais
    # para o mesmo executor). Usar um único .agg(...) com todas as métricas evita
    # múltiplos shuffles desnecessários!
    print("\n=== EXEMPLO 2: Métricas por Status de Pedido ===")
    df_por_status = (
        df_pedidos
        .groupBy("status")
        .agg(
            F.count("id_pedido").alias("qtd_pedidos"),
            F.countDistinct("id_cliente").alias("clientes_unicos"),
            F.round(F.sum("valor_total"), 2).alias("receita_total"),
            F.round(F.avg("valor_total"), 2).alias("ticket_medio"),
            F.round(F.min("valor_total"), 2).alias("min_valor"),
            F.round(F.max("valor_total"), 2).alias("max_valor"),
        )
        .orderBy(F.col("receita_total").desc())
    )
    df_por_status.show(truncate=False)

    # =========================================================================
    # EXEMPLO 3: Agrupamento por Múltiplas Chaves (Ano/Mês e Canal)
    # =========================================================================
    print("\n=== EXEMPLO 3: Receita por Canal de Venda e Forma de Pagamento ===")
    df_canal_pag = (
        df_pedidos
        .filter(F.col("status") != "CANCELADO")
        .groupBy("canal_venda", "forma_pagamento")
        .agg(
            F.count("*").alias("qtd_pedidos"),
            F.round(F.sum("valor_total"), 2).alias("receita_total"),
            F.round(F.avg("valor_total"), 2).alias("ticket_medio"),
        )
        .orderBy("canal_venda", F.col("receita_total").desc())
    )
    df_canal_pag.show(truncate=False)

    # =========================================================================
    # EXEMPLO 4: Filtros Pós-Agregação (Equivalente ao HAVING do SQL)
    # =========================================================================
    # No SQL:   GROUP BY id_cliente HAVING COUNT(*) >= 3 AND SUM(valor_total) > 10000
    # No Spark: basta encadear .filter() DEPOIS do .agg()!
    print("\n=== EXEMPLO 4: Clientes Frequentes com Alto Gasto (HAVING) ===")
    df_clientes_top = (
        df_pedidos
        .filter(F.col("status") != "CANCELADO")
        .groupBy("id_cliente")
        .agg(
            F.count("id_pedido").alias("qtd_pedidos"),
            F.round(F.sum("valor_total"), 2).alias("total_gasto"),
            F.round(F.avg("valor_total"), 2).alias("ticket_medio"),
        )
        # Filtro pós-agregação sobre as colunas recém-calculadas
        .filter((F.col("qtd_pedidos") >= 3) & (F.col("total_gasto") >= 10000.0))
        .orderBy(F.col("total_gasto").desc())
    )
    print(f"Clientes com >= 3 pedidos e >= R$ 10.000 gastos: {df_clientes_top.count()}")
    df_clientes_top.show(10, truncate=False)

    # =========================================================================
    # EXEMPLO 5: Tabela Dinâmica com pivot()
    # =========================================================================
    # pivot() transforma valores distintos de uma coluna em novas colunas.
    # DICA DE PERFORMANCE: sempre que você já souber os valores esperados da coluna
    # pivotada, passe a lista explicitamente (ex.: pivot("canal_venda", ["App", ...]))
    # para evitar que o Spark faça uma leitura extra só para descobrir os valores distintos!
    print("\n=== EXEMPLO 5: Pivot — Receita por Status (linhas) x Canal de Venda (colunas) ===")
    df_pivot = (
        df_pedidos
        .groupBy("status")
        .pivot("canal_venda", ["Web", "App", "Loja Fisica"])
        .agg(F.round(F.sum("valor_total"), 2))
        .na.fill(0.0)
        .orderBy("status")
    )
    df_pivot.show(truncate=False)

    # Também podemos criar agregações condicionais (estilo SUM(CASE WHEN ...)) sem pivot
    print("Agregação condicional (qtd de pedidos entregues vs cancelados por canal):")
    (
        df_pedidos
        .groupBy("canal_venda")
        .agg(
            F.count("*").alias("total_pedidos"),
            F.sum(F.when(F.col("status") == "ENTREGUE", 1).otherwise(0)).alias("qtd_entregues"),
            F.sum(F.when(F.col("status") == "CANCELADO", 1).otherwise(0)).alias("qtd_cancelados"),
        )
        .withColumn(
            "taxa_cancelamento_pct",
            F.round((F.col("qtd_cancelados") / F.col("total_pedidos")) * 100, 2),
        )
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
#   Usando `dados/raw/itens_pedido.tsv` (com `inferSchema=True`), calcule para
#   cada `id_produto`:
#   - `qtd_total_vendida` (soma de `quantidade`)
#   - `qtd_pedidos_distintos` (`countDistinct` de `id_pedido`)
#   - `preco_medio` (`avg` de `preco_unitario`, arredondado para 2 casas)
#   Exiba os 10 produtos mais vendidos (por `qtd_total_vendida` decrescente).
#
# Exercício 2:
#   Usando `dados/raw/pedidos.parquet` (apenas pedidos com `valor_total > 0`),
#   agrupe por `ano` e `mes` de `data_pedido` e calcule o total de pedidos e o
#   faturamento mensal. Filtre apenas os meses cujo faturamento ultrapassou
#   R$ 30.000 (filtro pós-agregação) e ordene por ano e mês crescentes.
#
# Exercício 3:
#   Usando `dados/raw/entregas_log.jsonl` (lembre de remover duplicatas por
#   `id_evento` antes!), crie uma tabela `pivot` mostrando a contagem de eventos
#   com `transportadora` nas linhas e `status_entrega` nas colunas. Preencha
#   valores nulos com 0.
#
# Gabarito disponível em: exercicios_gabarito/gabarito_aula_04.py
