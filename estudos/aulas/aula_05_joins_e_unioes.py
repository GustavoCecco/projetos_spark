"""
AULA 05: Joins, Uniões (Union) e Otimização com Broadcast Join
==============================================================

Objetivos desta aula:
1. Dominar todos os tipos de join: inner, left, right, full, left_anti e left_semi.
2. Evitar o bug clássico de colunas duplicadas/ambíguas após joins.
3. Empilhar DataFrames com union() e unionByName(allowMissingColumns=True).
4. Entender e aplicar Broadcast Join (F.broadcast()) para evitar shuffle custoso.

Execução:
    python aulas/aula_05_joins_e_unioes.py
"""

import os
import sys

from pyspark.sql import SparkSession, functions as F

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("Aula05_Joins_e_Unioes")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # Prepara bases limpas mínimas (deduplicando clientes pela chave antes do join!)
    # DICA DE OURO: fazer join sem deduplicar a tabela dimensão causa explosão cartesiana de linhas!
    df_clientes = (
        spark.read
        .option("header", True)
        .option("sep", ";")
        .option("nullValue", "")
        .csv("dados/raw/clientes.csv")
        .dropDuplicates(["id_cliente"])
        .withColumn("nome", F.initcap(F.trim(F.regexp_replace("nome", r"\s+", " "))))
        .withColumn("estado", F.upper(F.trim("estado")))
    )
    df_pedidos = spark.read.parquet("dados/raw/pedidos.parquet")
    df_itens = (
        spark.read
        .option("header", True)
        .option("sep", "\t")
        .option("inferSchema", True)
        .csv("dados/raw/itens_pedido.tsv")
    )
    df_produtos = spark.read.option("multiLine", True).json("dados/raw/produtos.json")

    print(f"Total de clientes únicos: {df_clientes.count()}")
    print(f"Total de pedidos:         {df_pedidos.count()}")

    # =========================================================================
    # EXEMPLO 1: inner, left, right e full joins
    # =========================================================================
    # Lembrete da massa gerada pelo setup_dados.py:
    # - 10 clientes NÃO fizeram nenhum pedido.
    # - 5 pedidos têm id_cliente órfão (CLI-991..CLI-995) que não existe em clientes.csv.
    # Passar on="id_cliente" (string ou lista) evita automaticamente que `id_cliente`
    # apareça duplicada no resultado!
    print("\n=== EXEMPLO 1: Comparando inner, left, right e full joins ===")
    df_inner = df_pedidos.join(df_clientes, on="id_cliente", how="inner")
    df_left = df_pedidos.join(df_clientes, on="id_cliente", how="left")
    df_right = df_pedidos.join(df_clientes, on="id_cliente", how="right")
    df_full = df_pedidos.join(df_clientes, on="id_cliente", how="full")

    print(f"INNER (só pedidos com cliente cadastrado):            {df_inner.count()} linhas")
    print(f"LEFT  (todos os pedidos, mesmo os 5 órfãos):          {df_left.count()} linhas")
    print(f"RIGHT (todos os clientes, inclusive os sem pedido):   {df_right.count()} linhas")
    print(f"FULL  (tudo de ambos os lados):                       {df_full.count()} linhas")

    print("\nPedidos órfãos identificados via LEFT JOIN (nome é nulo):")
    df_left.filter(F.col("nome").isNull()).select("id_pedido", "id_cliente", "data_pedido", "valor_total").show()

    # =========================================================================
    # EXEMPLO 2: left_anti e left_semi (Os Joins Favoritos de Engenheiros de Dados!)
    # =========================================================================
    # - left_semi: retorna APENAS colunas da tabela da esquerda para linhas que TÊM
    #   correspondência na direita (como EXISTS no SQL), sem duplicar linhas mesmo se
    #   houver múltiplos pedidos por cliente!
    # - left_anti: retorna linhas da esquerda que NÃO TÊM correspondência na direita
    #   (como NOT EXISTS no SQL). Ideal para achar registros órfãos ou clientes inativos.
    print("\n=== EXEMPLO 2: left_semi e left_anti ===")
    clientes_com_pedidos = df_clientes.join(df_pedidos, on="id_cliente", how="left_semi")
    clientes_sem_pedidos = df_clientes.join(df_pedidos, on="id_cliente", how="left_anti")

    print(f"Clientes COM pelo menos 1 pedido (left_semi): {clientes_com_pedidos.count()}")
    print(f"Clientes SEM nenhum pedido (left_anti):       {clientes_sem_pedidos.count()}")
    clientes_sem_pedidos.select("id_cliente", "nome", "estado", "segmento").show(10, truncate=False)

    # =========================================================================
    # EXEMPLO 3: Como Evitar Colunas Duplicadas / Ambíguas em Joins
    # =========================================================================
    # Problema clássico: `df_itens` e `df_produtos` ambos possuem a coluna `preco_unitario`!
    # Se fizermos join sem cuidado, `F.col("preco_unitario")` gera erro AnalysisException (Reference is ambiguous).
    # Boas práticas:
    #   1. Selecionar/renomear colunas ANTES do join (melhor prática!).
    #   2. Ou usar aliases nos DataFrames (`df_itens.alias("i")` e `df_produtos.alias("p")`).
    print("\n=== EXEMPLO 3: Evitando Colunas Duplicadas (itens x produtos) ===")
    df_produtos_sel = df_produtos.select(
        "id_produto",
        "nome_produto",
        "categoria",
        F.col("preco_unitario").alias("preco_catalogo"),
    )
    df_itens_enriquecido = (
        df_itens
        .withColumnRenamed("preco_unitario", "preco_vendido")
        .join(df_produtos_sel, on="id_produto", how="inner")
    )
    df_itens_enriquecido.select(
        "id_item", "id_pedido", "nome_produto", "categoria",
        "quantidade", "preco_vendido", "preco_catalogo",
    ).show(8, truncate=False)

    # =========================================================================
    # EXEMPLO 4: Empilhando DataFrames com union() vs. unionByName()
    # =========================================================================
    # - union(): empilha por POSIÇÃO das colunas (perigoso se a ordem mudar!).
    # - unionByName(): empilha pelo NOME das colunas (MUITO mais seguro em produção!).
    #   Com allowMissingColumns=True, preenche automaticamente com NULL colunas faltantes.
    print("\n=== EXEMPLO 4: union() vs. unionByName(allowMissingColumns=True) ===")
    df_web = df_pedidos.filter(F.col("canal_venda") == "Web").select("id_pedido", "valor_total", "canal_venda")
    df_app = (
        df_pedidos
        .filter(F.col("canal_venda") == "App")
        # Ordem das colunas propositalmente diferente + coluna extra `forma_pagamento`
        .select("canal_venda", "id_pedido", "valor_total", "forma_pagamento")
    )

    # union() simples falharia ou misturaria colunas aqui! unionByName resolve com segurança:
    df_digital = df_web.unionByName(df_app, allowMissingColumns=True)
    print(f"Web: {df_web.count()} | App: {df_app.count()} | Digital (unionByName): {df_digital.count()}")
    df_digital.show(8, truncate=False)

    # =========================================================================
    # EXEMPLO 5: Introdução ao Broadcast Join (Otimização de Performance)
    # =========================================================================
    # Quando fazemos join de uma tabela GRANDE (fato: pedidos/itens) com uma tabela
    # PEQUENA (dimensão: produtos, ~45 linhas), envolver a tabela pequena com
    # F.broadcast(df_pequeno) envia uma cópia dela para cada executor em memória,
    # ELIMINANDO o Shuffle da tabela grande (BroadcastHashJoin)!
    print("\n=== EXEMPLO 5: Broadcast Join e Inspeção Rápida do Plano ===")
    df_join_broadcast = df_itens.join(F.broadcast(df_produtos_sel), on="id_produto", how="inner")
    print("Plano físico (procure por 'BroadcastHashJoin' abaixo):")
    df_join_broadcast.explain()
    df_join_broadcast.select("id_pedido", "nome_produto", "categoria", "quantidade").show(5, truncate=False)

    spark.stop()
    print("\nSessão Spark encerrada com sucesso!")


if __name__ == "__main__":
    main()

# =============================================================================
# EXERCÍCIOS PARA PRATICAR
# =============================================================================
# Exercício 1:
#   Use `left_anti` join entre `pedidos.parquet` e `entregas_log.jsonl` para
#   descobrir quais pedidos (que NÃO estão `CANCELADO`) ainda não possuem nenhum
#   registro de evento de entrega. Mostre a contagem e 10 exemplos.
#
# Exercício 2:
#   Faça o join entre `pedidos.parquet` (apenas `status == "ENTREGUE"` e
#   `valor_total > 0`) e `clientes.csv` (deduplicado e com `estado` limpo).
#   Calcule o faturamento total e a quantidade de pedidos por `estado` do
#   cliente, ordenando do maior faturamento para o menor.
#
# Exercício 3:
#   Junte `itens_pedido.tsv`, `pedidos.parquet` (apenas pedidos não cancelados)
#   e `produtos.json` usando `F.broadcast()` em `produtos`. Calcule a receita
#   líquida por `categoria` de produto:
#   `quantidade * preco_unitario * (1 - coalesce(desconto_pct, 0))`.
#
# Gabarito disponível em: exercicios_gabarito/gabarito_aula_05.py
