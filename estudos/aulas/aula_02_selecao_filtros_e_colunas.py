"""
AULA 02: Seleção de Colunas, Filtros, Criação de Colunas e Ordenação
====================================================================

Objetivos desta aula:
1. Selecionar e renomear colunas com select(), F.col() e alias().
2. Filtrar linhas com filter()/where() usando operadores lógicos (&, |, ~).
3. Aplicar filtros de lista e texto com isin(), like() e contains().
4. Criar, alterar, renomear e remover colunas com withColumn(), F.lit(),
   withColumnRenamed() e drop().
5. Obter valores únicos com distinct() e ordenar com orderBy()/sort().

Execução:
    python aulas/aula_02_selecao_filtros_e_colunas.py
"""

import os
import sys

from pyspark.sql import SparkSession, functions as F

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("Aula02_Selecao_Filtros_e_Colunas")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    df_pedidos = spark.read.parquet("dados/raw/pedidos.parquet")
    df_produtos = spark.read.option("multiLine", True).json("dados/raw/produtos.json")

    # =========================================================================
    # EXEMPLO 1: select(), F.col() e alias()
    # =========================================================================
    # DataFrames no Spark são IMUTÁVEIS: cada transformação retorna um NOVO DataFrame.
    # Usar F.col("nome") permite encadear expressões como .alias(), operações matemáticas, etc.
    print("\n=== EXEMPLO 1: select(), F.col() e alias() ===")
    df_selecao = df_pedidos.select(
        F.col("id_pedido"),
        F.col("data_pedido").alias("dt_pedido"),
        F.col("valor_total").alias("valor_brl"),
        "status",  # Strings simples também funcionam quando não há transformação
    )
    df_selecao.show(5, truncate=False)

    # =========================================================================
    # EXEMPLO 2: filter() / where() com operadores lógicos (&, |, ~)
    # =========================================================================
    # filter() e where() são exatamente sinônimos (where existe para quem vem do SQL).
    # REGRA DE OURO: em PySpark, SEMPRE use &, | e ~ (NUNCA and, or, not do Python)
    # e SEMPRE envolva cada condição entre parênteses por causa da precedência de operadores!
    print("\n=== EXEMPLO 2: filter() e where() com &, | e ~ ===")
    df_filtrados = df_pedidos.filter(
        (F.col("valor_total") >= 2000.0)
        & (F.col("status") == "ENTREGUE")
        & ~(F.col("forma_pagamento") == "BOLETO")
    )
    print(f"Pedidos ENTREGUES >= R$ 2.000 (exceto BOLETO): {df_filtrados.count()}")
    df_filtrados.show(5, truncate=False)

    # Também é possível combinar condições com OU (|) usando where()
    df_pix_ou_app = df_pedidos.where(
        (F.col("forma_pagamento") == "PIX") | (F.col("canal_venda") == "App")
    )
    print(f"Pedidos via PIX ou App: {df_pix_ou_app.count()}")

    # =========================================================================
    # EXEMPLO 3: isin(), contains() e like()
    # =========================================================================
    # - isin(...): equivale ao operador IN do SQL.
    # - contains("texto"): verifica substring (case-sensitive).
    # - like("padrao%"): usa curingas SQL (% = vários caracteres, _ = 1 caractere).
    print("\n=== EXEMPLO 3: Filtros com isin(), contains() e like() ===")
    df_em_aberto = df_pedidos.filter(F.col("status").isin("PROCESSANDO", "ENVIADO"))
    print(f"Pedidos em aberto (PROCESSANDO ou ENVIADO): {df_em_aberto.count()}")

    df_notebooks_e_monitores = df_produtos.filter(
        F.col("nome_produto").contains("Notebook") | F.col("nome_produto").like("Monitor%")
    ).select("id_produto", "nome_produto", "categoria", "preco_unitario")
    df_notebooks_e_monitores.show(truncate=False)

    # =========================================================================
    # EXEMPLO 4: withColumn(), F.lit(), withColumnRenamed() e drop()
    # =========================================================================
    # - withColumn("col", expr): cria uma nova coluna ou sobrescreve se o nome já existir.
    # - F.lit(valor): injeta um valor constante (literal) em todas as linhas.
    # - withColumnRenamed("antigo", "novo"): renomeia sem precisar listar todas as colunas.
    # - drop("col1", "col2"): remove colunas desnecessárias.
    print("\n=== EXEMPLO 4: withColumn(), F.lit(), withColumnRenamed() e drop() ===")
    df_enriquecido = (
        df_pedidos
        .filter(F.col("valor_total").isNotNull() & (F.col("valor_total") > 0))
        .withColumn("moeda", F.lit("BRL"))
        .withColumn("taxa_plataforma", F.round(F.col("valor_total") * F.lit(0.05), 2))
        .withColumn("valor_liquido", F.round(F.col("valor_total") - F.col("taxa_plataforma"), 2))
        .withColumnRenamed("canal_venda", "origem_venda")
        .drop("forma_pagamento")
    )
    df_enriquecido.show(5, truncate=False)

    # =========================================================================
    # EXEMPLO 5: distinct() e orderBy() / sort()
    # =========================================================================
    # - distinct(): remove linhas completamente iguais (operação com shuffle!).
    # - orderBy() e sort() são sinônimos. Use .desc() ou .asc() em F.col().
    print("\n=== EXEMPLO 5: distinct() e orderBy() / sort() ===")
    print("Combinações únicas de status e canal_venda:")
    df_pedidos.select("status", "canal_venda").distinct().orderBy("status", "canal_venda").show()

    print("Top 5 pedidos de maior valor (ordenando por valor_total DESC e data_pedido ASC):")
    (
        df_pedidos
        .filter(F.col("valor_total").isNotNull())
        .select("id_pedido", "id_cliente", "data_pedido", "valor_total", "status")
        .orderBy(F.col("valor_total").desc(), F.col("data_pedido").asc())
        .show(5, truncate=False)
    )

    spark.stop()
    print("\nSessão Spark encerrada com sucesso!")


if __name__ == "__main__":
    main()

# =============================================================================
# EXERCÍCIOS PARA PRATICAR
# =============================================================================
# Exercício 1:
#   A partir de `dados/raw/produtos.json` (lembre de multiLine=True), filtre
#   apenas produtos ativos (`ativo == True`) das categorias "Eletronicos" ou
#   "Perifericos" com `preco_unitario` entre 200 e 2500. Mostre `id_produto`,
#   `nome_produto`, `categoria` e `preco_unitario` ordenados do mais caro para
#   o mais barato.
#
# Exercício 2:
#   A partir de `dados/raw/itens_pedido.tsv` (com inferSchema=True), crie duas
#   novas colunas:
#   - `valor_bruto_item` = `quantidade * preco_unitario`
#   - `origem_dados` = valor constante `"erp_ecommerce"` (usando `F.lit`)
#   Renomeie `quantidade` para `qtd_vendida`, remova `desconto_pct` e exiba os
#   10 itens de maior `valor_bruto_item`.
#
# Exercício 3:
#   A partir de `dados/raw/pedidos.parquet`, liste todas as formas de pagamento
#   distintas usadas em pedidos `CANCELADO` cujo `valor_total` seja maior que 500.
#
# Gabarito disponível em: exercicios_gabarito/gabarito_aula_02.py
