"""
AULA 06: Dados Semiestruturados — JSON Aninhado (Structs) e Arrays
==================================================================

Objetivos desta aula:
1. Ler JSON estruturado com campos aninhados (StructType) e listas (ArrayType).
2. Navegar em structs usando notação de ponto: F.col("dimensoes.peso_kg").
3. Achatar arrays com F.explode() vs. F.explode_outer() (entendendo a perda de linhas!).
4. Inspecionar arrays com F.size() e F.array_contains().
5. Reconstruir estruturas aninhadas com F.struct(), F.collect_list() e F.collect_set().

Execução:
    python aulas/aula_06_json_aninhado_e_arrays.py
"""

import os
import sys

from pyspark.sql import SparkSession, functions as F

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("Aula06_JSON_Aninhado_e_Arrays")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    df_produtos = spark.read.option("multiLine", True).json("dados/raw/produtos.json")

    print("\n=== EXEMPLO 1: Inspecionando Schema Complexo e Navegando em Structs ===")
    df_produtos.printSchema()

    # Para acessar campos dentro de um Struct, basta usar ponto: "coluna_struct.subcampo"
    # Também podemos calcular volume a partir dos subcampos diretamente!
    df_flat = df_produtos.select(
        "id_produto",
        "nome_produto",
        "categoria",
        F.col("dimensoes.peso_kg").alias("peso_kg"),
        F.col("dimensoes.altura_cm").alias("altura_cm"),
        F.col("dimensoes.largura_cm").alias("largura_cm"),
        F.round(
            F.col("dimensoes.altura_cm")
            * F.col("dimensoes.largura_cm")
            * F.col("dimensoes.profundidade_cm")
            / F.lit(1000.0),
            2,
        ).alias("volume_litros"),
        F.col("fornecedor.nome").alias("fornecedor_nome"),
        F.col("fornecedor.pais").alias("fornecedor_pais"),
    )
    df_flat.show(8, truncate=False)

    # DICA: `F.col("dimensoes.*")` expande todos os subcampos de um struct de uma vez!
    print("Atalho para expandir todos os subcampos de um struct com 'dimensoes.*':")
    df_produtos.select("id_produto", "dimensoes.*").show(5)

    # =========================================================================
    # EXEMPLO 2: Operações em Arrays — size() e array_contains()
    # =========================================================================
    # - F.size("tags"): retorna quantidade de elementos no array (retorna -1 se o array for NULL!).
    # - F.array_contains("tags", "frete_gratis"): retorna True/False (ou NULL se array for NULL).
    print("\n=== EXEMPLO 2: Inspecionando Arrays com size() e array_contains() ===")
    df_arrays = df_produtos.select(
        "id_produto",
        "nome_produto",
        "tags",
        F.size("tags").alias("qtd_tags"),
        F.array_contains("tags", "frete_gratis").alias("tem_frete_gratis"),
    )
    # Mostra especialmente os produtos com tags vazias [] ou nulas (qtd_tags <= 0)
    print("Produtos sem tags (array vazio -> size 0 | array nulo -> size -1):")
    df_arrays.filter(F.col("qtd_tags") <= 0).show(truncate=False)

    print("Produtos com a tag 'frete_gratis':")
    df_arrays.filter(F.col("tem_frete_gratis") == True).show(8, truncate=False)  # noqa: E712

    # =========================================================================
    # EXEMPLO 3: explode() vs. explode_outer() (Diferença Crítica!)
    # =========================================================================
    # - F.explode("tags"): cria 1 linha por elemento do array, mas DESCARTE silenciosamente
    #   linhas onde o array é vazio [] ou NULL!
    # - F.explode_outer("tags"): preserva linhas com array vazio [] ou NULL (como um LEFT JOIN),
    #   preenchendo a tag com NULL.
    print("\n=== EXEMPLO 3: Comparando explode() vs. explode_outer() ===")
    df_explode = df_produtos.select(
        "id_produto",
        "nome_produto",
        F.explode("tags").alias("tag"),
    )
    df_explode_outer = df_produtos.select(
        "id_produto",
        "nome_produto",
        F.explode_outer("tags").alias("tag"),
    )

    print(f"Total de produtos originais:               {df_produtos.count()}")
    print(f"Produtos únicos após explode():            {df_explode.select('id_produto').distinct().count()} (perdeu os 4 sem tags!)")
    print(f"Produtos únicos após explode_outer():      {df_explode_outer.select('id_produto').distinct().count()} (manteve todos os 45!)")

    print("\nContagem de produtos por tag (usando explode_outer):")
    (
        df_explode_outer
        .withColumn("tag", F.coalesce(F.col("tag"), F.lit("SEM_TAG")))
        .groupBy("tag")
        .agg(F.countDistinct("id_produto").alias("qtd_produtos"))
        .orderBy(F.col("qtd_produtos").desc())
        .show(truncate=False)
    )

    # =========================================================================
    # EXEMPLO 4: Criando Estruturas Complexas — struct(), collect_list(), collect_set()
    # =========================================================================
    # O caminho inverso (muito útil para gerar payloads JSON ou tabelas aninhadas no Data Lake):
    # - F.struct(col1, col2, ...): agrupa colunas em um único objeto estruturado.
    # - F.collect_list(col): agrega valores de um grupo em um array (mantém duplicatas).
    # - F.collect_set(col): agrega valores ÚNICOS de um grupo em um array (remove duplicatas).
    print("\n=== EXEMPLO 4: Construindo Estruturas com struct(), collect_list() e collect_set() ===")
    df_por_categoria = (
        df_produtos
        .withColumn(
            "resumo_item",
            F.struct(
                F.col("id_produto"),
                F.col("nome_produto"),
                F.col("preco_unitario"),
            ),
        )
        .groupBy("categoria")
        .agg(
            F.count("*").alias("qtd_produtos"),
            F.collect_set("fornecedor.pais").alias("paises_fornecedores"),
            F.collect_list("resumo_item").alias("itens_categoria"),
        )
        .orderBy("categoria")
    )
    df_por_categoria.printSchema()
    df_por_categoria.select("categoria", "qtd_produtos", "paises_fornecedores").show(truncate=False)

    # Mostra 1 linha completa com o array de structs gerado
    print("Exemplo de 1 categoria com array de structs (`itens_categoria`):")
    df_por_categoria.select("categoria", F.slice("itens_categoria", 1, 2).alias("amostra_2_itens")).show(truncate=False)

    spark.stop()
    print("\nSessão Spark encerrada com sucesso!")


if __name__ == "__main__":
    main()

# =============================================================================
# EXERCÍCIOS PARA PRATICAR
# =============================================================================
# Exercício 1:
#   Usando `dados/raw/produtos.json`, calcule por `fornecedor.pais`:
#   - Quantidade de produtos fornecidos
#   - Peso médio (`dimensoes.peso_kg`, arredondado para 2 casas)
#   - Preço médio (`preco_unitario`, arredondado para 2 casas)
#   Ordene do país com mais produtos para o menor.
#
# Exercício 2:
#   A partir de `dados/raw/produtos.json`, use `F.explode("tags")` e calcule o
#   preço médio e a quantidade de produtos para cada combinação de `(categoria, tag)`.
#   Mostre apenas combinações que tenham pelo menos 2 produtos.
#
# Exercício 3:
#   Leia `dados/raw/itens_pedido.tsv` (com `inferSchema=True`) e agrupe por
#   `id_pedido` criando:
#   - `produtos_comprados`: lista única (`collect_set`) de `id_produto`
#   - `detalhes_itens`: lista (`collect_list`) de `struct(id_produto, quantidade, preco_unitario)`
#   - `qtd_linhas_itens`: tamanho do array `detalhes_itens` usando `F.size()`
#   Exiba os 5 pedidos com mais itens (filtrando `qtd_linhas_itens >= 2`).
#
# Gabarito disponível em: exercicios_gabarito/gabarito_aula_06.py
