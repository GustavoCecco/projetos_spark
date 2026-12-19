"""
AULA 08: Escrita de Dados, Particionamento, Otimização e Mini-ETL (Medallion)
=============================================================================

Objetivos desta aula:
1. Gravar DataFrames em Parquet, CSV e JSON usando modos de escrita
   (overwrite, append, ignore, error).
2. Organizar dados em disco com partitionBy() (Partition Pruning).
3. Entender a diferença entre repartition() (shuffle completo) e coalesce()
   (reduz partições sem shuffle).
4. Usar cache() / unpersist() e explain() para inspecionar o plano de execução.
5. Construir um Mini-Pipeline ETL completo na Arquitetura Medallion
   (Bronze -> Silver -> Gold) usando os arquivos gerados em dados/raw/.

Nota para Windows:
    A escrita de arquivos pelo Spark no Windows requer `HADOOP_HOME` apontando
    para uma pasta com `bin/winutils.exe` e `bin/hadoop.dll` (veja o README.md).

Execução:
    python aulas/aula_08_escrita_particionamento_e_mini_etl.py
"""

import os
import sys

from pyspark.sql import SparkSession, functions as F

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


def main() -> None:
    os.makedirs("dados/output", exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("Aula08_Escrita_Particionamento_e_MiniETL")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        # =====================================================================
        # EXEMPLO 1: Modos de Escrita (overwrite, append, ignore, error) e Formatos
        # =====================================================================
        # Modos de escrita disponíveis no DataFrameWriter:
        # - "overwrite": apaga o destino anterior e grava tudo de novo (idempotente!).
        # - "append":    adiciona novos arquivos ao diretório existente.
        # - "ignore":    se o diretório já existir, não faz nada (sem erro).
        # - "error" / "errorifexists" (padrão): lança exceção se o destino já existir.
        print("\n=== EXEMPLO 1: Gravando em Parquet, CSV e JSON ===")
        df_pedidos = spark.read.parquet("dados/raw/pedidos.parquet")
        df_amostra = df_pedidos.limit(20)

        (
            df_amostra.write
            .mode("overwrite")
            .parquet("dados/output/aula_08_formatos/pedidos_parquet")
        )
        (
            df_amostra.coalesce(1).write
            .mode("overwrite")
            .option("header", True)
            .option("sep", ";")
            .csv("dados/output/aula_08_formatos/pedidos_csv")
        )
        (
            df_amostra.coalesce(1).write
            .mode("overwrite")
            .json("dados/output/aula_08_formatos/pedidos_json")
        )
        # Demonstração do modo "ignore" (não sobrescreve nem falha se já existe)
        df_amostra.write.mode("ignore").parquet("dados/output/aula_08_formatos/pedidos_parquet")
        print("Arquivos gravados com sucesso em: dados/output/aula_08_formatos")

        # =====================================================================
        # EXEMPLO 2: repartition() vs. coalesce()
        # =====================================================================
        # - repartition(N): pode AUMENTAR ou DIMINUIR partições, mas dispara um
        #   SHUFFLE completo pela rede para balancear os dados igualmente.
        # - coalesce(N): só DIMINUI partições, evitando shuffle completo (apenas
        #   junta partições vizinhas). Muito usado antes de gravar arquivos pequenos!
        print("\n=== EXEMPLO 2: Diferença entre repartition() e coalesce() ===")
        df_rep = df_pedidos.repartition(6)
        df_coal = df_rep.coalesce(2)
        print(f"Partições originais:        {df_pedidos.rdd.getNumPartitions()}")
        print(f"Após repartition(6):        {df_rep.rdd.getNumPartitions()} (com shuffle)")
        print(f"Após coalesce(2):           {df_coal.rdd.getNumPartitions()} (sem shuffle completo)")

        # =====================================================================
        # EXEMPLO 3: cache() e explain() — Inspecionando o Plano de Execução
        # =====================================================================
        # - cache(): guarda o DataFrame em memória após a PRIMEIRA ação, evitando
        #   reprocessar leituras/joins caros quando o DataFrame é reutilizado várias vezes.
        #   Sempre chame unpersist() quando não precisar mais dele!
        # - explain("formatted"): mostra o plano físico otimizado pelo Catalyst.
        print("\n=== EXEMPLO 3: Usando explain() e cache() ===")
        df_pedidos_validos = (
            df_pedidos
            .filter(F.col("valor_total").isNotNull() & (F.col("valor_total") > 0))
            .withColumn("ano", F.year("data_pedido"))
            .withColumn("mes", F.month("data_pedido"))
            .cache()
        )
        # Primeira ação materializa o cache
        total_validos = df_pedidos_validos.count()
        print(f"Pedidos válidos cacheados em memória: {total_validos}")

        print("\nPlano físico formatado (explain('formatted')) de uma agregação:")
        df_pedidos_validos.groupBy("ano", "status").agg(F.sum("valor_total").alias("receita")).explain("formatted")

        # =====================================================================
        # EXEMPLO 4: Escrita Particionada em Disco (partitionBy)
        # =====================================================================
        # partitionBy("ano", "status") cria subpastas estilo Hive:
        #   .../pedidos_particionados/ano=2025/status=ENTREGUE/part-00000...parquet
        # Benefício: quando outra query filtra `WHERE ano = 2025`, o Spark lê APENAS
        # a pasta ano=2025 (Partition Pruning), ignorando o resto do Data Lake!
        print("\n=== EXEMPLO 4: Escrita Particionada com partitionBy('ano', 'status') ===")
        dir_particionado = "dados/output/aula_08_pedidos_particionados"
        (
            df_pedidos_validos
            .coalesce(1)
            .write
            .mode("overwrite")
            .partitionBy("ano", "status")
            .parquet(dir_particionado)
        )
        # Lista as subpastas criadas pelo partitionBy
        subpastas = sorted(
            os.path.relpath(raiz, dir_particionado).replace("\\", "/")
            for raiz, _, _ in os.walk(dir_particionado)
            if raiz != dir_particionado
        )
        print("Pastas de partição criadas:")
        for sp in subpastas[:10]:
            print(f"  - {sp}")

        df_pedidos_validos.unpersist()

        # =====================================================================
        # EXEMPLO 5: MINI-PIPELINE ETL COMPLETO (BRONZE -> SILVER -> GOLD)
        # =====================================================================
        print("\n=== EXEMPLO 5: Mini-Pipeline Medallion (Bronze -> Silver -> Gold) ===")

        # --- CAMADA BRONZE (Ingestão bruta + metadados de auditoria, sem alterar valores) ---
        print("[1/3] Processando camada BRONZE...")
        ts_ingestao = F.current_timestamp()

        bronze_clientes = (
            spark.read.option("header", True).option("sep", ";").option("nullValue", "")
            .csv("dados/raw/clientes.csv")
            .withColumn("_ingested_at", ts_ingestao)
        )
        bronze_pedidos = (
            spark.read.parquet("dados/raw/pedidos.parquet")
            .withColumn("_ingested_at", ts_ingestao)
        )
        bronze_itens = (
            spark.read.option("header", True).option("sep", "\t").option("inferSchema", True)
            .csv("dados/raw/itens_pedido.tsv")
            .withColumn("_ingested_at", ts_ingestao)
        )
        bronze_produtos = (
            spark.read.option("multiLine", True).json("dados/raw/produtos.json")
            .withColumn("_ingested_at", ts_ingestao)
        )

        bronze_clientes.write.mode("overwrite").parquet("dados/output/mini_lakehouse/bronze/clientes")
        bronze_pedidos.write.mode("overwrite").parquet("dados/output/mini_lakehouse/bronze/pedidos")
        bronze_itens.write.mode("overwrite").parquet("dados/output/mini_lakehouse/bronze/itens_pedido")
        bronze_produtos.write.mode("overwrite").parquet("dados/output/mini_lakehouse/bronze/produtos")

        # --- CAMADA SILVER (Limpeza, deduplicação, padronização e tipagem) ---
        print("[2/3] Processando camada SILVER...")
        silver_clientes = (
            spark.read.parquet("dados/output/mini_lakehouse/bronze/clientes")
            .dropDuplicates(["id_cliente"])
            .withColumn("nome", F.initcap(F.trim(F.regexp_replace("nome", r"\s+", " "))))
            .withColumn("cidade", F.trim("cidade"))
            .withColumn("estado", F.upper(F.trim("estado")))
            .na.fill({"email": "nao_informado", "segmento": "Varejo"})
        )
        silver_pedidos = (
            spark.read.parquet("dados/output/mini_lakehouse/bronze/pedidos")
            .filter(F.col("valor_total").isNotNull() & (F.col("valor_total") > 0))
            .withColumn("ano_pedido", F.year("data_pedido"))
            .withColumn("mes_pedido", F.month("data_pedido"))
        )
        silver_itens = (
            spark.read.parquet("dados/output/mini_lakehouse/bronze/itens_pedido")
            .na.fill({"desconto_pct": 0.0})
            .withColumn(
                "valor_liquido_item",
                F.round(F.col("quantidade") * F.col("preco_unitario") * (F.lit(1.0) - F.col("desconto_pct")), 2),
            )
        )
        silver_produtos = (
            spark.read.parquet("dados/output/mini_lakehouse/bronze/produtos")
            .select(
                "id_produto",
                "nome_produto",
                "categoria",
                "preco_unitario",
                "ativo",
                F.col("dimensoes.peso_kg").alias("peso_kg"),
                F.col("fornecedor.pais").alias("pais_fornecedor"),
            )
        )

        silver_clientes.write.mode("overwrite").parquet("dados/output/mini_lakehouse/silver/clientes")
        silver_pedidos.write.mode("overwrite").partitionBy("ano_pedido").parquet("dados/output/mini_lakehouse/silver/pedidos")
        silver_itens.write.mode("overwrite").parquet("dados/output/mini_lakehouse/silver/itens_pedido")
        silver_produtos.write.mode("overwrite").parquet("dados/output/mini_lakehouse/silver/produtos")

        # --- CAMADA GOLD (Tabelas analíticas prontas para BI / Dashboards) ---
        print("[3/3] Processando camada GOLD...")
        s_ped = spark.read.parquet("dados/output/mini_lakehouse/silver/pedidos").filter(F.col("status") != "CANCELADO")
        s_cli = spark.read.parquet("dados/output/mini_lakehouse/silver/clientes")
        s_itm = spark.read.parquet("dados/output/mini_lakehouse/silver/itens_pedido")
        s_prd = spark.read.parquet("dados/output/mini_lakehouse/silver/produtos")

        # Gold 1: Faturamento por Ano, Estado e Categoria de Produto
        gold_vendas_estado_categoria = (
            s_itm
            .join(s_ped.select("id_pedido", "id_cliente", "ano_pedido", "canal_venda"), on="id_pedido", how="inner")
            .join(F.broadcast(s_cli.select("id_cliente", "estado", "segmento")), on="id_cliente", how="left")
            .join(F.broadcast(s_prd.select("id_produto", "categoria")), on="id_produto", how="inner")
            .na.fill({"estado": "DESCONHECIDO"})
            .groupBy("ano_pedido", "estado", "categoria")
            .agg(
                F.countDistinct("id_pedido").alias("qtd_pedidos"),
                F.sum("quantidade").alias("qtd_itens_vendidos"),
                F.round(F.sum("valor_liquido_item"), 2).alias("receita_liquida"),
            )
            .orderBy("ano_pedido", F.col("receita_liquida").desc())
        )

        dir_gold = "dados/output/mini_lakehouse/gold/vendas_estado_categoria"
        (
            gold_vendas_estado_categoria
            .coalesce(1)
            .write
            .mode("overwrite")
            .partitionBy("ano_pedido")
            .parquet(dir_gold)
        )

        print("\nAmostra da tabela GOLD (vendas_estado_categoria):")
        spark.read.parquet(dir_gold).orderBy(F.col("receita_liquida").desc()).show(12, truncate=False)
        print("Mini-Lakehouse completo salvo em: dados/output/mini_lakehouse")

    except Exception as exc:
        if os.name == "nt" and ("HADOOP_HOME" in str(exc) or "UnsatisfiedLinkError" in str(exc)):
            print("\n[ATENÇÃO - WINDOWS] Para gravar arquivos com Spark no Windows, configure HADOOP_HOME")
            print("com winutils.exe e hadoop.dll em C:\\hadoop\\bin (instruções completas no README.md).")
        raise
    finally:
        spark.stop()
        print("\nSessão Spark encerrada com sucesso!")


if __name__ == "__main__":
    main()

# =============================================================================
# EXERCÍCIOS PARA PRATICAR
# =============================================================================
# Exercício 1:
#   Crie uma tabela GOLD adicional chamada `gold/performance_transportadoras`
#   a partir de `entregas_log.jsonl` (deduplicado) + `pedidos.parquet`.
#   Calcule por `transportadora`: total de pedidos atendidos, total de eventos
#   com status `"ATRASADO"` e taxa de atraso (%). Salve em Parquet (mode="overwrite")
#   em `dados/output/exercicios_aula_08/performance_transportadoras`.
#
# Exercício 2:
#   Pegue `dados/raw/vendas_sujas.csv`, aplique a limpeza da Aula 03 (remover
#   duplicatas por `id_venda`, limpar `valor_bruto` e `data_venda`, descartar
#   inválidos) e salve o resultado limpo em Parquet particionado por `ano_venda`
#   em `dados/output/exercicios_aula_08/vendas_limpas_parquet`. Depois, leia de
#   volta filtrando apenas `ano_venda == 2025` e execute `.explain()` para
#   observar o Partition Pruning (PartitionFilters).
#
# Exercício 3:
#   Exporte um relatório resumo de faturamento por `canal_venda` e `status`
#   em um único arquivo CSV (`coalesce(1)`) com separador `;` e cabeçalho em
#   `dados/output/exercicios_aula_08/relatorio_canal_status_csv`.
#
# Gabarito disponível em: exercicios_gabarito/gabarito_aula_08.py
