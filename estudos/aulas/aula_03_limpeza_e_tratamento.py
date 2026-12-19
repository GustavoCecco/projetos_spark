"""
AULA 03: Limpeza e Tratamento de Dados (Data Cleaning)
======================================================

Objetivos desta aula:
1. Tratar valores nulos com isNull(), na.drop(), na.fill() e F.coalesce().
2. Remover duplicatas com dropDuplicates() (linha inteira e por chave de negócio).
3. Limpar e padronizar strings com trim(), upper(), lower(), initcap(),
   regexp_replace() e split().
4. Converter valores monetários em texto ("R$ 1.250,50") para DoubleType com cast().
5. Tratar datas inconsistentes com to_date(), to_timestamp(), date_format(),
   datediff(), year() e month().
6. Criar regras de negócio condicionais com F.when() e .otherwise().

Execução:
    python aulas/aula_03_limpeza_e_tratamento.py
"""

import os
import sys

from pyspark.sql import SparkSession, functions as F, types as T

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("Aula03_Limpeza_e_Tratamento")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        # Define política LEGACY apenas se necessário; aqui usaremos try/coalesce com formatos explícitos
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # Carrega o arquivo propositalmente bagunçado
    df_sujo = (
        spark.read
        .option("header", True)
        .option("sep", ",")
        # Trata strings vazias "" como null automaticamente na leitura
        .option("nullValue", "")
        .csv("dados/raw/vendas_sujas.csv")
    )

    print("\n=== EXEMPLO 1: Diagnóstico Inicial de Nulos e Duplicatas ===")
    total_inicial = df_sujo.count()
    print(f"Total de linhas brutas em vendas_sujas.csv: {total_inicial}")
    df_sujo.show(10, truncate=False)

    # Conta quantos nulos existem em cada coluna de uma só vez (padrão sênior!)
    contagem_nulos = df_sujo.select([
        F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c)
        for c in df_sujo.columns
    ])
    print("Quantidade de nulos por coluna:")
    contagem_nulos.show()

    # =========================================================================
    # EXEMPLO 2: Remoção de Duplicatas (dropDuplicates)
    # =========================================================================
    # - dropDuplicates() sem argumentos: remove apenas linhas 100% idênticas.
    # - dropDuplicates(["id_venda"]): garante unicidade pela chave de negócio!
    print("\n=== EXEMPLO 2: Remoção de Duplicatas ===")
    df_sem_dup_exata = df_sujo.dropDuplicates()
    df_dedup = df_sujo.dropDuplicates(["id_venda"])
    print(f"Linhas originais:                {total_inicial}")
    print(f"Sem duplicatas 100% exatas:      {df_sem_dup_exata.count()}")
    print(f"Sem duplicatas por id_venda:     {df_dedup.count()}")

    # =========================================================================
    # EXEMPLO 3: Limpeza de Strings (trim, upper, lower, regexp_replace, split)
    # =========================================================================
    # - regexp_replace(col, r"\s+", " "): colapsa múltiplos espaços internos em 1 espaço.
    # - trim(): remove espaços nas extremidades.
    # - initcap() / upper() / lower(): padronizam capitalização.
    # - split(): divide texto em array (ex.: extrair primeiro nome do cliente).
    print("\n=== EXEMPLO 3: Padronização de Strings e split() ===")
    df_texto_limpo = (
        df_dedup
        .withColumn(
            "cliente_nome",
            F.initcap(F.trim(F.regexp_replace(F.col("cliente_nome"), r"\s+", " "))),
        )
        .withColumn("primeiro_nome", F.split(F.col("cliente_nome"), " ").getItem(0))
        .withColumn("categoria_produto", F.initcap(F.trim(F.col("categoria_produto"))))
        .withColumn("uf", F.upper(F.trim(F.col("uf"))))
        # Transforma UF inválida "XX" em nulo para tratamento uniforme
        .withColumn("uf", F.when(F.col("uf") == "XX", F.lit(None)).otherwise(F.col("uf")))
    )
    df_texto_limpo.select("id_venda", "cliente_nome", "primeiro_nome", "categoria_produto", "uf").show(10, truncate=False)

    # =========================================================================
    # EXEMPLO 4: Conversão de Valores Monetários ("R$ 1.250,50") com cast()
    # =========================================================================
    # Temos dois formatos misturados em `valor_bruto`:
    #   - Padrão BR: "R$ 1.250,50" -> remover "R$", espaços, ponto de milhar e trocar "," por "."
    #   - Padrão US: "450.00"      -> já está com ponto decimal
    #   - Lixo:      "N/A" ou null -> deve virar null ao converter para DoubleType
    print("\n=== EXEMPLO 4: Conversão de Moeda e Desconto com regexp_replace() + cast() ===")
    valor_sem_moeda = F.trim(F.regexp_replace(F.col("valor_bruto"), r"R\$|\s", ""))

    # Se contém vírgula, é formato BR ("1.250,50"): tira "." e troca "," por "."
    valor_normalizado = F.when(
        valor_sem_moeda.contains(","),
        F.regexp_replace(F.regexp_replace(valor_sem_moeda, r"\.", ""), ",", "."),
    ).otherwise(valor_sem_moeda)

    # cast(DoubleType()) converte strings numéricas válidas e transforma lixo ("N/A") em NULL
    df_numerico = (
        df_texto_limpo
        .withColumn("valor_bruto_num", valor_normalizado.cast(T.DoubleType()))
        .withColumn(
            "desconto_pct",
            (
                F.regexp_replace(F.col("desconto"), r"%", "").cast(T.DoubleType()) / F.lit(100.0)
            ),
        )
    )
    df_numerico.select("id_venda", "valor_bruto", "valor_bruto_num", "desconto", "desconto_pct").show(12, truncate=False)

    # =========================================================================
    # EXEMPLO 5: Datas Inconsistentes (to_date, date_format, datediff, year, month)
    # =========================================================================
    # Em `vendas_sujas.csv`, existem 4 formatos de data misturados:
    #   yyyy-MM-dd | dd/MM/yyyy | yyyy/MM/dd | dd-MM-yyyy
    # Estratégia clássica em PySpark: tentar cada formato com to_date() e usar
    # F.coalesce() para pegar o primeiro resultado não nulo!
    # (No Spark 3.5+, precisamos de spark.sql.ansi.enabled=false [padrão] para to_date
    # retornar null em formatos que não casam, ou usar regex antes.)
    print("\n=== EXEMPLO 5: Parsing de Múltiplos Formatos de Data e Funções Temporais ===")
    dt_limpa = F.trim(F.col("data_venda"))
    data_parseada = F.coalesce(
        F.when(dt_limpa.rlike(r"^\d{4}-\d{2}-\d{2}$"), F.to_date(dt_limpa, "yyyy-MM-dd")),
        F.when(dt_limpa.rlike(r"^\d{2}/\d{2}/\d{4}$"), F.to_date(dt_limpa, "dd/MM/yyyy")),
        F.when(dt_limpa.rlike(r"^\d{4}/\d{2}/\d{2}$"), F.to_date(dt_limpa, "yyyy/MM/dd")),
        F.when(dt_limpa.rlike(r"^\d{2}-\d{2}-\d{4}$"), F.to_date(dt_limpa, "dd-MM-yyyy")),
    )

    df_datas = (
        df_numerico
        .withColumn("data_venda_dt", data_parseada)
        .withColumn("ano_venda", F.year("data_venda_dt"))
        .withColumn("mes_venda", F.month("data_venda_dt"))
        .withColumn("data_br", F.date_format("data_venda_dt", "dd/MM/yyyy"))
        .withColumn("dias_desde_venda", F.datediff(F.current_date(), F.col("data_venda_dt")))
    )
    df_datas.select("id_venda", "data_venda", "data_venda_dt", "data_br", "ano_venda", "mes_venda", "dias_desde_venda").show(12, truncate=False)

    # Demonstração rápida de to_timestamp() usando entregas_log.jsonl
    df_entregas = spark.read.json("dados/raw/entregas_log.jsonl")
    print("Exemplo de to_timestamp() em entregas_log.jsonl:")
    (
        df_entregas
        .withColumn("ts_evento", F.to_timestamp("timestamp_evento", "yyyy-MM-dd HH:mm:ss"))
        .select("id_evento", "timestamp_evento", "ts_evento", F.date_format("ts_evento", "dd/MM/yyyy HH:mm").alias("dt_hora_br"))
        .show(5, truncate=False)
    )

    # =========================================================================
    # EXEMPLO 6: Tratamento Final de Nulos (na.fill, na.drop, coalesce) e when/otherwise
    # =========================================================================
    print("\n=== EXEMPLO 6: na.fill(), na.drop(), coalesce() e when()/otherwise() ===")
    df_limpo = (
        df_datas
        # Remove registros sem valor monetário válido ou sem data válida (críticos para negócio)
        .na.drop(subset=["valor_bruto_num", "data_venda_dt"])
        # Preenche nulos em colunas não-críticas com valores padrão
        .na.fill({
            "cliente_nome": "Cliente Nao Identificado",
            "categoria_produto": "Outros",
            "uf": "NI",
            "desconto_pct": 0.0,
        })
        # coalesce() também permite fallback entre colunas ou literais
        .withColumn("observacao", F.coalesce(F.col("observacao"), F.lit("Sem observacoes")))
        .withColumn(
            "valor_liquido",
            F.round(F.col("valor_bruto_num") * (F.lit(1.0) - F.col("desconto_pct")), 2),
        )
        # Regras de negócio condicionais com when() / otherwise()
        .withColumn(
            "faixa_ticket",
            F.when(F.col("valor_liquido") >= 2500, "Alto")
            .when(F.col("valor_liquido") >= 500, "Medio")
            .otherwise("Baixo"),
        )
    )

    print(f"Registros válidos após limpeza completa: {df_limpo.count()} (de {total_inicial} iniciais)")
    df_limpo.select(
        "id_venda", "cliente_nome", "categoria_produto", "uf",
        "data_venda_dt", "valor_liquido", "faixa_ticket", "observacao",
    ).show(10, truncate=False)

    spark.stop()
    print("\nSessão Spark encerrada com sucesso!")


if __name__ == "__main__":
    main()

# =============================================================================
# EXERCÍCIOS PARA PRATICAR
# =============================================================================
# Exercício 1:
#   Carregue `dados/raw/clientes.csv` (separador `;`, `nullValue=""`).
#   Faça a limpeza completa:
#   - Remova duplicatas por `id_cliente`.
#   - Padronize `nome` (sem espaços sobrando e com `initcap`), `cidade` (sem
#     espaços extras) e `estado` (maiúsculo e sem espaços).
#   - Preencha `email` nulo com `"sem_email@desconhecido.com"` e `segmento` nulo
#     com `"Varejo"`.
#   - Mostre os 10 primeiros registros limpos e a contagem final.
#
# Exercício 2:
#   Carregue `dados/raw/entregas_log.jsonl`.
#   - Remova os eventos duplicados usando `id_evento`.
#   - Converta `timestamp_evento` para `TimestampType` usando `to_timestamp`.
#   - Crie uma coluna `turno_evento` usando `when`/`otherwise` baseada na hora
#     (`F.hour`): Manha (< 12), Tarde (12 a 17) e Noite (>= 18).
#   - Exiba 10 linhas com `id_evento`, `ts_evento` e `turno_evento`.
#
# Exercício 3:
#   Em `dados/raw/vendas_sujas.csv`, descubra quantas linhas tinham `data_venda`
#   inválida ou nula (ou seja, ficaram nulas após tentar converter os 4 formatos)
#   e exiba esses registros problemáticos para auditoria.
#
# Gabarito disponível em: exercicios_gabarito/gabarito_aula_03.py
