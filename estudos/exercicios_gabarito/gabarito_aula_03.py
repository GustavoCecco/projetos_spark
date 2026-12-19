"""
GABARITO — AULA 03: Limpeza e Tratamento de Dados
=================================================
Respostas comentadas dos 3 exercícios propostos em:
    aulas/aula_03_limpeza_e_tratamento.py

Execução:
    python exercicios_gabarito/gabarito_aula_03.py
"""

import os
import sys

from pyspark.sql import SparkSession, functions as F

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("Gabarito_Aula03")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # =========================================================================
    # EXERCÍCIO 1: Limpeza completa de clientes.csv
    # =========================================================================
    print("\n=== GABARITO EXERCÍCIO 1: Limpeza de clientes.csv ===")
    df_clientes_limpo = (
        spark.read
        .option("header", True)
        .option("sep", ";")
        .option("nullValue", "")
        .csv("dados/raw/clientes.csv")
        .dropDuplicates(["id_cliente"])
        .withColumn("nome", F.initcap(F.trim(F.regexp_replace("nome", r"\s+", " "))))
        .withColumn("cidade", F.trim("cidade"))
        .withColumn("estado", F.upper(F.trim("estado")))
        .na.fill({
            "email": "sem_email@desconhecido.com",
            "segmento": "Varejo",
        })
    )
    print(f"Total de clientes únicos após limpeza: {df_clientes_limpo.count()}")
    df_clientes_limpo.show(10, truncate=False)

    # =========================================================================
    # EXERCÍCIO 2: Deduplicação, to_timestamp e turno do evento em entregas_log.jsonl
    # =========================================================================
    print("\n=== GABARITO EXERCÍCIO 2: Turno dos eventos em entregas_log.jsonl ===")
    df_entregas_limpo = (
        spark.read.json("dados/raw/entregas_log.jsonl")
        .dropDuplicates(["id_evento"])
        .withColumn("ts_evento", F.to_timestamp("timestamp_evento", "yyyy-MM-dd HH:mm:ss"))
        .withColumn(
            "turno_evento",
            F.when(F.hour("ts_evento") < 12, "Manha")
            .when(F.hour("ts_evento") < 18, "Tarde")
            .otherwise("Noite"),
        )
    )
    df_entregas_limpo.select("id_evento", "ts_evento", "turno_evento").show(10, truncate=False)

    # =========================================================================
    # EXERCÍCIO 3: Auditoria de datas inválidas ou nulas em vendas_sujas.csv
    # =========================================================================
    print("\n=== GABARITO EXERCÍCIO 3: Auditoria de datas inválidas em vendas_sujas.csv ===")
    df_sujo = (
        spark.read
        .option("header", True)
        .option("sep", ",")
        .option("nullValue", "")
        .csv("dados/raw/vendas_sujas.csv")
    )
    dt_limpa = F.trim(F.col("data_venda"))
    data_parseada = F.coalesce(
        F.when(dt_limpa.rlike(r"^\d{4}-\d{2}-\d{2}$"), F.to_date(dt_limpa, "yyyy-MM-dd")),
        F.when(dt_limpa.rlike(r"^\d{2}/\d{2}/\d{4}$"), F.to_date(dt_limpa, "dd/MM/yyyy")),
        F.when(dt_limpa.rlike(r"^\d{4}/\d{2}/\d{2}$"), F.to_date(dt_limpa, "yyyy/MM/dd")),
        F.when(dt_limpa.rlike(r"^\d{2}-\d{2}-\d{4}$"), F.to_date(dt_limpa, "dd-MM-yyyy")),
    )
    df_datas_invalidas = (
        df_sujo
        .withColumn("data_venda_dt", data_parseada)
        .filter(F.col("data_venda_dt").isNull())
        .select("id_venda", "cliente_nome", "data_venda", "valor_bruto")
    )
    print(f"Total de linhas com data inválida ou nula: {df_datas_invalidas.count()}")
    df_datas_invalidas.show(20, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
