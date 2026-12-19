"""
GABARITO — AULA 08: Escrita, Particionamento e Mini-ETL
=======================================================
Respostas comentadas dos 3 exercícios propostos em:
    aulas/aula_08_escrita_particionamento_e_mini_etl.py

Execução:
    python exercicios_gabarito/gabarito_aula_08.py
"""

import os
import sys

from pyspark.sql import SparkSession, functions as F, types as T

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


def main() -> None:
    os.makedirs("dados/output/exercicios_aula_08", exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("Gabarito_Aula08")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        # =====================================================================
        # EXERCÍCIO 1: Gold de performance de transportadoras (Parquet)
        # =====================================================================
        print("\n=== GABARITO EXERCÍCIO 1: Gold Performance de Transportadoras ===")
        df_entregas = spark.read.json("dados/raw/entregas_log.jsonl").dropDuplicates(["id_evento"])
        df_pedidos = spark.read.parquet("dados/raw/pedidos.parquet")

        df_perf_transp = (
            df_entregas
            .join(df_pedidos.select("id_pedido", "valor_total"), on="id_pedido", how="inner")
            .groupBy("transportadora")
            .agg(
                F.countDistinct("id_pedido").alias("total_pedidos_atendidos"),
                F.count("id_evento").alias("total_eventos"),
                F.sum(F.when(F.col("status_entrega") == "ATRASADO", 1).otherwise(0)).alias("qtd_eventos_atrasados"),
            )
            .withColumn(
                "taxa_atraso_pct",
                F.round((F.col("qtd_eventos_atrasados") / F.col("total_eventos")) * 100, 2),
            )
            .orderBy(F.col("taxa_atraso_pct").desc())
        )

        dir_ex1 = "dados/output/exercicios_aula_08/performance_transportadoras"
        df_perf_transp.coalesce(1).write.mode("overwrite").parquet(dir_ex1)
        spark.read.parquet(dir_ex1).show(truncate=False)

        # =====================================================================
        # EXERCÍCIO 2: Limpeza de vendas_sujas.csv + Parquet particionado + Partition Pruning
        # =====================================================================
        print("\n=== GABARITO EXERCÍCIO 2: vendas_sujas.csv limpo + Partition Pruning ===")
        df_sujo = (
            spark.read.option("header", True).option("sep", ",").option("nullValue", "")
            .csv("dados/raw/vendas_sujas.csv")
            .dropDuplicates(["id_venda"])
        )

        val_sem_moeda = F.trim(F.regexp_replace(F.col("valor_bruto"), r"R\$|\s", ""))
        val_norm = F.when(
            val_sem_moeda.contains(","),
            F.regexp_replace(F.regexp_replace(val_sem_moeda, r"\.", ""), ",", "."),
        ).otherwise(val_sem_moeda)

        dt_limpa = F.trim(F.col("data_venda"))
        dt_parseada = F.coalesce(
            F.when(dt_limpa.rlike(r"^\d{4}-\d{2}-\d{2}$"), F.to_date(dt_limpa, "yyyy-MM-dd")),
            F.when(dt_limpa.rlike(r"^\d{2}/\d{2}/\d{4}$"), F.to_date(dt_limpa, "dd/MM/yyyy")),
            F.when(dt_limpa.rlike(r"^\d{4}/\d{2}/\d{2}$"), F.to_date(dt_limpa, "yyyy/MM/dd")),
            F.when(dt_limpa.rlike(r"^\d{2}-\d{2}-\d{4}$"), F.to_date(dt_limpa, "dd-MM-yyyy")),
        )

        df_vendas_limpas = (
            df_sujo
            .withColumn("valor_bruto_num", val_norm.cast(T.DoubleType()))
            .withColumn("data_venda_dt", dt_parseada)
            .na.drop(subset=["valor_bruto_num", "data_venda_dt"])
            .withColumn("ano_venda", F.year("data_venda_dt"))
        )

        dir_ex2 = "dados/output/exercicios_aula_08/vendas_limpas_parquet"
        (
            df_vendas_limpas
            .coalesce(1)
            .write
            .mode("overwrite")
            .partitionBy("ano_venda")
            .parquet(dir_ex2)
        )

        print("Lendo apenas ano_venda == 2025 e inspecionando PartitionFilters no explain():")
        df_2025 = spark.read.parquet(dir_ex2).filter(F.col("ano_venda") == 2025)
        df_2025.explain()
        print(f"Total de vendas limpas em 2025: {df_2025.count()}")

        # =====================================================================
        # EXERCÍCIO 3: Relatório resumo em CSV único (coalesce(1), sep=';')
        # =====================================================================
        print("\n=== GABARITO EXERCÍCIO 3: Relatório CSV (canal_venda x status) ===")
        df_relatorio = (
            df_pedidos
            .filter(F.col("valor_total").isNotNull() & (F.col("valor_total") > 0))
            .groupBy("canal_venda", "status")
            .agg(
                F.count("id_pedido").alias("qtd_pedidos"),
                F.round(F.sum("valor_total"), 2).alias("faturamento_total"),
            )
            .orderBy("canal_venda", "status")
        )
        dir_ex3 = "dados/output/exercicios_aula_08/relatorio_canal_status_csv"
        (
            df_relatorio
            .coalesce(1)
            .write
            .mode("overwrite")
            .option("header", True)
            .option("sep", ";")
            .csv(dir_ex3)
        )
        print(f"Relatório CSV gravado em: {dir_ex3}")
        df_relatorio.show(truncate=False)

    except Exception as exc:
        if os.name == "nt" and ("HADOOP_HOME" in str(exc) or "UnsatisfiedLinkError" in str(exc)):
            print("\n[ATENÇÃO - WINDOWS] Configure HADOOP_HOME com winutils.exe e hadoop.dll (veja README.md).")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
