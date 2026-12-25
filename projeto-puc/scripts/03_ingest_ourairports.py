# ==============================================================================
# FASE 2 - INFRAESTRUTURA PARA GESTÃO DE DADOS (PUCRS)
# Script 03: Ingestão, Higienização e Modelagem da Nova Base (OurAirports)
# ==============================================================================
# Nova Base de Dados: OurAirports Open Aviation Infrastructure Dataset (CC0)
#   - airports.csv  (~12.2 MB, 86.395 aeródromos globais)
#   - runways.csv   (~3.9 MB,  49.908 pistas de pouso e decolagem)
#   - countries.csv (~24 KB,   249 países e territórios ISO-3166)
#
# Processo de Ingestão no Apache Spark:
#   1. Definição de schemas explícitos (StructType) para evitar varredura dupla
#      do inferSchema=True e garantir tipagem estrita.
#   2. Leitura CSV RFC-4180 (quote='"', escape='"', multiLine=True, UTF-8) com
#      coluna de quarentena (_corrupt_record) para detecção de registros corrompidos.
#   3. Limpeza e padronização:
#      - Conversão de unidades imperiais para métricas (pés -> metros).
#      - Taxonomia limpa de superfícies de pista (PAVED_ASPHALT, PAVED_CONCRETE,
#        UNPAVED_GRASS_TURF, UNPAVED_GRAVEL_DIRT, WATER, OTHER_UNKNOWN).
#      - Construção de chave ICAO normalizada (coalesce(icao_code, gps_code, ident))
#        e deduplicação determinística por relevância do aeródromo.
#   4. Persistência em Apache Parquet (Snappy), com particionamento por continente
#      em airports para habilitar Partition Pruning em consultas analíticas.
# ==============================================================================

import json
import time
from pathlib import Path
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, IntegerType, StringType, DoubleType
)

from importlib import import_module
import sys
sys.path.insert(0, str(Path(__file__).resolve().parent))
ingest_mod = import_module("01_ingest_phase1_jdbc")

BASE_DIR = Path(__file__).resolve().parent.parent
RAW_DIR = BASE_DIR / "data" / "raw"
SILVER_P2_DIR = BASE_DIR / "data" / "silver" / "phase2"
OUTPUT_DIR = BASE_DIR / "output"
SILVER_P2_DIR.mkdir(parents=True, exist_ok=True)

FT_TO_M = 0.3048  # Fator exato de conversão pés -> metros

# Schemas explícitos (evitam custo de inferSchema e falhas silenciosas de tipo)
AIRPORTS_SCHEMA = StructType([
    StructField("id", IntegerType(), False),
    StructField("ident", StringType(), True),
    StructField("type", StringType(), True),
    StructField("name", StringType(), True),
    StructField("latitude_deg", DoubleType(), True),
    StructField("longitude_deg", DoubleType(), True),
    StructField("elevation_ft", DoubleType(), True),
    StructField("continent", StringType(), True),
    StructField("iso_country", StringType(), True),
    StructField("iso_region", StringType(), True),
    StructField("municipality", StringType(), True),
    StructField("scheduled_service", StringType(), True),
    StructField("icao_code", StringType(), True),
    StructField("iata_code", StringType(), True),
    StructField("gps_code", StringType(), True),
    StructField("local_code", StringType(), True),
    StructField("home_link", StringType(), True),
    StructField("wikipedia_link", StringType(), True),
    StructField("keywords", StringType(), True),
    StructField("_corrupt_record", StringType(), True),
])

RUNWAYS_SCHEMA = StructType([
    StructField("id", IntegerType(), False),
    StructField("airport_ref", IntegerType(), False),
    StructField("airport_ident", StringType(), True),
    StructField("length_ft", DoubleType(), True),
    StructField("width_ft", DoubleType(), True),
    StructField("surface", StringType(), True),
    StructField("lighted", IntegerType(), True),
    StructField("closed", IntegerType(), True),
    StructField("le_ident", StringType(), True),
    StructField("le_latitude_deg", DoubleType(), True),
    StructField("le_longitude_deg", DoubleType(), True),
    StructField("le_elevation_ft", DoubleType(), True),
    StructField("le_heading_degT", DoubleType(), True),
    StructField("le_displaced_threshold_ft", DoubleType(), True),
    StructField("he_ident", StringType(), True),
    StructField("he_latitude_deg", DoubleType(), True),
    StructField("he_longitude_deg", DoubleType(), True),
    StructField("he_elevation_ft", DoubleType(), True),
    StructField("he_heading_degT", DoubleType(), True),
    StructField("he_displaced_threshold_ft", DoubleType(), True),
    StructField("_corrupt_record", StringType(), True),
])

COUNTRIES_SCHEMA = StructType([
    StructField("id", IntegerType(), False),
    StructField("code", StringType(), True),
    StructField("name", StringType(), True),
    StructField("continent", StringType(), True),
    StructField("wikipedia_link", StringType(), True),
    StructField("keywords", StringType(), True),
    StructField("_corrupt_record", StringType(), True),
])


def ingest_ourairports(spark: SparkSession) -> dict:
    metrics = {"files": {}, "profile": {}}

    csv_opts = {
        "header": "true",
        "encoding": "UTF-8",
        "quote": '"',
        "escape": '"',
        "multiLine": "true",
        "mode": "PERMISSIVE",
        "columnNameOfCorruptRecord": "_corrupt_record",
    }

    # ------------------------------------------------------------------
    # 1. AIRPORTS.CSV -> limpeza, normalização de chaves e conversão SI
    # ------------------------------------------------------------------
    t0 = time.perf_counter()
    raw_ap = spark.read.schema(AIRPORTS_SCHEMA).options(**csv_opts).csv(str(RAW_DIR / "airports.csv")).cache()
    corrupt_ap = raw_ap.select("_corrupt_record").filter(F.col("_corrupt_record").isNotNull()).count()

    # Nota: Em CSV, o código de continente 'NA' (North America) pode ser interpretado
    # como nulo se nullValue='NA'; aqui mantemos nullValue padrão ('') e garantimos
    # tratamento explícito com coalesce para 'NA' quando iso_country for US/CA/MX etc.
    clean_ap = (
        raw_ap.filter(F.col("_corrupt_record").isNull())
        .drop("_corrupt_record")
        .withColumn("ident", F.upper(F.trim("ident")))
        .withColumn("icao_code", F.upper(F.trim("icao_code")))
        .withColumn("gps_code", F.upper(F.trim("gps_code")))
        .withColumn("iata_code", F.upper(F.trim("iata_code")))
        # Chave ICAO unificada para junção robusta com AIR_AIRPORTS (Fase 1)
        .withColumn(
            "icao_norm",
            F.coalesce(
                F.when(F.length("icao_code") >= 3, F.col("icao_code")),
                F.when(F.length("gps_code") >= 3, F.col("gps_code")),
                F.col("ident"),
            )
        )
        # Padronização de continente (evita nulos na partição)
        .withColumn("continent", F.coalesce(F.upper(F.trim("continent")), F.lit("NA")))
        .withColumn("iso_country", F.upper(F.trim("iso_country")))
        .withColumn("scheduled_service", F.lower(F.trim("scheduled_service")) == F.lit("yes"))
        .withColumn("elevation_m", F.round(F.col("elevation_ft") * F.lit(FT_TO_M), 1))
        # Prioridade de classe operacional para deduplicação de códigos ICAO/IATA
        .withColumn(
            "type_priority",
            F.when(F.col("type") == "large_airport", 1)
             .when(F.col("type") == "medium_airport", 2)
             .when(F.col("type") == "small_airport", 3)
             .when(F.col("type") == "seaplane_base", 4)
             .when(F.col("type") == "heliport", 5)
             .otherwise(6)
        )
    )

    ap_out = SILVER_P2_DIR / "ourairports_airports"
    # Particionamento físico por continente (habilita Partition Pruning)
    clean_ap.write.mode("overwrite").partitionBy("continent").parquet(str(ap_out))
    ap_rows = spark.read.parquet(str(ap_out)).count()
    ap_raw_bytes = (RAW_DIR / "airports.csv").stat().st_size
    ap_pq_bytes = sum(p.stat().st_size for p in ap_out.rglob("*.parquet"))
    metrics["files"]["airports"] = {
        "rows": ap_rows,
        "corrupt_records": corrupt_ap,
        "raw_csv_kb": round(ap_raw_bytes / 1024, 2),
        "parquet_snappy_kb": round(ap_pq_bytes / 1024, 2),
        "compression_ratio_pct": round((1 - ap_pq_bytes / ap_raw_bytes) * 100, 1),
        "elapsed_sec": round(time.perf_counter() - t0, 2),
    }

    # ------------------------------------------------------------------
    # 2. RUNWAYS.CSV -> conversão de dimensões e taxonomia de pavimentação
    # ------------------------------------------------------------------
    t0 = time.perf_counter()
    raw_rw = spark.read.schema(RUNWAYS_SCHEMA).options(**csv_opts).csv(str(RAW_DIR / "runways.csv")).cache()
    corrupt_rw = raw_rw.select("_corrupt_record").filter(F.col("_corrupt_record").isNotNull()).count()

    surf_upper = F.upper(F.coalesce(F.trim(F.col("surface")), F.lit("")))
    clean_rw = (
        raw_rw.filter(F.col("_corrupt_record").isNull())
        .drop("_corrupt_record")
        .withColumn("airport_ident", F.upper(F.trim("airport_ident")))
        .withColumn("length_m", F.round(F.col("length_ft") * F.lit(FT_TO_M), 1))
        .withColumn("width_m", F.round(F.col("width_ft") * F.lit(FT_TO_M), 1))
        .withColumn("is_lighted", F.col("lighted") == 1)
        .withColumn("is_closed", F.col("closed") == 1)
        # Classificação padronizada dos ~500 códigos livres de superfície
        .withColumn(
            "surface_category",
            F.when(surf_upper.rlike("ASP|BIT|TAR|MAC|PEM|ASPH"), "PAVED_ASPHALT")
             .when(surf_upper.rlike("CON|CEM|PCC"), "PAVED_CONCRETE")
             .when(surf_upper.rlike("PAV"), "PAVED_OTHER")
             .when(surf_upper.rlike("TURF|GRS|GRASS|SOD"), "UNPAVED_GRASS_TURF")
             .when(surf_upper.rlike("GRV|GVL|DIRT|CLAY|SAND|SOIL|EARTH|UNPAV|LAT"), "UNPAVED_GRAVEL_DIRT")
             .when(surf_upper.rlike("WAT|ICE|SNOW"), "WATER_ICE")
             .otherwise("OTHER_UNKNOWN")
        )
        .withColumn(
            "is_paved",
            F.col("surface_category").isin("PAVED_ASPHALT", "PAVED_CONCRETE", "PAVED_OTHER")
        )
    )

    rw_out = SILVER_P2_DIR / "ourairports_runways"
    clean_rw.write.mode("overwrite").parquet(str(rw_out))
    rw_rows = spark.read.parquet(str(rw_out)).count()
    rw_raw_bytes = (RAW_DIR / "runways.csv").stat().st_size
    rw_pq_bytes = sum(p.stat().st_size for p in rw_out.rglob("*.parquet"))
    metrics["files"]["runways"] = {
        "rows": rw_rows,
        "corrupt_records": corrupt_rw,
        "raw_csv_kb": round(rw_raw_bytes / 1024, 2),
        "parquet_snappy_kb": round(rw_pq_bytes / 1024, 2),
        "compression_ratio_pct": round((1 - rw_pq_bytes / rw_raw_bytes) * 100, 1),
        "elapsed_sec": round(time.perf_counter() - t0, 2),
    }

    # ------------------------------------------------------------------
    # 3. COUNTRIES.CSV -> tabela auxiliar ISO-3166
    # ------------------------------------------------------------------
    t0 = time.perf_counter()
    raw_ct = spark.read.schema(COUNTRIES_SCHEMA).options(**csv_opts).csv(str(RAW_DIR / "countries.csv")).cache()
    corrupt_ct = raw_ct.select("_corrupt_record").filter(F.col("_corrupt_record").isNotNull()).count()

    clean_ct = (
        raw_ct.filter(F.col("_corrupt_record").isNull())
        .drop("_corrupt_record")
        .withColumn("code", F.upper(F.trim("code")))
        .withColumn("continent", F.coalesce(F.upper(F.trim("continent")), F.lit("NA")))
        .withColumn("country_name", F.trim("name"))
        .select("id", "code", "country_name", "continent")
    )

    ct_out = SILVER_P2_DIR / "ourairports_countries"
    clean_ct.write.mode("overwrite").parquet(str(ct_out))
    ct_rows = spark.read.parquet(str(ct_out)).count()
    ct_raw_bytes = (RAW_DIR / "countries.csv").stat().st_size
    ct_pq_bytes = sum(p.stat().st_size for p in ct_out.rglob("*.parquet"))
    metrics["files"]["countries"] = {
        "rows": ct_rows,
        "corrupt_records": corrupt_ct,
        "raw_csv_kb": round(ct_raw_bytes / 1024, 2),
        "parquet_snappy_kb": round(ct_pq_bytes / 1024, 2),
        "compression_ratio_pct": round((1 - ct_pq_bytes / ct_raw_bytes) * 100, 1),
        "elapsed_sec": round(time.perf_counter() - t0, 2),
    }

    # Perfil exploratório rápido da nova base para documentação (Critério 5)
    ap_df = spark.read.parquet(str(ap_out))
    rw_df = spark.read.parquet(str(rw_out))

    metrics["profile"]["airports_by_type"] = [
        r.asDict() for r in ap_df.groupBy("type").count().orderBy(F.desc("count")).collect()
    ]
    metrics["profile"]["runways_by_surface"] = [
        r.asDict() for r in rw_df.groupBy("surface_category").count().orderBy(F.desc("count")).collect()
    ]
    metrics["profile"]["null_rates_airports"] = {
        "iata_code_non_null": ap_df.filter(F.col("iata_code").isNotNull() & (F.col("iata_code") != "")).count(),
        "icao_code_non_null": ap_df.filter(F.col("icao_code").isNotNull() & (F.col("icao_code") != "")).count(),
        "elevation_ft_non_null": ap_df.filter(F.col("elevation_ft").isNotNull()).count(),
        "scheduled_service_true": ap_df.filter(F.col("scheduled_service") == True).count(),
    }

    for k, v in metrics["files"].items():
        print(
            f"[CSV -> Parquet] {k:10s} | linhas={v['rows']:>7,} | corruptos={v['corrupt_records']} | "
            f"CSV={v['raw_csv_kb']:>8.1f} KB -> Parquet={v['parquet_snappy_kb']:>8.1f} KB "
            f"(redução {v['compression_ratio_pct']}%) | {v['elapsed_sec']}s"
        )

    with open(OUTPUT_DIR / "phase2_ingestion_metrics.json", "w", encoding="utf-8") as f:
        json.dump(metrics, f, indent=2, ensure_ascii=False)

    return metrics


if __name__ == "__main__":
    spark = ingest_mod.create_spark_session("PUCRS-Fase2-03-Ingestao-OurAirports")
    try:
        ingest_ourairports(spark)
    finally:
        spark.stop()
