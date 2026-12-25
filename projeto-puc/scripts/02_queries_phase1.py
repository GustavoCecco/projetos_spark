# ==============================================================================
# FASE 2 - INFRAESTRUTURA PARA GESTÃO DE DADOS (PUCRS)
# Script 02: Consultas Analíticas Avançadas na Base Original (Fase 1) com Spark
# ==============================================================================
# Executa 3 consultas analíticas complexas sobre a base de aviação da Fase 1
# (camada Silver ingerida via JDBC):
#   - Consulta 1: Desempenho operacional, distância ortodrômica (Haversine),
#                 oferta de assentos-quilômetro (ASK) e ranking por companhia aérea
#                 utilizando Broadcast Joins e Window Functions.
#   - Consulta 2: Dinâmica temporal diária com média móvel de 3 dias (Window),
#                 variação percentual dia-a-dia (LAG) e identificação de horários
#                 de pico nos Top 10 aeroportos hubs globais.
#   - Consulta 3: Análise tarifária, distribuição por zona de cabine (RegEx),
#                 percentis aproximados e Curva ABC (Pareto) sobre os 182.551
#                 registros de reservas (AIR_BOOKINGS).
# ==============================================================================

import json
import math
from pathlib import Path
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.functions import broadcast

from importlib import import_module
import sys
sys.path.insert(0, str(Path(__file__).resolve().parent))
ingest_mod = import_module("01_ingest_phase1_jdbc")

BASE_DIR = Path(__file__).resolve().parent.parent
SILVER_P1_DIR = BASE_DIR / "data" / "silver" / "phase1"
OUTPUT_DIR = BASE_DIR / "output"


def haversine_km(lat1, lon1, lat2, lon2):
    """
    Calcula a distância ortodrômica (Grande Círculo) em quilômetros usando
    expressões nativas da Spark SQL API (executadas em JVM via Tungsten
    Whole-Stage Codegen, evitando overhead de UDFs Python).
    """
    r_earth = F.lit(6371.0)
    dlat = F.radians(lat2 - lat1)
    dlon = F.radians(lon2 - lon1)
    a = (
        F.pow(F.sin(dlat / 2.0), 2)
        + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.pow(F.sin(dlon / 2.0), 2)
    )
    c = F.lit(2.0) * F.atan2(F.sqrt(a), F.sqrt(F.lit(1.0) - a))
    return r_earth * c


def run_phase1_queries(spark: SparkSession) -> dict:
    # Carregamento da camada Silver (Parquet Snappy gerado a partir do JDBC)
    airlines = spark.read.parquet(str(SILVER_P1_DIR / "air_airlines"))
    airplanes = spark.read.parquet(str(SILVER_P1_DIR / "air_airplanes"))
    airplane_types = spark.read.parquet(str(SILVER_P1_DIR / "air_airplane_types"))
    airports_geo = spark.read.parquet(str(SILVER_P1_DIR / "air_airports_geo"))
    flights = spark.read.parquet(str(SILVER_P1_DIR / "air_flights"))
    bookings = spark.read.parquet(str(SILVER_P1_DIR / "air_bookings"))

    results = {}

    # ==========================================================================
    # CONSULTA 1 (FASE 1): Ranking de Desempenho Operacional, Distância Haversine
    # e Oferta de Assentos-Quilômetro (ASK) por Companhia Aérea
    # ==========================================================================
    geo_orig = airports_geo.select(
        F.col("airport_id").alias("from_airport_id"),
        F.col("country").alias("orig_country"),
        F.col("latitude").alias("orig_lat"),
        F.col("longitude").alias("orig_lon"),
    )
    geo_dest = airports_geo.select(
        F.col("airport_id").alias("to_airport_id"),
        F.col("country").alias("dest_country"),
        F.col("latitude").alias("dest_lat"),
        F.col("longitude").alias("dest_lon"),
    )

    # Enriquecimento dos voos com Broadcast Hash Join nas tabelas de dimensão
    flights_enriched = (
        flights
        .join(broadcast(airlines.select("airline_id", "iata", "airline_name")), "airline_id", "inner")
        .join(broadcast(airplanes.select("airplane_id", "airplane_type_id", "capacity")), "airplane_id", "inner")
        .join(broadcast(airplane_types.select("airplane_type_id", F.col("name").alias("aircraft_type"))), "airplane_type_id", "inner")
        .join(broadcast(geo_orig), "from_airport_id", "inner")
        .join(broadcast(geo_dest), "to_airport_id", "inner")
        .withColumn(
            "distance_km",
            haversine_km(F.col("orig_lat"), F.col("orig_lon"), F.col("dest_lat"), F.col("dest_lon"))
        )
        .withColumn("ask_millions", (F.col("capacity") * F.col("distance_km")) / 1_000_000.0)
        .withColumn("is_international", F.when(F.col("orig_country") != F.col("dest_country"), 1).otherwise(0))
        .withColumn("route_key", F.concat_ws("-", F.col("from_airport_id"), F.col("to_airport_id")))
    )

    # Agregação por companhia aérea + métricas de eficiência e cobertura de malha
    airline_agg = (
        flights_enriched
        .groupBy("airline_id", "iata", "airline_name")
        .agg(
            F.count("flight_id").alias("total_flights"),
            F.countDistinct("route_key").alias("distinct_routes"),
            F.countDistinct("airplane_id").alias("active_aircraft"),
            F.round(F.avg("capacity"), 1).alias("avg_capacity"),
            F.sum("capacity").alias("total_seats_offered"),
            F.round(F.avg("distance_km"), 1).alias("avg_distance_km"),
            F.round(F.avg("duration_min") / 60.0, 2).alias("avg_duration_hr"),
            F.round(F.sum("ask_millions"), 2).alias("total_ask_millions"),
            F.round(F.avg("is_international") * 100.0, 2).alias("pct_international"),
        )
    )

    # Window Functions: ranking global por ASK, participação acumulada e percentil
    w_ask = Window.orderBy(F.desc("total_ask_millions"))
    w_total = Window.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    w_cum = Window.orderBy(F.desc("total_ask_millions")).rowsBetween(Window.unboundedPreceding, Window.currentRow)

    q1_df = (
        airline_agg
        .withColumn("rank_ask", F.dense_rank().over(w_ask))
        .withColumn("ask_share_pct", F.round(F.col("total_ask_millions") / F.sum("total_ask_millions").over(w_total) * 100.0, 2))
        .withColumn("cum_ask_share_pct", F.round(F.sum("total_ask_millions").over(w_cum) / F.sum("total_ask_millions").over(w_total) * 100.0, 2))
        .withColumn("flights_per_aircraft", F.round(F.col("total_flights") / F.col("active_aircraft"), 1))
        .orderBy("rank_ask")
    )

    print("\n=== FASE 1 - CONSULTA 1: Top 15 Companhias por Oferta ASK (Milhões) ===")
    q1_df.select(
        "rank_ask", "iata", "airline_name", "total_flights", "active_aircraft",
        "avg_capacity", "avg_distance_km", "total_ask_millions", "ask_share_pct", "cum_ask_share_pct"
    ).show(15, truncate=False)

    q1_plan = q1_df._jdf.queryExecution().simpleString()
    q1_summary = q1_df.agg(
        F.count("*").alias("total_airlines"),
        F.sum("total_flights").alias("total_flights"),
        F.round(F.sum("total_ask_millions"), 2).alias("global_ask_millions"),
        F.round(F.avg("avg_distance_km"), 1).alias("mean_airline_dist_km"),
        F.round(F.avg("pct_international"), 2).alias("mean_pct_intl"),
    ).collect()[0].asDict()

    results["q1_airlines_ask"] = {
        "summary": q1_summary,
        "top15": [r.asDict() for r in q1_df.limit(15).collect()],
        "bottom5": [r.asDict() for r in q1_df.orderBy(F.desc("rank_ask")).limit(5).collect()],
        "physical_plan_snippet": q1_plan[:1500],
    }

    # ==========================================================================
    # CONSULTA 2 (FASE 1): Dinâmica Temporal Diária (Média Móvel 3 Dias + LAG)
    # e Análise de Horários de Pico nos Top 10 Hubs Globais
    # ==========================================================================
    flights_time = (
        flights
        .join(broadcast(airplanes.select("airplane_id", "capacity")), "airplane_id", "inner")
        .withColumn("flight_date", F.to_date("departure"))
        .withColumn("dep_hour", F.hour("departure"))
        .withColumn("day_of_week", F.date_format("departure", "E"))
    )

    # Parte A: Série diária com Window de média móvel (3 dias) e variação D-1
    daily_base = (
        flights_time
        .groupBy("flight_date", "day_of_week")
        .agg(
            F.count("flight_id").alias("daily_flights"),
            F.sum("capacity").alias("daily_seats"),
            F.round(F.avg("duration_min") / 60.0, 2).alias("avg_duration_hr"),
        )
    )
    w_date = Window.orderBy("flight_date")
    w_ma3 = Window.orderBy("flight_date").rowsBetween(-2, 0)

    q2_daily_df = (
        daily_base
        .withColumn("ma3_flights", F.round(F.avg("daily_flights").over(w_ma3), 1))
        .withColumn("prev_day_flights", F.lag("daily_flights", 1).over(w_date))
        .withColumn(
            "dod_change_pct",
            F.round(((F.col("daily_flights") - F.col("prev_day_flights")) / F.col("prev_day_flights")) * 100.0, 2)
        )
        .orderBy("flight_date")
    )

    print("\n=== FASE 1 - CONSULTA 2A: Série Diária de Voos e Média Móvel (3 dias) ===")
    q2_daily_df.show(20, truncate=False)

    # Parte B: Top 10 Hubs por movimentação total (partidas + chegadas) e hora de pico
    dep_hub = flights_time.select(
        F.col("from_airport_id").alias("airport_id"), "dep_hour", "capacity"
    ).withColumn("mov_type", F.lit("DEP"))
    arr_hub = flights_time.select(
        F.col("to_airport_id").alias("airport_id"), F.hour("arrival").alias("dep_hour"), "capacity"
    ).withColumn("mov_type", F.lit("ARR"))

    all_mov = dep_hub.unionByName(arr_hub)

    # Movimentos por aeroporto e hora para identificar a hora de pico de cada hub
    hub_hour = (
        all_mov.groupBy("airport_id", "dep_hour")
        .agg(F.count("*").alias("hour_movements"))
    )
    w_hub_peak = Window.partitionBy("airport_id").orderBy(F.desc("hour_movements"), F.asc("dep_hour"))
    hub_peak = (
        hub_hour
        .withColumn("rn", F.row_number().over(w_hub_peak))
        .filter(F.col("rn") == 1)
        .select("airport_id", F.col("dep_hour").alias("peak_hour_utc"), "hour_movements")
    )

    q2_hubs_df = (
        all_mov
        .groupBy("airport_id")
        .agg(
            F.count("*").alias("total_movements"),
            F.sum(F.when(F.col("mov_type") == "DEP", 1).otherwise(0)).alias("departures"),
            F.sum(F.when(F.col("mov_type") == "ARR", 1).otherwise(0)).alias("arrivals"),
            F.sum("capacity").alias("total_seat_flow"),
        )
        .join(broadcast(airports_geo.select("airport_id", "name", "city", "country")), "airport_id", "inner")
        .join(hub_peak, "airport_id", "left")
        .withColumn("peak_hour_share_pct", F.round(F.col("hour_movements") / F.col("total_movements") * 100.0, 2))
        .orderBy(F.desc("total_movements"))
        .limit(10)
    )

    print("\n=== FASE 1 - CONSULTA 2B: Top 10 Hubs Globais e Horário de Pico ===")
    q2_hubs_df.show(10, truncate=False)

    results["q2_temporal_and_hubs"] = {
        "daily_series": [
            {**r.asDict(), "flight_date": str(r["flight_date"])}
            for r in q2_daily_df.collect()
        ],
        "top10_hubs": [r.asDict() for r in q2_hubs_df.collect()],
    }

    # ==========================================================================
    # CONSULTA 3 (FASE 1): Distribuição Tarifária, Zonas de Assento (RegEx) e
    # Classificação Curva ABC (Pareto) sobre 182.551 Reservas (AIR_BOOKINGS)
    # ==========================================================================
    # Extração numérica da fileira e letra do assento via expressão regular
    bookings_feat = (
        bookings
        .withColumn("seat_row", F.regexp_extract("seat", r"^(\d+)", 1).cast("int"))
        .withColumn("seat_letter", F.regexp_extract("seat", r"([A-Z]+)$", 1))
        .withColumn(
            "cabin_zone",
            F.when(F.col("seat_row").isNull() | (F.col("seat_row") == 0), "NAO_INFORMADO")
             .when(F.col("seat_row") <= 10, "DIANTEIRA (Fileiras 1-10)")
             .when(F.col("seat_row") <= 30, "INTERMEDIARIA (Fileiras 11-30)")
             .when(F.col("seat_row") <= 60, "TRASEIRA (Fileiras 31-60)")
             .otherwise("WIDEBODY_EXTENDIDA (Fileiras 61+)")
        )
    )

    # Estatísticas tarifárias por zona de cabine (com percentis aproximados)
    q3_zones_df = (
        bookings_feat
        .groupBy("cabin_zone")
        .agg(
            F.count("booking_id").alias("total_bookings"),
            F.countDistinct("passenger_id").alias("unique_passengers"),
            F.round(F.sum("price"), 2).alias("total_revenue"),
            F.round(F.avg("price"), 2).alias("avg_price"),
            F.round(F.stddev("price"), 2).alias("std_price"),
            F.expr("round(percentile_approx(price, 0.25), 2)").alias("p25_price"),
            F.expr("round(percentile_approx(price, 0.50), 2)").alias("median_price"),
            F.expr("round(percentile_approx(price, 0.75), 2)").alias("p75_price"),
            F.expr("round(percentile_approx(price, 0.95), 2)").alias("p95_price"),
        )
        .orderBy(F.desc("total_revenue"))
    )

    # Curva ABC (Pareto) de Receita por Voo (flight_id em AIR_BOOKINGS)
    flight_rev = (
        bookings
        .groupBy("flight_id")
        .agg(
            F.count("booking_id").alias("tickets_sold"),
            F.round(F.sum("price"), 2).alias("flight_revenue"),
            F.round(F.avg("price"), 2).alias("avg_ticket_price"),
        )
    )
    w_rev_desc = Window.orderBy(F.desc("flight_revenue"))
    w_rev_tot = Window.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    w_rev_cum = Window.orderBy(F.desc("flight_revenue")).rowsBetween(Window.unboundedPreceding, Window.currentRow)

    flight_abc = (
        flight_rev
        .withColumn("rev_rank", F.row_number().over(w_rev_desc))
        .withColumn("cum_rev_pct", F.sum("flight_revenue").over(w_rev_cum) / F.sum("flight_revenue").over(w_rev_tot) * 100.0)
        .withColumn(
            "abc_class",
            F.when(F.col("cum_rev_pct") <= 80.0, "A (Ate 80% Receita)")
             .when(F.col("cum_rev_pct") <= 95.0, "B (80% a 95% Receita)")
             .otherwise("C (Ultimos 5% Receita)")
        )
    )

    q3_abc_summary_df = (
        flight_abc
        .groupBy("abc_class")
        .agg(
            F.count("flight_id").alias("num_flights"),
            F.sum("tickets_sold").alias("total_tickets"),
            F.round(F.sum("flight_revenue"), 2).alias("class_revenue"),
            F.round(F.avg("tickets_sold"), 1).alias("avg_tickets_per_flight"),
            F.round(F.avg("flight_revenue"), 2).alias("avg_revenue_per_flight"),
        )
        .orderBy("abc_class")
    )

    q3_global = bookings.agg(
        F.count("booking_id").alias("total_bookings"),
        F.countDistinct("flight_id").alias("distinct_flights"),
        F.countDistinct("passenger_id").alias("distinct_passengers"),
        F.round(F.sum("price"), 2).alias("total_revenue"),
        F.round(F.avg("price"), 2).alias("avg_price"),
        F.round(F.min("price"), 2).alias("min_price"),
        F.round(F.max("price"), 2).alias("max_price"),
    ).collect()[0].asDict()

    print("\n=== FASE 1 - CONSULTA 3A: Distribuição Tarifária por Zona de Cabine ===")
    q3_zones_df.show(truncate=False)

    print("\n=== FASE 1 - CONSULTA 3B: Curva ABC (Pareto) de Receita por Voo ===")
    q3_abc_summary_df.show(truncate=False)

    results["q3_bookings_pareto"] = {
        "global_summary": q3_global,
        "cabin_zones": [r.asDict() for r in q3_zones_df.collect()],
        "abc_summary": [r.asDict() for r in q3_abc_summary_df.collect()],
        "top10_flights_revenue": [
            r.asDict() for r in flight_abc.orderBy("rev_rank").limit(10).collect()
        ],
    }

    with open(OUTPUT_DIR / "phase1_query_results.json", "w", encoding="utf-8") as f:
        json.dump(results, f, indent=2, ensure_ascii=False)

    return results


if __name__ == "__main__":
    spark = ingest_mod.create_spark_session("PUCRS-Fase2-02-Consultas-Fase1")
    try:
        run_phase1_queries(spark)
    finally:
        spark.stop()
