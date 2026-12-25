# ==============================================================================
# FASE 2 - INFRAESTRUTURA PARA GESTÃO DE DADOS (PUCRS)
# Script 04: Consultas na Nova Base e Análises Híbridas (Fase 1 + Fase 2)
# ==============================================================================
# Executa 3 consultas avançadas no Apache Spark:
#   - Consulta 1 (Nova Base - OurAirports): Panorama global de infraestrutura
#     aeroportuária e pistas por continente e ranking dos Top 3 países por
#     continente em capacidade de grandes aeroportos e pistas pavimentadas.
#   - Consulta 2 (Híbrida Fase 1 + Fase 2): Índice de Estresse Operacional vs.
#     Capacidade Física de Pistas — cruza movimentação real de voos/assentos e
#     porte de aeronaves (Oracle/Fase 1) com quantidade de pistas ativas e maior
#     pista em metros (OurAirports/Fase 2) via chave ICAO/IATA.
#   - Consulta 3 (Híbrida Fase 1 + Fase 2): Análise da Malha Intercontinental,
#     Distância Ortodrômica e Operações em Aeroportos de Alta Altitude (>= 1.500m),
#     classificando voos em Domésticos, Intracontinentais e Intercontinentais.
# ==============================================================================

import json
from pathlib import Path
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.functions import broadcast

from importlib import import_module
import sys
sys.path.insert(0, str(Path(__file__).resolve().parent))
ingest_mod = import_module("01_ingest_phase1_jdbc")
q1_mod = import_module("02_queries_phase1")

BASE_DIR = Path(__file__).resolve().parent.parent
SILVER_P1_DIR = BASE_DIR / "data" / "silver" / "phase1"
SILVER_P2_DIR = BASE_DIR / "data" / "silver" / "phase2"
OUTPUT_DIR = BASE_DIR / "output"

CONTINENT_LABELS = {
    "NA": "América do Norte",
    "EU": "Europa",
    "AS": "Ásia",
    "SA": "América do Sul",
    "AF": "África",
    "OC": "Oceania",
    "AN": "Antártida",
}


def build_airport_bridge(p1_airports, oa_airports, oa_runways_agg):
    """
    Constrói a ponte determinística (1:1) entre AIR_AIRPORTS (Fase 1) e
    OurAirports (Fase 2), resolvendo duplicidades de código ICAO/IATA com
    prioridade para aeródromos comerciais de maior porte (large > medium > small).
    """
    # Deduplicação por icao_norm em OurAirports
    w_icao = Window.partitionBy("icao_norm").orderBy(F.asc("type_priority"), F.desc("scheduled_service"), F.asc("id"))
    oa_by_icao = (
        oa_airports
        .filter(F.col("icao_norm").isNotNull() & (F.col("icao_norm") != ""))
        .withColumn("rn", F.row_number().over(w_icao))
        .filter(F.col("rn") == 1)
        .drop("rn")
        .alias("oa_i")
        .join(oa_runways_agg.alias("rw_i"), F.col("oa_i.id") == F.col("rw_i.airport_ref"), "left")
        .drop("airport_ref")
    )

    # Deduplicação por iata_code para fallback (caso o ICAO tenha mudado historicamente)
    w_iata = Window.partitionBy("iata_code").orderBy(F.asc("type_priority"), F.desc("scheduled_service"), F.asc("id"))
    oa_by_iata = (
        oa_airports
        .filter(F.col("iata_code").isNotNull() & (F.col("iata_code") != ""))
        .withColumn("rn", F.row_number().over(w_iata))
        .filter(F.col("rn") == 1)
        .drop("rn")
        .alias("oa_t")
        .join(oa_runways_agg.alias("rw_t"), F.col("oa_t.id") == F.col("rw_t.airport_ref"), "left")
        .drop("airport_ref")
    )

    # 1º passo: match prioritário por ICAO
    m_icao = (
        p1_airports.alias("p1")
        .join(oa_by_icao.alias("oa"), F.col("p1.icao") == F.col("oa.icao_norm"), "left")
    )

    matched_icao = m_icao.filter(F.col("oa.id").isNotNull()).select(
        F.col("p1.airport_id"),
        F.col("p1.icao").alias("p1_icao"),
        F.col("p1.iata").alias("p1_iata"),
        F.col("p1.name").alias("p1_name"),
        F.col("oa.id").alias("oa_id"),
        F.col("oa.type").alias("oa_type"),
        F.col("oa.continent").alias("oa_continent"),
        F.col("oa.iso_country").alias("oa_iso_country"),
        F.col("oa.municipality").alias("oa_municipality"),
        F.col("oa.elevation_m"),
        F.col("oa.scheduled_service"),
        F.col("oa.active_runways"),
        F.col("oa.paved_runways"),
        F.col("oa.lighted_runways"),
        F.col("oa.max_runway_len_m"),
        F.col("oa.avg_runway_len_m"),
        F.lit("ICAO").alias("match_method"),
    )

    # 2º passo: fallback por IATA para aeroportos sem match ICAO
    unmatched = m_icao.filter(F.col("oa.id").isNull()).select(
        F.col("p1.airport_id"),
        F.col("p1.icao"),
        F.col("p1.iata"),
        F.col("p1.name"),
    )
    matched_iata = (
        unmatched.alias("u")
        .join(oa_by_iata.alias("oa"), F.col("u.iata") == F.col("oa.iata_code"), "inner")
        .select(
            F.col("u.airport_id"),
            F.col("u.icao").alias("p1_icao"),
            F.col("u.iata").alias("p1_iata"),
            F.col("u.name").alias("p1_name"),
            F.col("oa.id").alias("oa_id"),
            F.col("oa.type").alias("oa_type"),
            F.col("oa.continent").alias("oa_continent"),
            F.col("oa.iso_country").alias("oa_iso_country"),
            F.col("oa.municipality").alias("oa_municipality"),
            F.col("oa.elevation_m"),
            F.col("oa.scheduled_service"),
            F.col("oa.active_runways"),
            F.col("oa.paved_runways"),
            F.col("oa.lighted_runways"),
            F.col("oa.max_runway_len_m"),
            F.col("oa.avg_runway_len_m"),
            F.lit("IATA_FALLBACK").alias("match_method"),
        )
    )

    return matched_icao.unionByName(matched_iata)


def run_phase2_and_hybrid_queries(spark: SparkSession) -> dict:
    # Tabelas da Nova Base (Fase 2 - Parquet)
    oa_airports = spark.read.parquet(str(SILVER_P2_DIR / "ourairports_airports"))
    oa_runways = spark.read.parquet(str(SILVER_P2_DIR / "ourairports_runways"))
    oa_countries = spark.read.parquet(str(SILVER_P2_DIR / "ourairports_countries"))

    # Tabelas da Base Original (Fase 1 - Parquet Silver ingerido via JDBC)
    p1_airports = spark.read.parquet(str(SILVER_P1_DIR / "air_airports"))
    p1_airports_geo = spark.read.parquet(str(SILVER_P1_DIR / "air_airports_geo"))
    p1_flights = spark.read.parquet(str(SILVER_P1_DIR / "air_flights"))
    p1_airplanes = spark.read.parquet(str(SILVER_P1_DIR / "air_airplanes"))
    p1_types = spark.read.parquet(str(SILVER_P1_DIR / "air_airplane_types"))
    p1_airlines = spark.read.parquet(str(SILVER_P1_DIR / "air_airlines"))

    results = {}

    # Agregação prévia de pistas ativas por aeródromo (reutilizada nas consultas)
    runways_by_ap = (
        oa_runways
        .filter(~F.col("is_closed"))
        .groupBy("airport_ref")
        .agg(
            F.count("id").alias("active_runways"),
            F.sum(F.when(F.col("is_paved"), 1).otherwise(0)).alias("paved_runways"),
            F.sum(F.when(F.col("is_lighted"), 1).otherwise(0)).alias("lighted_runways"),
            F.round(F.max("length_m"), 1).alias("max_runway_len_m"),
            F.round(F.avg("length_m"), 1).alias("avg_runway_len_m"),
        )
    )

    # ==========================================================================
    # CONSULTA 1 (NOVA BASE): Infraestrutura Aeroportuária e Capacidade de
    # Pistas por Continente + Top 3 Países por Continente (Window Functions)
    # ==========================================================================
    ap_infra = (
        oa_airports
        .filter(F.col("type") != "closed")
        .join(runways_by_ap, oa_airports["id"] == runways_by_ap["airport_ref"], "left")
        .join(broadcast(oa_countries.select(F.col("code").alias("iso_country"), "country_name")), "iso_country", "left")
    )

    # 1A: Panorama consolidado por continente
    q1_continent_df = (
        ap_infra
        .groupBy("continent")
        .agg(
            F.count("id").alias("total_active_airports"),
            F.sum(F.when(F.col("type") == "large_airport", 1).otherwise(0)).alias("large_airports"),
            F.sum(F.when(F.col("type") == "medium_airport", 1).otherwise(0)).alias("medium_airports"),
            F.sum(F.when(F.col("scheduled_service"), 1).otherwise(0)).alias("scheduled_airports"),
            F.coalesce(F.sum("active_runways"), F.lit(0)).alias("total_active_runways"),
            F.coalesce(F.sum("paved_runways"), F.lit(0)).alias("total_paved_runways"),
            F.coalesce(F.sum("lighted_runways"), F.lit(0)).alias("total_lighted_runways"),
            F.round(F.avg("max_runway_len_m"), 1).alias("avg_max_runway_m"),
            F.round(F.max("max_runway_len_m"), 1).alias("longest_runway_m"),
        )
        .withColumn("pct_paved_runways", F.round(F.col("total_paved_runways") / F.col("total_active_runways") * 100.0, 1))
        .withColumn("pct_lighted_runways", F.round(F.col("total_lighted_runways") / F.col("total_active_runways") * 100.0, 1))
        .orderBy(F.desc("total_active_airports"))
    )

    # 1B: Top 3 países por continente segundo grandes aeroportos e pistas pavimentadas
    country_infra = (
        ap_infra
        .filter(F.col("country_name").isNotNull())
        .groupBy("continent", "iso_country", "country_name")
        .agg(
            F.count("id").alias("total_airports"),
            F.sum(F.when(F.col("type") == "large_airport", 1).otherwise(0)).alias("large_airports"),
            F.sum(F.when(F.col("scheduled_service"), 1).otherwise(0)).alias("scheduled_airports"),
            F.coalesce(F.sum("paved_runways"), F.lit(0)).alias("paved_runways"),
        )
    )
    w_cont = Window.partitionBy("continent").orderBy(F.desc("large_airports"), F.desc("paved_runways"))
    q1_top_countries_df = (
        country_infra
        .withColumn("rank_in_continent", F.dense_rank().over(w_cont))
        .filter((F.col("rank_in_continent") <= 3) & (F.col("continent") != "AN"))
        .orderBy("continent", "rank_in_continent")
    )

    print("\n=== NOVA BASE - CONSULTA 1A: Infraestrutura Aeroportuária por Continente ===")
    q1_continent_df.show(truncate=False)

    print("\n=== NOVA BASE - CONSULTA 1B: Top 3 Países por Continente ===")
    q1_top_countries_df.show(20, truncate=False)

    results["q1_global_infrastructure"] = {
        "by_continent": [r.asDict() for r in q1_continent_df.collect()],
        "top3_countries_per_continent": [r.asDict() for r in q1_top_countries_df.collect()],
    }

    # ==========================================================================
    # CONSTRUÇÃO DA PONTE HÍBRIDA (FASE 1 <-> FASE 2) VIA ICAO / IATA
    # ==========================================================================
    bridge_df = build_airport_bridge(p1_airports, oa_airports, runways_by_ap).cache()
    match_stats = [r.asDict() for r in bridge_df.groupBy("match_method").count().collect()]
    total_p1_ap = p1_airports.count()
    total_matched = bridge_df.count()
    print(f"\n[Ponte Fase 1 x Fase 2] Match total: {total_matched:,}/{total_p1_ap:,} ({total_matched/total_p1_ap*100:.2f}%) | {match_stats}")
    results["bridge_match_stats"] = {
        "phase1_total_airports": total_p1_ap,
        "matched_airports": total_matched,
        "match_rate_pct": round(total_matched / total_p1_ap * 100.0, 2),
        "by_method": match_stats,
    }

    # ==========================================================================
    # CONSULTA 2 (HÍBRIDA FASE 1 + FASE 2): Índice de Estresse Operacional vs.
    # Capacidade Física de Pistas nos Hubs Globais
    # ==========================================================================
    flights_cap = (
        p1_flights
        .join(broadcast(p1_airplanes.select("airplane_id", "airplane_type_id", "capacity")), "airplane_id", "inner")
        .join(broadcast(p1_types.select("airplane_type_id", F.col("name").alias("aircraft_type"))), "airplane_type_id", "inner")
    )

    # União de decolagens e pousos para medir carga total sobre as pistas do aeroporto
    ap_ops = (
        flights_cap.select(F.col("from_airport_id").alias("airport_id"), "capacity", "aircraft_type")
        .unionAll(
            flights_cap.select(F.col("to_airport_id").alias("airport_id"), "capacity", "aircraft_type")
        )
        .groupBy("airport_id")
        .agg(
            F.count("*").alias("total_movements"),
            F.sum("capacity").alias("total_seats"),
            F.round(F.avg("capacity"), 1).alias("avg_aircraft_capacity"),
            F.max("capacity").alias("max_aircraft_capacity"),
            F.sum(F.when(F.col("capacity") >= 300, 1).otherwise(0)).alias("widebody_movements"),
        )
    )

    q2_stress_df = (
        ap_ops
        .join(bridge_df, "airport_id", "inner")
        .join(broadcast(p1_airports_geo.select("airport_id", "city", "country")), "airport_id", "left")
        .filter(F.col("active_runways").isNotNull() & (F.col("active_runways") > 0))
        .withColumn("movements_per_runway", F.round(F.col("total_movements") / F.col("active_runways"), 1))
        .withColumn("seats_per_runway", F.round(F.col("total_seats") / F.col("active_runways"), 0))
        .withColumn("widebody_share_pct", F.round(F.col("widebody_movements") / F.col("total_movements") * 100.0, 1))
        # Classificação de risco operacional considerando carga por pista e
        # compatibilidade física (operações widebody em pistas curtas < 2.000m)
        .withColumn(
            "infra_stress_tier",
            F.when(
                (F.col("movements_per_runway") >= 50)
                | ((F.col("widebody_movements") >= 15) & (F.col("max_runway_len_m") < 2000)),
                "CRITICO"
            )
             .when(F.col("movements_per_runway") >= 30, "ALTO")
             .when(F.col("movements_per_runway") >= 15, "MODERADO")
             .otherwise("BAIXO")
        )
    )

    # Top 15 aeroportos por Índice de Estresse (movimentos por pista ativa) entre hubs relevantes (>= 30 mov.)
    q2_top_stress = (
        q2_stress_df
        .filter(F.col("total_movements") >= 30)
        .orderBy(F.desc("movements_per_runway"), F.desc("total_movements"))
        .limit(15)
    )

    # Distribuição de movimentação por tipo de aeroporto OurAirports (large vs medium vs small)
    q2_by_type = (
        q2_stress_df
        .groupBy("oa_type")
        .agg(
            F.count("airport_id").alias("airports_with_flights"),
            F.sum("total_movements").alias("total_movements"),
            F.round(F.avg("active_runways"), 2).alias("avg_active_runways"),
            F.round(F.avg("max_runway_len_m"), 1).alias("avg_max_runway_m"),
            F.round(F.avg("movements_per_runway"), 1).alias("avg_mov_per_runway"),
            F.sum("widebody_movements").alias("total_widebody_movements"),
        )
        .orderBy(F.desc("total_movements"))
    )

    # Resumo por tier de estresse
    q2_tiers = (
        q2_stress_df
        .groupBy("infra_stress_tier")
        .agg(
            F.count("airport_id").alias("num_airports"),
            F.sum("total_movements").alias("total_movements"),
            F.round(F.avg("max_runway_len_m"), 1).alias("avg_max_runway_m"),
            F.round(F.avg("movements_per_runway"), 1).alias("avg_mov_per_runway"),
        )
        .orderBy(F.desc("avg_mov_per_runway"))
    )

    print("\n=== HÍBRIDA - CONSULTA 2A: Top 15 Hubs por Estresse Operacional (Mov./Pista) ===")
    q2_top_stress.select(
        "p1_icao", "p1_iata", "p1_name", "country", "oa_type",
        "total_movements", "active_runways", "movements_per_runway",
        "max_runway_len_m", "widebody_share_pct", "infra_stress_tier"
    ).show(15, truncate=False)

    print("\n=== HÍBRIDA - CONSULTA 2B: Movimentação da Fase 1 por Porte de Aeroporto (Fase 2) ===")
    q2_by_type.show(truncate=False)

    results["q2_hybrid_runway_stress"] = {
        "top15_stressed_hubs": [r.asDict() for r in q2_top_stress.collect()],
        "by_airport_type": [r.asDict() for r in q2_by_type.collect()],
        "by_stress_tier": [r.asDict() for r in q2_tiers.collect()],
    }

    # ==========================================================================
    # CONSULTA 3 (HÍBRIDA FASE 1 + FASE 2): Malha Intercontinental, Corredores
    # Globais e Operações em Aeroportos de Alta Altitude (>= 1.500m)
    # ==========================================================================
    orig_b = bridge_df.select(
        F.col("airport_id").alias("from_airport_id"),
        F.col("oa_continent").alias("orig_continent"),
        F.col("oa_iso_country").alias("orig_iso"),
        F.col("elevation_m").alias("orig_elev_m"),
        F.col("max_runway_len_m").alias("orig_max_rwy_m"),
        F.col("p1_icao").alias("orig_icao"),
        F.col("p1_name").alias("orig_name"),
    )
    dest_b = bridge_df.select(
        F.col("airport_id").alias("to_airport_id"),
        F.col("oa_continent").alias("dest_continent"),
        F.col("oa_iso_country").alias("dest_iso"),
        F.col("elevation_m").alias("dest_elev_m"),
    )
    geo_o = p1_airports_geo.select(
        F.col("airport_id").alias("from_airport_id"),
        F.col("latitude").alias("o_lat"),
        F.col("longitude").alias("o_lon"),
        F.col("country").alias("orig_country_p1"),
    )
    geo_d = p1_airports_geo.select(
        F.col("airport_id").alias("to_airport_id"),
        F.col("latitude").alias("d_lat"),
        F.col("longitude").alias("d_lon"),
    )

    hybrid_flights = (
        p1_flights
        .join(broadcast(p1_airplanes.select("airplane_id", "capacity")), "airplane_id", "inner")
        .join(broadcast(orig_b), "from_airport_id", "inner")
        .join(broadcast(dest_b), "to_airport_id", "inner")
        .join(broadcast(geo_o), "from_airport_id", "inner")
        .join(broadcast(geo_d), "to_airport_id", "inner")
        .withColumn("distance_km", q1_mod.haversine_km(F.col("o_lat"), F.col("o_lon"), F.col("d_lat"), F.col("d_lon")))
        .withColumn(
            "network_scope",
            F.when(F.col("orig_iso") == F.col("dest_iso"), "DOMESTICO")
             .when(F.col("orig_continent") == F.col("dest_continent"), "INTRACONTINENTAL_INTL")
             .otherwise("INTERCONTINENTAL")
        )
        # Corredor continental não direcional (ex.: EU <-> NA)
        .withColumn(
            "corridor",
            F.when(F.col("orig_continent") <= F.col("dest_continent"),
                   F.concat_ws(" <-> ", F.col("orig_continent"), F.col("dest_continent")))
             .otherwise(F.concat_ws(" <-> ", F.col("dest_continent"), F.col("orig_continent")))
        )
        # Faixa de altitude do aeroporto de decolagem (densidade do ar afeta pista/carga)
        .withColumn(
            "altitude_band",
            F.when(F.col("orig_elev_m").isNull(), "NAO_INFORMADA")
             .when(F.col("orig_elev_m") >= 1500, "ALTA_ALTITUDE (>=1500m)")
             .when(F.col("orig_elev_m") >= 500, "MEDIA_ALTITUDE (500-1499m)")
             .otherwise("BAIXA_ALTITUDE (<500m)")
        )
    )

    # 3A: Breakdown Doméstico vs Intracontinental vs Intercontinental
    q3_scope_df = (
        hybrid_flights
        .groupBy("network_scope")
        .agg(
            F.count("flight_id").alias("total_flights"),
            F.sum("capacity").alias("total_seats"),
            F.round(F.avg("capacity"), 1).alias("avg_capacity"),
            F.round(F.avg("distance_km"), 1).alias("avg_distance_km"),
            F.round(F.avg("duration_min") / 60.0, 2).alias("avg_duration_hr"),
            F.round(F.sum(F.col("capacity") * F.col("distance_km")) / 1_000_000.0, 2).alias("total_ask_millions"),
        )
        .orderBy(F.desc("total_flights"))
    )

    # 3B: Top 10 Corredores Intercontinentais
    q3_corridors_df = (
        hybrid_flights
        .filter(F.col("network_scope") == "INTERCONTINENTAL")
        .groupBy("corridor")
        .agg(
            F.count("flight_id").alias("total_flights"),
            F.sum("capacity").alias("total_seats"),
            F.round(F.avg("distance_km"), 1).alias("avg_distance_km"),
            F.round(F.avg("duration_min") / 60.0, 2).alias("avg_duration_hr"),
            F.round(F.sum(F.col("capacity") * F.col("distance_km")) / 1_000_000.0, 2).alias("total_ask_millions"),
        )
        .orderBy(F.desc("total_flights"))
        .limit(10)
    )

    # 3C: Impacto da Altitude do Aeroporto de Origem sobre Pistas e Operação
    q3_altitude_df = (
        hybrid_flights
        .filter(F.col("orig_elev_m").isNotNull())
        .groupBy("altitude_band")
        .agg(
            F.count("flight_id").alias("departures"),
            F.countDistinct("from_airport_id").alias("distinct_airports"),
            F.round(F.avg("orig_elev_m"), 1).alias("avg_elev_m"),
            F.round(F.avg("orig_max_rwy_m"), 1).alias("avg_max_rwy_m"),
            F.round(F.avg("capacity"), 1).alias("avg_aircraft_capacity"),
            F.round(F.avg("distance_km"), 1).alias("avg_distance_km"),
        )
        .orderBy(F.desc("avg_elev_m"))
    )

    # Top 8 aeroportos de alta altitude mais movimentados
    q3_top_high_alt = (
        hybrid_flights
        .filter(F.col("orig_elev_m") >= 1500)
        .groupBy("orig_icao", "orig_name", "orig_country_p1", "orig_elev_m", "orig_max_rwy_m")
        .agg(
            F.count("flight_id").alias("departures"),
            F.round(F.avg("capacity"), 1).alias("avg_capacity"),
            F.round(F.avg("distance_km"), 1).alias("avg_distance_km"),
        )
        .orderBy(F.desc("departures"))
        .limit(8)
    )

    print("\n=== HÍBRIDA - CONSULTA 3A: Escopo da Malha (Doméstico / Intracont. / Intercont.) ===")
    q3_scope_df.show(truncate=False)

    print("\n=== HÍBRIDA - CONSULTA 3B: Top 10 Corredores Intercontinentais ===")
    q3_corridors_df.show(truncate=False)

    print("\n=== HÍBRIDA - CONSULTA 3C: Operações por Faixa de Altitude ===")
    q3_altitude_df.show(truncate=False)

    print("\n=== HÍBRIDA - CONSULTA 3D: Top Aeroportos de Alta Altitude (>= 1.500m) ===")
    q3_top_high_alt.show(truncate=False)

    results["q3_hybrid_intercontinental_altitude"] = {
        "network_scope": [r.asDict() for r in q3_scope_df.collect()],
        "top10_intercontinental_corridors": [r.asDict() for r in q3_corridors_df.collect()],
        "by_altitude_band": [r.asDict() for r in q3_altitude_df.collect()],
        "top_high_altitude_airports": [r.asDict() for r in q3_top_high_alt.collect()],
    }

    bridge_df.unpersist()

    with open(OUTPUT_DIR / "phase2_query_results.json", "w", encoding="utf-8") as f:
        json.dump(results, f, indent=2, ensure_ascii=False)

    return results


if __name__ == "__main__":
    spark = ingest_mod.create_spark_session("PUCRS-Fase2-04-Consultas-Hibridas")
    try:
        run_phase2_and_hybrid_queries(spark)
    finally:
        spark.stop()
