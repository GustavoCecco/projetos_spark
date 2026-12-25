# ==============================================================================
# FASE 2 - INFRAESTRUTURA PARA GESTÃO DE DADOS (PUCRS)
# Script 01: Integração da Base Relacional da Fase 1 com Apache Spark via JDBC
# ==============================================================================
# Objetivo:
#   - Inicializar uma SparkSession otimizada (AQE, Kryo, Broadcast Join, UTC).
#   - Conectar-se à base relacional da Fase 1 via protocolo JDBC (suportando
#     Oracle Database Free com ojdbc11 em produção/Docker e SQLite JDBC para
#     execução portátil local).
#   - Aplicar leitura paralela particionada nas tabelas fato de maior volume
#     (AIR_FLIGHTS e AIR_BOOKINGS) com fetchsize ajustado e Predicate Pushdown.
#   - Executar higienização (TRIM de colunas CHAR, padronização de tipos numéricos
#     e conversão de datas/timestamps) e persistir em camada Silver (Parquet/Snappy).
# ==============================================================================

import os
import json
import time
from pathlib import Path
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType, DoubleType

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
SILVER_P1_DIR = DATA_DIR / "silver" / "phase1"
OUTPUT_DIR = BASE_DIR / "output"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
SILVER_P1_DIR.mkdir(parents=True, exist_ok=True)


def create_spark_session(app_name: str = "PUCRS-Fase2-AirAnalytics") -> SparkSession:
    """
    Cria e configura a SparkSession com otimizações de desempenho para
    processamento analítico (OLAP) e integração JDBC.
    """
    builder = (
        SparkSession.builder
        .appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        # Adaptive Query Execution (AQE): otimiza dinamicamente planos em runtime
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        # Threshold de 10 MB para Broadcast Hash Join automático em dimensões
        .config("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))
        # Redução de shuffle partitions para workloads em nó único / cluster pequeno
        .config("spark.sql.shuffle.partitions", "8")
        # Padronização de timezone e formato Parquet com compressão Snappy
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.compression.codec", "snappy")
        # Serialização Kryo mais compacta e rápida que JavaSerializer padrão
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        # Evita sobrecarga de memória no driver em ambiente local
        .config("spark.driver.memory", "2g")
    )

    # Anexa JAR JDBC local (SQLite ou Oracle ojdbc11) caso fornecido via variável
    jdbc_jar = os.getenv("JDBC_JAR_PATH")
    if jdbc_jar and Path(jdbc_jar).exists():
        builder = builder.config("spark.jars", jdbc_jar)
    elif os.getenv("DB_ENGINE", "sqlite").lower() == "oracle":
        # Em ambiente Docker/cluster com acesso Maven, baixa o driver oficial ojdbc11
        builder = builder.config(
            "spark.jars.packages",
            "com.oracle.database.jdbc:ojdbc11:23.4.0.24.05"
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def get_jdbc_config() -> dict:
    """
    Retorna os parâmetros JDBC para conexão com o banco relacional da Fase 1.
    Suporta Oracle Database Free (padrão Docker da Fase 1) e SQLite (espelho local).
    """
    engine = os.getenv("DB_ENGINE", "sqlite").lower()
    if engine == "oracle":
        host = os.getenv("ORACLE_HOST", "oracle-db")
        port = os.getenv("ORACLE_PORT", "1521")
        service = os.getenv("ORACLE_SERVICE", "FREEPDB1")
        return {
            "engine": "oracle",
            "url": f"jdbc:oracle:thin:@//{host}:{port}/{service}",
            "driver": "oracle.jdbc.OracleDriver",
            "user": os.getenv("ORACLE_USER", "system"),
            "password": os.getenv("ORACLE_PASSWORD", "oracle"),
            "fetchsize": "10000",  # Substitui o default de 10 linhas do driver Oracle
        }
    else:
        db_path = (DATA_DIR / "air_phase1.db").as_posix()
        return {
            "engine": "sqlite",
            "url": f"jdbc:sqlite:{db_path}",
            "driver": "org.sqlite.JDBC",
            "user": "",
            "password": "",
            "fetchsize": "10000",
        }


def read_jdbc_table(
    spark: SparkSession,
    jdbc_cfg: dict,
    table_name: str,
    partition_col: str | None = None,
    num_partitions: int = 4,
) -> DataFrame:
    """
    Lê uma tabela relacional via JDBC. Para tabelas fato volumosas, executa uma
    consulta agregada (MIN/MAX) com pushdown no SGBD para calcular dinamicamente
    lowerBound e upperBound e habilitar leitura paralela particionada.
    """
    base_opts = {
        "url": jdbc_cfg["url"],
        "driver": jdbc_cfg["driver"],
        "fetchsize": jdbc_cfg["fetchsize"],
        "pushDownPredicate": "true",
    }
    if jdbc_cfg["user"]:
        base_opts["user"] = jdbc_cfg["user"]
        base_opts["password"] = jdbc_cfg["password"]

    if partition_col:
        # Subconsulta leve executada no SGBD para obter limites da chave primária
        bounds_query = (
            f"(SELECT MIN({partition_col}) AS min_id, "
            f"MAX({partition_col}) AS max_id FROM {table_name}) bounds_t"
        )
        bounds_row = (
            spark.read.format("jdbc")
            .options(**base_opts, dbtable=bounds_query)
            .load()
            .collect()[0]
        )
        lower_bound = int(bounds_row["min_id"])
        upper_bound = int(bounds_row["max_id"])

        return (
            spark.read.format("jdbc")
            .options(
                **base_opts,
                dbtable=table_name,
                partitionColumn=partition_col,
                lowerBound=str(lower_bound),
                upperBound=str(upper_bound),
                numPartitions=str(num_partitions),
            )
            .load()
        )

    return spark.read.format("jdbc").options(**base_opts, dbtable=table_name).load()


def clean_and_persist_phase1(spark: SparkSession) -> dict:
    """
    Executa a ingestão completa das 8 tabelas da Fase 1 via JDBC, aplica
    transformações de padronização (Silver) e salva em formato Parquet (Snappy).
    """
    jdbc_cfg = get_jdbc_config()
    metrics = {"engine": jdbc_cfg["engine"], "tables": {}}

    # Tabelas dimensão (leitura single-partition) e fato (leitura particionada)
    tables_spec = [
        ("AIR_AIRLINES", None, 1),
        ("AIR_AIRPLANE_TYPES", None, 1),
        ("AIR_AIRPLANES", None, 1),
        ("AIR_AIRPORTS", None, 1),
        ("AIR_AIRPORTS_GEO", None, 1),
        ("AIR_FLIGHTS_SCHEDULES", None, 1),
        ("AIR_FLIGHTS", "FLIGHT_ID", 4),
        ("AIR_BOOKINGS", "BOOKING_ID", 8),
    ]

    for tbl, part_col, n_parts in tables_spec:
        t0 = time.perf_counter()
        df = read_jdbc_table(spark, jdbc_cfg, tbl, part_col, n_parts)

        # Padronização de nomes de colunas para minúsculas (convenção Lakehouse)
        df = df.toDF(*[c.lower() for c in df.columns])

        # Transformações específicas por tabela (TRIM de CHAR, cast numérico, timestamps)
        if tbl == "AIR_AIRLINES":
            df = (
                df.withColumn("airline_id", F.col("airline_id").cast(IntegerType()))
                .withColumn("iata", F.upper(F.trim(F.col("iata"))))
                .withColumn("airline_name", F.trim(F.col("airline_name")))
                .withColumn("base_airport_id", F.col("base_airport_id").cast(IntegerType()))
            )
        elif tbl == "AIR_AIRPLANE_TYPES":
            df = (
                df.withColumn("airplane_type_id", F.col("airplane_type_id").cast(IntegerType()))
                .withColumn("name", F.trim(F.col("name")))
            )
        elif tbl == "AIR_AIRPLANES":
            df = (
                df.withColumn("airplane_id", F.col("airplane_id").cast(IntegerType()))
                .withColumn("airline_id", F.col("airline_id").cast(IntegerType()))
                .withColumn("airplane_type_id", F.col("airplane_type_id").cast(IntegerType()))
                .withColumn("capacity", F.col("capacity").cast(IntegerType()))
            )
        elif tbl == "AIR_AIRPORTS":
            df = (
                df.withColumn("airport_id", F.col("airport_id").cast(IntegerType()))
                .withColumn("iata", F.upper(F.trim(F.col("iata"))))
                .withColumn("icao", F.upper(F.trim(F.col("icao"))))
                .withColumn("name", F.trim(F.col("name")))
            )
        elif tbl == "AIR_AIRPORTS_GEO":
            df = (
                df.withColumn("airport_id", F.col("airport_id").cast(IntegerType()))
                .withColumn("name", F.trim(F.col("name")))
                .withColumn("city", F.upper(F.trim(F.col("city"))))
                .withColumn("country", F.upper(F.trim(F.col("country"))))
                .withColumn("latitude", F.col("latitude").cast(DoubleType()))
                .withColumn("longitude", F.col("longitude").cast(DoubleType()))
            )
        elif tbl == "AIR_FLIGHTS":
            df = (
                df.withColumn("flight_id", F.col("flight_id").cast(LongType()))
                .withColumn("flightno", F.upper(F.trim(F.col("flightno"))))
                .withColumn("airline_id", F.col("airline_id").cast(IntegerType()))
                .withColumn("from_airport_id", F.col("from_airport_id").cast(IntegerType()))
                .withColumn("to_airport_id", F.col("to_airport_id").cast(IntegerType()))
                .withColumn("airplane_id", F.col("airplane_id").cast(IntegerType()))
                .withColumn("departure", F.to_timestamp("departure"))
                .withColumn("arrival", F.to_timestamp("arrival"))
                # Duração do voo em minutos calculada na camada Silver
                .withColumn(
                    "duration_min",
                    (F.unix_timestamp("arrival") - F.unix_timestamp("departure")) / 60.0
                )
            )
        elif tbl == "AIR_FLIGHTS_SCHEDULES":
            df = (
                df.withColumn("flightno", F.upper(F.trim(F.col("flightno"))))
                .withColumn("airline_id", F.col("airline_id").cast(IntegerType()))
                .withColumn("from_airport_id", F.col("from_airport_id").cast(IntegerType()))
                .withColumn("to_airport_id", F.col("to_airport_id").cast(IntegerType()))
                .withColumn("departure", F.to_date("departure"))
                .withColumn("arrival", F.to_date("arrival"))
            )
        elif tbl == "AIR_BOOKINGS":
            df = (
                df.withColumn("booking_id", F.col("booking_id").cast(LongType()))
                .withColumn("flight_id", F.col("flight_id").cast(LongType()))
                .withColumn("passenger_id", F.col("passenger_id").cast(IntegerType()))
                .withColumn("seat", F.upper(F.trim(F.col("seat"))))
                .withColumn("price", F.col("price").cast(DoubleType()))
            )

        out_path = SILVER_P1_DIR / tbl.lower()
        df.write.mode("overwrite").parquet(str(out_path))

        row_count = spark.read.parquet(str(out_path)).count()
        parquet_bytes = sum(p.stat().st_size for p in out_path.rglob("*.parquet"))
        elapsed = round(time.perf_counter() - t0, 2)

        metrics["tables"][tbl] = {
            "rows": row_count,
            "jdbc_partitions": n_parts,
            "partition_column": part_col,
            "parquet_kb": round(parquet_bytes / 1024, 2),
            "elapsed_sec": elapsed,
        }
        print(
            f"[JDBC -> Parquet] {tbl:22s} | linhas={row_count:>8,} | "
            f"partições={n_parts} | tamanho={parquet_bytes/1024:>8.1f} KB | {elapsed:.2f}s"
        )

    # Auditoria de integridade referencial entre AIR_FLIGHTS e AIR_BOOKINGS
    flights_df = spark.read.parquet(str(SILVER_P1_DIR / "air_flights"))
    bookings_df = spark.read.parquet(str(SILVER_P1_DIR / "air_bookings"))
    overlap = flights_df.select("flight_id").join(
        bookings_df.select("flight_id").distinct(), on="flight_id", how="inner"
    ).count()
    metrics["audit_flights_bookings_overlap"] = overlap
    print(f"[Auditoria] Interseção flight_id (AIR_FLIGHTS x AIR_BOOKINGS): {overlap}")

    with open(OUTPUT_DIR / "phase1_ingestion_metrics.json", "w", encoding="utf-8") as f:
        json.dump(metrics, f, indent=2, ensure_ascii=False)

    return metrics


if __name__ == "__main__":
    spark = create_spark_session("PUCRS-Fase2-01-Ingestao-JDBC-Fase1")
    try:
        clean_and_persist_phase1(spark)
    finally:
        spark.stop()
