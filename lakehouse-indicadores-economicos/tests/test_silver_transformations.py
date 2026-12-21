"""Testes unitarios PySpark para as transformacoes Bronze, Quality e Silver."""

from __future__ import annotations

import json
from datetime import date, datetime
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DateType,
    DecimalType,
    DoubleType,
    FloatType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.transformations.bronze import transform_awesomeapi_bronze, transform_bcb_bronze
from src.transformations.silver import transform_awesomeapi_silver, transform_bcb_silver


def _bcb_bronze_schema() -> StructType:
    return StructType(
        [
            StructField("data", StringType(), True),
            StructField("valor", StringType(), True),
            StructField("_ingested_at", TimestampType(), True),
            StructField("_execution_date", DateType(), True),
            StructField("_source_system", StringType(), True),
            StructField("_source_file", StringType(), True),
        ]
    )


def _awesome_bronze_schema() -> StructType:
    return StructType(
        [
            StructField("code", StringType(), True),
            StructField("codein", StringType(), True),
            StructField("name", StringType(), True),
            StructField("high", StringType(), True),
            StructField("low", StringType(), True),
            StructField("varBid", StringType(), True),
            StructField("pctChange", StringType(), True),
            StructField("bid", StringType(), True),
            StructField("ask", StringType(), True),
            StructField("timestamp", StringType(), True),
            StructField("create_date", StringType(), True),
            StructField("_ingested_at", TimestampType(), True),
            StructField("_execution_date", DateType(), True),
            StructField("_source_system", StringType(), True),
            StructField("_source_file", StringType(), True),
        ]
    )


def test_transform_bronze_adds_required_metadata(spark: SparkSession) -> None:
    raw_bcb = spark.createDataFrame(
        [
            (
                "02/01/2025",
                "6.1923",
                "/Volumes/economic_lakehouse/landing/raw_files/bcb/serie_1/dt=2025-01-15/payload.json",
            )
        ],
        schema=["data", "valor", "_source_file"],
    )
    ts = datetime(2025, 1, 15, 12, 0, 0)
    bronze_bcb = transform_bcb_bronze(raw_bcb, execution_date="2025-01-15", ingested_at=ts)

    row = bronze_bcb.collect()[0]
    assert row["_execution_date"] == date(2025, 1, 15)
    assert row["_source_system"] == "bcb_sgs"
    assert row["_ingested_at"] == ts
    assert "serie_1" in row["_source_file"]

    raw_awesome = spark.createDataFrame(
        [("5.80", "5.82", "5.85", "5.78", "1735862400")],
        schema=["bid", "ask", "high", "low", "timestamp"],
    )
    bronze_awesome = transform_awesomeapi_bronze(
        raw_awesome,
        execution_date=date(2025, 1, 15),
        ingested_at=ts,
    )
    assert bronze_awesome.collect()[0]["_source_system"] == "awesomeapi"
    assert "code" in bronze_awesome.columns


def test_bcb_silver_valid_records_decimal_precision_and_negative_ipca(
    spark: SparkSession,
) -> None:
    exec_dt = date(2025, 1, 15)
    ts = datetime(2025, 1, 15, 12, 0, 0)
    rows = [
        (
            "02/01/2025",
            "6.192345",
            ts,
            exec_dt,
            "bcb_sgs",
            "/Volumes/economic_lakehouse/landing/raw_files/bcb/serie_1/dt=2025-01-15/payload.json",
        ),
        (
            "02/01/2025",
            "0.045513",
            ts,
            exec_dt,
            "bcb_sgs",
            "/Volumes/economic_lakehouse/landing/raw_files/bcb/serie_11/dt=2025-01-15/payload.json",
        ),
        (
            "01/01/2025",
            "-0.25",
            ts,
            exec_dt,
            "bcb_sgs",
            "/Volumes/economic_lakehouse/landing/raw_files/bcb/serie_433/dt=2025-01-15/payload.json",
        ),
    ]
    bronze_df = spark.createDataFrame(rows, schema=_bcb_bronze_schema())

    silver_df, quarantine_df = transform_bcb_silver(bronze_df, updated_at=ts)

    assert quarantine_df.count() == 0
    assert isinstance(silver_df.schema["valor"].dataType, DecimalType)
    assert silver_df.schema["valor"].dataType == DecimalType(18, 6)
    for field in silver_df.schema.fields:
        assert not isinstance(field.dataType, (FloatType, DoubleType))

    collected = {r["codigo_serie"]: r for r in silver_df.collect()}
    assert collected[1]["valor"] == Decimal("6.192345")
    assert collected[1]["data_referencia"] == date(2025, 1, 2)
    assert collected[11]["valor"] == Decimal("0.045513")
    # IPCA negativo (deflacao) deve ser aceito na Silver.
    assert collected[433]["valor"] == Decimal("-0.250000")


def test_bcb_silver_routes_corrupted_and_non_positive_to_quarantine(
    spark: SparkSession,
) -> None:
    exec_dt = date(2025, 1, 15)
    ts = datetime(2025, 1, 15, 12, 0, 0)
    rows = [
        (
            "99/99/2025",
            "5.50",
            ts,
            exec_dt,
            "bcb_sgs",
            "/Volumes/x/landing/raw_files/bcb/serie_1/dt=2025-01-15/payload.json",
        ),
        (
            "02/01/2025",
            "invalido",
            ts,
            exec_dt,
            "bcb_sgs",
            "/Volumes/x/landing/raw_files/bcb/serie_1/dt=2025-01-15/payload.json",
        ),
        (
            "02/01/2025",
            "0.00",
            ts,
            exec_dt,
            "bcb_sgs",
            "/Volumes/x/landing/raw_files/bcb/serie_1/dt=2025-01-15/payload.json",
        ),
        (
            "02/01/2025",
            "-0.01",
            ts,
            exec_dt,
            "bcb_sgs",
            "/Volumes/x/landing/raw_files/bcb/serie_11/dt=2025-01-15/payload.json",
        ),
        (
            "02/01/2025",
            "10.00",
            ts,
            exec_dt,
            "bcb_sgs",
            "/Volumes/x/landing/raw_files/bcb/serie_999/dt=2025-01-15/payload.json",
        ),
    ]
    bronze_df = spark.createDataFrame(rows, schema=_bcb_bronze_schema())

    silver_df, quarantine_df = transform_bcb_silver(bronze_df, updated_at=ts)

    assert silver_df.count() == 0
    quarantine_rows = quarantine_df.collect()
    assert len(quarantine_rows) == 5

    reasons = {r["motivo_rejeicao"] for r in quarantine_rows}
    assert "data_referencia_invalida" in reasons
    assert "valor_invalido" in reasons
    assert "valor_nao_positivo" in reasons
    assert "codigo_serie_invalido" in reasons

    for r in quarantine_rows:
        assert r["tabela_origem"] == "bronze.bcb_sgs_raw"
        assert r["_execution_date"] == exec_dt
        assert isinstance(json.loads(r["payload_bruto"]), dict)


def test_bcb_silver_deduplicates_keeping_most_recent_ingestion(spark: SparkSession) -> None:
    exec_dt = date(2025, 1, 15)
    older_ts = datetime(2025, 1, 15, 10, 0, 0)
    newer_ts = datetime(2025, 1, 15, 14, 0, 0)
    path = "/Volumes/x/landing/raw_files/bcb/serie_1/dt=2025-01-15/payload.json"

    rows = [
        ("02/01/2025", "5.8000", older_ts, exec_dt, "bcb_sgs", path),
        ("02/01/2025", "5.8500", newer_ts, exec_dt, "bcb_sgs", path),
    ]
    bronze_df = spark.createDataFrame(rows, schema=_bcb_bronze_schema())

    silver_df, quarantine_df = transform_bcb_silver(bronze_df, updated_at=newer_ts)

    assert quarantine_df.count() == 0
    collected = silver_df.collect()
    assert len(collected) == 1
    assert collected[0]["valor"] == Decimal("5.850000")


def test_awesomeapi_silver_extracts_pair_from_file_and_deduplicates(
    spark: SparkSession,
) -> None:
    exec_dt = date(2025, 1, 15)
    ts = datetime(2025, 1, 15, 12, 0, 0)
    path = (
        "/Volumes/economic_lakehouse/landing/raw_files/"
        "awesomeapi/USD-BRL/dt=2025-01-15/payload.json"
    )

    # Primeiro item tem code/codein; segundo (mais recente no mesmo dia UTC) omite code/codein.
    rows = [
        (
            "USD",
            "BRL",
            "Dolar",
            "5.90",
            "5.80",
            "0.01",
            "0.17",
            "5.8400",
            "5.8500",
            "1735804800",  # 2025-01-02 08:00:00 UTC
            "2025-01-02 08:00:00",
            ts,
            exec_dt,
            "awesomeapi",
            path,
        ),
        (
            None,
            None,
            None,
            "5.95",
            "5.82",
            "0.03",
            "0.51",
            "5.8900",
            "5.9000",
            "1735848000",  # 2025-01-02 20:00:00 UTC (mais recente no mesmo dia)
            None,
            ts,
            exec_dt,
            "awesomeapi",
            path,
        ),
    ]
    bronze_df = spark.createDataFrame(rows, schema=_awesome_bronze_schema())

    silver_df, quarantine_df = transform_awesomeapi_silver(bronze_df, updated_at=ts)

    assert quarantine_df.count() == 0
    for col_name in ("bid", "ask", "high", "low"):
        assert silver_df.schema[col_name].dataType == DecimalType(18, 6)

    collected = silver_df.collect()
    assert len(collected) == 1
    assert collected[0]["par_moeda"] == "USD-BRL"
    assert collected[0]["data_referencia"] == date(2025, 1, 2)
    assert collected[0]["bid"] == Decimal("5.890000")


def test_awesomeapi_silver_quarantines_invalid_quotes(spark: SparkSession) -> None:
    exec_dt = date(2025, 1, 15)
    ts = datetime(2025, 1, 15, 12, 0, 0)
    path = "/Volumes/x/landing/raw_files/awesomeapi/BTC-BRL/dt=2025-01-15/payload.json"

    rows = [
        # bid negativo
        (
            None,
            None,
            None,
            "500000",
            "490000",
            "0",
            "0",
            "-10",
            "500000",
            "1735848000",
            None,
            ts,
            exec_dt,
            "awesomeapi",
            path,
        ),
        # low > high
        (
            None,
            None,
            None,
            "480000",
            "510000",
            "0",
            "0",
            "495000",
            "496000",
            "1735848000",
            None,
            ts,
            exec_dt,
            "awesomeapi",
            path,
        ),
        # timestamp invalido e ask nulo
        (
            None,
            None,
            None,
            "500000",
            "490000",
            "0",
            "0",
            "495000",
            None,
            "nao_epoch",
            None,
            ts,
            exec_dt,
            "awesomeapi",
            path,
        ),
    ]
    bronze_df = spark.createDataFrame(rows, schema=_awesome_bronze_schema())

    silver_df, quarantine_df = transform_awesomeapi_silver(bronze_df, updated_at=ts)

    assert silver_df.count() == 0
    quarantine_rows = quarantine_df.collect()
    assert len(quarantine_rows) == 3

    reasons_blob = " | ".join(r["motivo_rejeicao"] for r in quarantine_rows)
    assert "cotacao_nao_positiva" in reasons_blob
    assert "low_maior_que_high" in reasons_blob
    assert "timestamp_invalido" in reasons_blob
    assert "cotacao_nula_ou_invalida" in reasons_blob
