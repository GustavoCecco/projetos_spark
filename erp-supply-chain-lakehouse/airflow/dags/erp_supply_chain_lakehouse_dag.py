"""Apache Airflow DAG: ERP & Supply Chain Data Lakehouse (Dual-Mode Medallion).

Orchestrates daily end-to-end execution across 5 TaskGroups:
  1. `tg_replay_and_extract` : ERP daily replay + incremental Landing Parquet + UC Volume upload
  2. `tg_bronze_layer`       : Landing Parquet -> Bronze Delta (replaceWhere idempotency)
  3. `tg_silver_layer`       : Dedup, PII SHA-256 masking, DQ Quarantine, SCD Type 2 Merge
  4. `tg_gold_layer`         : Star Schema (Dims/Facts) + 3 Business Marts
  5. `tg_dq_audit_summary`   : Logs daily DQ observability metrics & fails on threshold breach

Supports:
  - `EXECUTION_MODE=local`      : Runs PySpark/Delta jobs directly in the Airflow container.
  - `EXECUTION_MODE=databricks` : Uploads Landing Parquet to Unity Catalog Volume and
                                  triggers Databricks Serverless Jobs via `DatabricksRunNowOperator`.
  - Airflow backfill across date ranges (`{{ ds }}`) and manual UI triggers with
    optional `ref_date_override` and `inject_anomalies` params.
"""

from __future__ import annotations

import logging
import os
from datetime import UTC, date, datetime, timedelta

from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator
from airflow.utils.task_group import TaskGroup

from airflow import DAG

logger = logging.getLogger("airflow.dag.erp_supply_chain_lakehouse")

EXECUTION_MODE = os.getenv("EXECUTION_MODE", "local").strip().lower()
DATABRICKS_JOB_ID = os.getenv("DATABRICKS_JOB_ID", "").strip()
DATABRICKS_BRONZE_JOB_ID = os.getenv("DATABRICKS_BRONZE_JOB_ID", "").strip()
DATABRICKS_SILVER_JOB_ID = os.getenv("DATABRICKS_SILVER_JOB_ID", "").strip()
DATABRICKS_GOLD_JOB_ID = os.getenv("DATABRICKS_GOLD_JOB_ID", "").strip()

# Jinja template: uses Airflow logical date `{{ ds }}` for scheduled runs & backfills,
# or `params.ref_date_override` when testing a specific 2025 date via "Trigger DAG w/ config".
REF_DATE_TEMPLATE = "{{ params.ref_date_override or ds }}"

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
}


# =============================================================================
# PythonOperator callables (lazy imports keep DAG parsing fast and lightweight)
# =============================================================================
def _to_bool(value: bool | str) -> bool:
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in {"true", "1", "yes"}


def _run_replay_task(ref_date_str: str, inject_anomalies: bool | str) -> dict:
    from src.replay.load_daily_erp import run_daily_replay

    return run_daily_replay(
        date.fromisoformat(ref_date_str),
        inject_anomalies=_to_bool(inject_anomalies),
    )


def _run_extract_task(ref_date_str: str) -> dict:
    from src.ingestion.extract_to_landing import run_extraction

    return run_extraction(date.fromisoformat(ref_date_str))


def _run_upload_task(ref_date_str: str) -> list[str]:
    from src.config.settings import get_settings
    from src.ingestion.upload_to_databricks import upload_landing_batch

    settings = get_settings()
    if settings.execution_mode != "databricks":
        logger.info(
            "EXECUTION_MODE=%s: skipping Databricks Volume upload for ref_date=%s.",
            settings.execution_mode,
            ref_date_str,
        )
        return []
    return upload_landing_batch(date.fromisoformat(ref_date_str), settings=settings)


def _log_databricks_stage_complete(stage: str, ref_date_str: str) -> None:
    logger.info(
        "Databricks Serverless multi-task job already executed stage '%s' for ref_date=%s.",
        stage,
        ref_date_str,
    )


# =============================================================================
# DAG definition
# =============================================================================
with DAG(
    dag_id="erp_supply_chain_lakehouse",
    description="Dual-mode Medallion Lakehouse (ERP Postgres + WMS -> Bronze -> Silver -> Gold)",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1, tzinfo=UTC),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    render_template_as_native_obj=True,
    tags=["supply-chain", "medallion", "pyspark", "delta-lake", EXECUTION_MODE],
    params={
        "ref_date_override": Param(
            default="",
            type="string",
            title="Reference Date Override (optional)",
            description="YYYY-MM-DD (e.g. 2025-01-06). Leave empty to use Airflow logical date {{ ds }}.",
        ),
        "inject_anomalies": Param(
            default=False,
            type="boolean",
            title="Inject Controlled Anomalies",
            description="Inject ~2% realistic defects (duplicate PO, negative qty, null supplier, SCD2 changes).",
        ),
    },
) as dag:
    # ------------------------------------------------------------------
    # 1. Replay & Landing Extraction
    # ------------------------------------------------------------------
    with TaskGroup(
        group_id="tg_replay_and_extract",
        tooltip="Daily ERP replay, incremental watermark Parquet extract, and optional UC Volume upload",
    ) as tg_replay_and_extract:
        replay_daily_erp = PythonOperator(
            task_id="replay_daily_erp",
            python_callable=_run_replay_task,
            op_kwargs={
                "ref_date_str": REF_DATE_TEMPLATE,
                "inject_anomalies": "{{ params.inject_anomalies }}",
            },
        )

        extract_to_landing = PythonOperator(
            task_id="extract_to_landing",
            python_callable=_run_extract_task,
            op_kwargs={"ref_date_str": REF_DATE_TEMPLATE},
        )

        upload_to_databricks_volume = PythonOperator(
            task_id="upload_to_databricks_volume",
            python_callable=_run_upload_task,
            op_kwargs={"ref_date_str": REF_DATE_TEMPLATE},
        )

        replay_daily_erp >> extract_to_landing >> upload_to_databricks_volume

    # ------------------------------------------------------------------
    # 2. Bronze Layer
    # ------------------------------------------------------------------
    with TaskGroup(
        group_id="tg_bronze_layer",
        tooltip="Ingest Landing Parquet into Bronze Delta tables (idempotent replaceWhere)",
    ) as tg_bronze_layer:
        if EXECUTION_MODE == "databricks" and (DATABRICKS_BRONZE_JOB_ID or DATABRICKS_JOB_ID):
            DatabricksRunNowOperator(
                task_id="run_bronze_databricks",
                databricks_conn_id="databricks_default",
                job_id=int(DATABRICKS_BRONZE_JOB_ID or DATABRICKS_JOB_ID),
                job_parameters={"ref_date": REF_DATE_TEMPLATE},
            )
        else:
            BashOperator(
                task_id="run_bronze_local",
                bash_command=f"python -m src.jobs.bronze_ingestion --ref-date {REF_DATE_TEMPLATE}",
            )

    # ------------------------------------------------------------------
    # 3. Silver Layer (Dedup, PII Masking, DQ Quarantine, SCD2)
    # ------------------------------------------------------------------
    with TaskGroup(
        group_id="tg_silver_layer",
        tooltip="Standardize, deduplicate, mask PII, enforce DQ quarantine, and merge SCD2",
    ) as tg_silver_layer:
        if EXECUTION_MODE == "databricks" and DATABRICKS_SILVER_JOB_ID:
            DatabricksRunNowOperator(
                task_id="run_silver_databricks",
                databricks_conn_id="databricks_default",
                job_id=int(DATABRICKS_SILVER_JOB_ID),
                job_parameters={"ref_date": REF_DATE_TEMPLATE},
            )
        elif EXECUTION_MODE == "databricks" and DATABRICKS_JOB_ID:
            PythonOperator(
                task_id="silver_completed_in_databricks_workflow",
                python_callable=_log_databricks_stage_complete,
                op_kwargs={"stage": "silver", "ref_date_str": REF_DATE_TEMPLATE},
            )
        else:
            BashOperator(
                task_id="run_silver_local",
                bash_command=f"python -m src.jobs.silver_transform --ref-date {REF_DATE_TEMPLATE}",
            )

    # ------------------------------------------------------------------
    # 4. Gold Layer (Star Schema & Business Marts)
    # ------------------------------------------------------------------
    with TaskGroup(
        group_id="tg_gold_layer",
        tooltip="Build Gold dimensions, facts (SCD2 + ABC point-in-time) and business marts",
    ) as tg_gold_layer:
        if EXECUTION_MODE == "databricks" and DATABRICKS_GOLD_JOB_ID:
            DatabricksRunNowOperator(
                task_id="run_gold_databricks",
                databricks_conn_id="databricks_default",
                job_id=int(DATABRICKS_GOLD_JOB_ID),
                job_parameters={"ref_date": REF_DATE_TEMPLATE},
            )
        elif EXECUTION_MODE == "databricks" and DATABRICKS_JOB_ID:
            PythonOperator(
                task_id="gold_completed_in_databricks_workflow",
                python_callable=_log_databricks_stage_complete,
                op_kwargs={"stage": "gold", "ref_date_str": REF_DATE_TEMPLATE},
            )
        else:
            BashOperator(
                task_id="run_gold_local",
                bash_command=f"python -m src.jobs.gold_modeling --ref-date {REF_DATE_TEMPLATE}",
            )

    # ------------------------------------------------------------------
    # 5. Data Quality Audit Summary
    # ------------------------------------------------------------------
    with TaskGroup(
        group_id="tg_dq_audit_summary",
        tooltip="Log daily DQ observability metrics and alert if quarantine thresholds were breached",
    ) as tg_dq_audit_summary:
        if EXECUTION_MODE == "databricks":
            PythonOperator(
                task_id="audit_dq_databricks_summary",
                python_callable=_log_databricks_stage_complete,
                op_kwargs={"stage": "dq_audit", "ref_date_str": REF_DATE_TEMPLATE},
            )
        else:
            BashOperator(
                task_id="audit_dq_local_summary",
                bash_command=f"python -m src.jobs.dq_audit_summary --ref-date {REF_DATE_TEMPLATE}",
            )

    (
        tg_replay_and_extract
        >> tg_bronze_layer
        >> tg_silver_layer
        >> tg_gold_layer
        >> tg_dq_audit_summary
    )
