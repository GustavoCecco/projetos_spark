"""DAG Airflow (TaskFlow API) para o Lakehouse de Indicadores Economicos e Cambio."""

from __future__ import annotations

import logging
import os
from datetime import UTC, date, datetime, timedelta
from typing import Any

from airflow.decorators import dag, task
from airflow.models.param import Param
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import RunResultState
from databricks.sdk.service.sql import StatementState

from src.ingestion.uploader import LandingUploader, ingest_awesomeapi, ingest_bcb

logger = logging.getLogger(__name__)


def _on_task_failure(context: dict[str, Any]) -> None:
    """Callback estruturado acionado em caso de falha em qualquer task da DAG."""
    task_instance = context.get("task_instance")
    dag_run = context.get("dag_run")
    exception = context.get("exception")
    logger.error(
        "Falha na execucao da DAG | dag_id=%s | task_id=%s | run_id=%s | logical_date=%s | erro=%s",
        getattr(task_instance, "dag_id", "desconhecido"),
        getattr(task_instance, "task_id", "desconhecido"),
        getattr(dag_run, "run_id", "desconhecido"),
        context.get("ds"),
        repr(exception),
    )


def _resolve_catalog(params: dict[str, Any]) -> str:
    """Resolve o catalogo Unity Catalog a partir de params ou variavel de ambiente."""
    override = str(params.get("catalog", "") or "").strip()
    return override or os.getenv("DATABRICKS_CATALOG", "workspace").strip()


def _resolve_window(ds: str, params: dict[str, Any]) -> tuple[date, date, date, int]:
    """Calcula execution_date, start_date, end_date e quantidade de dias da janela."""
    execution_date = date.fromisoformat(ds)
    raw_start = str(params.get("start_date", "") or "").strip()
    raw_end = str(params.get("end_date", "") or "").strip()
    days = int(params.get("days", 30))

    end_date = date.fromisoformat(raw_end) if raw_end else execution_date
    start_date = (
        date.fromisoformat(raw_start) if raw_start else end_date - timedelta(days=max(days - 1, 0))
    )
    if start_date > end_date:
        raise ValueError(
            f"start_date ({start_date.isoformat()}) nao pode ser maior que "
            f"end_date ({end_date.isoformat()})."
        )
    effective_days = min(max((end_date - start_date).days + 1, 1), 360)
    return execution_date, start_date, end_date, effective_days


def _resolve_databricks_job_id(client: WorkspaceClient) -> int:
    """Obtem o ID do Job Serverless via DATABRICKS_JOB_ID ou busca pelo nome configurado."""
    raw_job_id = os.getenv("DATABRICKS_JOB_ID", "").strip()
    if raw_job_id:
        return int(raw_job_id)

    job_name = os.getenv("DATABRICKS_JOB_NAME", "indicadores_economicos_medallion_dev").strip()
    matches = list(client.jobs.list(name=job_name))
    if not matches or matches[0].job_id is None:
        raise ValueError(
            f"DATABRICKS_JOB_ID nao definido e nenhum job encontrado com nome {job_name!r}."
        )
    resolved_id = int(matches[0].job_id)
    logger.info(
        "Job ID resolvido automaticamente pelo nome | job_name=%s | job_id=%s",
        job_name,
        resolved_id,
    )
    return resolved_id


def _query_table_metrics(
    client: WorkspaceClient,
    warehouse_id: str,
    catalog: str,
) -> dict[str, dict[str, Any]]:
    """Consulta contagem de linhas e data maxima nas camadas Silver e Gold via SQL Warehouse."""
    query = f"""
        SELECT 'silver.indicadores_bcb' AS tabela, COUNT(*) AS linhas,
               CAST(MAX(data_referencia) AS STRING) AS max_data
        FROM {catalog}.silver.indicadores_bcb
        UNION ALL
        SELECT 'silver.cotacoes_mercado' AS tabela, COUNT(*) AS linhas,
               CAST(MAX(data_referencia) AS STRING) AS max_data
        FROM {catalog}.silver.cotacoes_mercado
        UNION ALL
        SELECT 'silver.quarantine_registros' AS tabela, COUNT(*) AS linhas,
               CAST(MAX(_execution_date) AS STRING) AS max_data
        FROM {catalog}.silver.quarantine_registros
        UNION ALL
        SELECT 'gold.dim_calendario' AS tabela, COUNT(*) AS linhas,
               CAST(MAX(data_referencia) AS STRING) AS max_data
        FROM {catalog}.gold.dim_calendario
        UNION ALL
        SELECT 'gold.fato_indicadores_diarios' AS tabela, COUNT(*) AS linhas,
               CAST(MAX(data_referencia) AS STRING) AS max_data
        FROM {catalog}.gold.fato_indicadores_diarios
        UNION ALL
        SELECT 'gold.fato_spread_dolar_diario' AS tabela, COUNT(*) AS linhas,
               CAST(MAX(data_referencia) AS STRING) AS max_data
        FROM {catalog}.gold.fato_spread_dolar_diario
    """
    response = client.statement_execution.execute_statement(
        warehouse_id=warehouse_id,
        statement=query,
        wait_timeout="50s",
    )
    if response.status is None or response.status.state != StatementState.SUCCEEDED:
        error_msg = getattr(getattr(response.status, "error", None), "message", "erro desconhecido")
        raise RuntimeError(f"Falha ao validar frescor da camada Gold via SQL: {error_msg}")

    rows = (response.result.data_array if response.result else None) or []
    metrics: dict[str, dict[str, Any]] = {}
    for row in rows:
        table_label = str(row[0])
        metrics[table_label] = {
            "linhas": int(row[1]) if row[1] is not None else 0,
            "max_data": str(row[2]) if row[2] is not None else None,
        }
    return metrics


@dag(
    dag_id="dag_indicadores_economicos",
    description=(
        "Orquestra extracao BCB/AwesomeAPI para Landing Volume e dispara "
        "o pipeline Medalhao Serverless no Databricks."
    ),
    schedule="0 9 * * *",
    start_date=datetime(2025, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-engineering",
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
        "on_failure_callback": _on_task_failure,
    },
    params={
        "days": Param(
            default=30,
            type="integer",
            minimum=1,
            maximum=360,
            description="Janela retroativa em dias quando start_date nao for informado.",
        ),
        "start_date": Param(
            default="",
            type="string",
            description="Data inicial explicita (YYYY-MM-DD) para backfill historico.",
        ),
        "end_date": Param(
            default="",
            type="string",
            description="Data final explicita (YYYY-MM-DD); vazio usa a data logica {{ ds }}.",
        ),
        "catalog": Param(
            default="",
            type="string",
            description="Catalogo Unity Catalog opcional (sobrescreve DATABRICKS_CATALOG).",
        ),
    },
    tags=["lakehouse", "databricks", "medallion", "indicadores-economicos"],
)
def dag_indicadores_economicos() -> None:
    """Definicao TaskFlow da DAG de Indicadores Economicos e Cambio."""

    @task(task_id="extract_and_upload_bcb")
    def extract_and_upload_bcb(
        ds: str | None = None,
        params: dict[str, Any] | None = None,
    ) -> dict[str, str]:
        if not ds:
            raise ValueError("Contexto 'ds' ausente na execucao da task.")
        resolved_params = params or {}
        catalog = _resolve_catalog(resolved_params)
        execution_date, start_date, end_date, _ = _resolve_window(ds, resolved_params)

        logger.info(
            "Iniciando extracao BCB SGS | catalog=%s | ds=%s | janela=%s..%s",
            catalog,
            execution_date.isoformat(),
            start_date.isoformat(),
            end_date.isoformat(),
        )
        uploader = LandingUploader(catalog=catalog)
        uploaded = ingest_bcb(
            uploader=uploader,
            execution_date=execution_date,
            start_date=start_date,
            end_date=end_date,
        )
        logger.info("Upload BCB concluido | arquivos=%s", uploaded)
        return uploaded

    @task(task_id="extract_and_upload_awesomeapi")
    def extract_and_upload_awesomeapi(
        ds: str | None = None,
        params: dict[str, Any] | None = None,
    ) -> dict[str, str]:
        if not ds:
            raise ValueError("Contexto 'ds' ausente na execucao da task.")
        resolved_params = params or {}
        catalog = _resolve_catalog(resolved_params)
        execution_date, start_date, end_date, effective_days = _resolve_window(ds, resolved_params)
        has_explicit_start = bool(str(resolved_params.get("start_date", "") or "").strip())
        has_explicit_end = bool(str(resolved_params.get("end_date", "") or "").strip())

        logger.info(
            "Iniciando extracao AwesomeAPI | catalog=%s | ds=%s | dias=%s",
            catalog,
            execution_date.isoformat(),
            effective_days,
        )
        uploader = LandingUploader(catalog=catalog)
        uploaded = ingest_awesomeapi(
            uploader=uploader,
            execution_date=execution_date,
            days=effective_days,
            start_date=start_date if has_explicit_start else None,
            end_date=end_date if has_explicit_end else None,
        )
        logger.info("Upload AwesomeAPI concluido | arquivos=%s", uploaded)
        return uploaded

    @task(task_id="trigger_databricks_medallion_job")
    def trigger_databricks_medallion_job(
        bcb_files: dict[str, str],
        awesomeapi_files: dict[str, str],
        ds: str | None = None,
        params: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if not ds:
            raise ValueError("Contexto 'ds' ausente na execucao da task.")
        resolved_params = params or {}
        catalog = _resolve_catalog(resolved_params)
        execution_date = date.fromisoformat(ds).isoformat()

        client = WorkspaceClient()
        job_id = _resolve_databricks_job_id(client)

        logger.info(
            "Disparando Databricks Job Serverless | job_id=%s | catalog=%s | execution_date=%s "
            "| arquivos_landing=%s",
            job_id,
            catalog,
            execution_date,
            len(bcb_files) + len(awesomeapi_files),
        )

        waiter = client.jobs.run_now(
            job_id=job_id,
            job_parameters={
                "catalog": catalog,
                "execution_date": execution_date,
            },
        )
        logger.info("Run submetida no Databricks | run_id=%s", waiter.run_id)
        run = waiter.result(timeout=timedelta(minutes=20))

        result_state = run.state.result_state if run.state else None
        if result_state != RunResultState.SUCCESS:
            raise RuntimeError(
                f"Databricks Job {job_id} (run_id={waiter.run_id}) finalizou com estado "
                f"{result_state}: {getattr(run.state, 'state_message', '')}"
            )

        task_states = {
            t.task_key: str(t.state.result_state.value)
            for t in (run.tasks or [])
            if t.task_key and t.state and t.state.result_state
        }
        summary = {
            "job_id": job_id,
            "run_id": waiter.run_id,
            "catalog": catalog,
            "execution_date": execution_date,
            "result_state": result_state.value,
            "tasks": task_states,
        }
        logger.info("Databricks Job concluido com sucesso | resumo=%s", summary)
        return summary

    @task(task_id="validate_gold_freshness")
    def validate_gold_freshness(job_result: dict[str, Any]) -> dict[str, Any]:
        catalog = str(job_result["catalog"])
        execution_date = str(job_result["execution_date"])
        client = WorkspaceClient()

        warehouses = list(client.warehouses.list())
        if not warehouses or not warehouses[0].id:
            logger.warning(
                "Nenhum SQL Warehouse disponivel; validacao concluida via status do Job | %s",
                job_result,
            )
            return {"status": "validated_via_job_state", "job_result": job_result}

        warehouse_id = warehouses[0].id
        metrics = _query_table_metrics(client=client, warehouse_id=warehouse_id, catalog=catalog)

        required_non_empty = (
            "silver.indicadores_bcb",
            "silver.cotacoes_mercado",
            "gold.dim_calendario",
            "gold.fato_indicadores_diarios",
            "gold.fato_spread_dolar_diario",
        )
        empty_tables = [t for t in required_non_empty if metrics.get(t, {}).get("linhas", 0) <= 0]
        if empty_tables:
            raise ValueError(
                f"Validacao de frescor falhou: tabelas vazias apos execucao {execution_date}: "
                f"{empty_tables}"
            )

        validation_report = {
            "status": "ok",
            "catalog": catalog,
            "execution_date": execution_date,
            "databricks_run_id": job_result["run_id"],
            "tables": metrics,
        }
        logger.info(
            "Validacao de frescor e volumetria Gold/Silver aprovada | %s",
            validation_report,
        )
        return validation_report

    bcb_uploaded = extract_and_upload_bcb()
    awesome_uploaded = extract_and_upload_awesomeapi()
    databricks_run = trigger_databricks_medallion_job(bcb_uploaded, awesome_uploaded)
    validate_gold_freshness(databricks_run)


dag_indicadores_economicos()
