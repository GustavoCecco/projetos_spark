"""Idempotently deploy (create or update) the Serverless Job in Databricks.

Reads `src/databricks/job_definition.json`, injects default Unity Catalog
coordinates from `.env`, and creates or resets the job via the Databricks
Jobs API 2.2. Optionally triggers a run for `--run-ref-date YYYY-MM-DD`.

Usage:
    python -m src.databricks.deploy_job
    python -m src.databricks.deploy_job --run-ref-date 2025-01-03
"""

from __future__ import annotations

import argparse
import json
import logging
from datetime import date
from pathlib import Path
from typing import Any

from databricks.sdk import WorkspaceClient

from src.config.settings import Settings, get_settings

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
)
logger = logging.getLogger("databricks.deploy_job")

JOB_SPEC_PATH = Path(__file__).resolve().parent / "job_definition.json"


def load_job_spec(settings: Settings, git_branch: str | None = None) -> dict[str, Any]:
    """Load `job_definition.json` and patch defaults with active `.env` settings."""
    spec: dict[str, Any] = json.loads(JOB_SPEC_PATH.read_text(encoding="utf-8"))
    if git_branch:
        spec["git_source"]["git_branch"] = git_branch

    param_overrides = {
        "catalog": settings.databricks_catalog,
        "landing_schema": settings.databricks_landing_schema,
        "volume": settings.databricks_volume,
    }
    for param in spec.get("parameters", []):
        if param["name"] in param_overrides:
            param["default"] = param_overrides[param["name"]]

    return spec


def deploy_serverless_job(
    *,
    settings: Settings | None = None,
    git_branch: str | None = None,
    run_ref_date: str | None = None,
) -> int:
    """Create or update the Databricks Serverless Job and return its `job_id`."""
    cfg = settings or get_settings()
    if not cfg.databricks_host or "<" in cfg.databricks_host or not cfg.databricks_token:
        raise ValueError("DATABRICKS_HOST and DATABRICKS_TOKEN must be set in .env.")

    spec = load_job_spec(cfg, git_branch=git_branch)
    job_name = spec["name"]
    client = WorkspaceClient(host=cfg.databricks_host, token=cfg.databricks_token)

    existing = [
        j for j in client.jobs.list(name=job_name) if j.settings and j.settings.name == job_name
    ]
    if existing:
        job_id = int(existing[0].job_id)  # type: ignore[arg-type]
        client.api_client.do(
            "POST",
            "/api/2.2/jobs/reset",
            body={"job_id": job_id, "new_settings": spec},
        )
        logger.info(
            "Updated existing Databricks Serverless Job '%s' (job_id=%d).", job_name, job_id
        )
    else:
        resp = client.api_client.do("POST", "/api/2.2/jobs/create", body=spec)
        job_id = int(resp["job_id"])
        logger.info("Created Databricks Serverless Job '%s' (job_id=%d).", job_name, job_id)

    print(f"\nDATABRICKS_JOB_ID={job_id}")
    print(f"Job URL: {cfg.databricks_host}/jobs/{job_id}")

    if run_ref_date:
        logger.info("Triggering Serverless Job %d for ref_date=%s ...", job_id, run_ref_date)
        run = client.jobs.run_now(
            job_id=job_id,
            job_parameters={"ref_date": run_ref_date, "catalog": cfg.databricks_catalog},
        )
        logger.info("Waiting for run_id=%s to complete...", run.run_id)
        try:
            final_run = run.result()
        except Exception:
            failed = client.jobs.get_run(run.run_id)
            for task in failed.tasks or []:
                if task.state and str(task.state.result_state).endswith("FAILED") and task.run_id:
                    out = client.jobs.get_run_output(task.run_id)
                    logger.error(
                        "Failed task '%s' (run_id=%s): %s\n%s",
                        task.task_key,
                        task.run_id,
                        out.error,
                        out.error_trace or out.logs or "",
                    )
            raise
        logger.info(
            "Run %s finished with state: %s",
            final_run.run_id,
            final_run.state.result_state if final_run.state else "UNKNOWN",
        )

    return job_id


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Deploy or update the Databricks Serverless Job.")
    parser.add_argument(
        "--branch",
        default=None,
        help="Optional Git branch override (defaults to branch in job_definition.json)",
    )
    parser.add_argument(
        "--run-ref-date",
        default=None,
        type=date.fromisoformat,
        help="Optionally trigger the job immediately for this YYYY-MM-DD and wait for completion",
    )
    args = parser.parse_args(argv)
    deploy_serverless_job(
        git_branch=args.branch,
        run_ref_date=args.run_ref_date.isoformat() if args.run_ref_date else None,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
