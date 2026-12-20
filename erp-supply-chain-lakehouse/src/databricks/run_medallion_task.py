"""Databricks Serverless entrypoint for Medallion tasks (Bronze, Silver, Gold, DQ Audit).

Invoked directly by `spark_python_task` from a Git source in Databricks Jobs.
Adds the project folder (`erp-supply-chain-lakehouse/`) to `sys.path`, sets
`EXECUTION_MODE=databricks` and Unity Catalog coordinates via environment
variables, and delegates to the exact same PySpark job modules used locally.

Note: Databricks Serverless executes `spark_python_task` inside an IPython kernel
via `exec(compile(code, filename, "exec"))`, where `__file__` is NOT defined in
globals. `_detect_project_root()` resolves the repo path from the compiled code
object (`co_filename`), `sys.argv[0]`, or `cwd`.

Zero third-party dependencies beyond Python stdlib and native Databricks PySpark.

Usage (inside Databricks Serverless Job):
    run_medallion_task.py --layer bronze --ref-date 2025-01-03 --catalog erp_lakehouse
"""

from __future__ import annotations

import argparse
import os
import sys
from datetime import date
from pathlib import Path


def _detect_project_root() -> Path:
    """Resolve `erp-supply-chain-lakehouse/` safely even when `__file__` is absent."""
    candidates: list[Path] = []
    if "__file__" in globals():
        candidates.append(Path(globals()["__file__"]).resolve())
    code_file = sys._getframe().f_code.co_filename
    if code_file and not code_file.startswith("<"):
        candidates.append(Path(code_file).resolve())
    if sys.argv and sys.argv[0]:
        candidates.append(Path(sys.argv[0]).resolve())
    candidates.append(Path.cwd().resolve())

    for cand in candidates:
        for parent in (cand, *cand.parents):
            if (parent / "src" / "config" / "settings.py").is_file():
                return parent
            sub = parent / "erp-supply-chain-lakehouse"
            if (sub / "src" / "config" / "settings.py").is_file():
                return sub

    return Path.cwd().resolve()


PROJECT_ROOT = _detect_project_root()
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run a Medallion layer on Databricks Serverless.")
    parser.add_argument(
        "--layer",
        required=True,
        choices=["bronze", "silver", "gold", "dq_audit"],
        help="Medallion layer to execute",
    )
    parser.add_argument(
        "--ref-date",
        required=True,
        type=date.fromisoformat,
        help="Operational date to process (YYYY-MM-DD)",
    )
    parser.add_argument("--catalog", default="erp_lakehouse", help="Unity Catalog name")
    parser.add_argument("--landing-schema", default="landing", help="Landing schema name")
    parser.add_argument("--volume", default="raw_files", help="Landing volume name")
    parser.add_argument("--dq-threshold", default="0.10", help="Max invalid rate before hard fail")
    parser.add_argument("--pii-salt", default="databricks-uc-salt", help="Salt for SHA-256 PII")
    args = parser.parse_args(argv)

    os.environ["PROJECT_ROOT"] = str(PROJECT_ROOT)
    os.environ["EXECUTION_MODE"] = "databricks"
    os.environ["DATABRICKS_CATALOG"] = args.catalog
    os.environ["DATABRICKS_LANDING_SCHEMA"] = args.landing_schema
    os.environ["DATABRICKS_VOLUME"] = args.volume
    os.environ["DQ_INVALID_RATE_THRESHOLD"] = args.dq_threshold
    os.environ["PII_HASH_SALT"] = args.pii_salt

    from src.config.settings import get_settings
    from src.jobs.bronze_ingestion import ingest_bronze_batch
    from src.jobs.common.spark_session import get_spark_session
    from src.jobs.dq_audit_summary import run_dq_audit
    from src.jobs.gold_modeling import build_gold_layer
    from src.jobs.silver_transform import transform_silver_batch

    get_settings.cache_clear()
    settings = get_settings()
    ref_iso = args.ref_date.isoformat()
    spark = get_spark_session(f"erp-lakehouse-{args.layer}", settings=settings)

    if args.layer == "bronze":
        ingest_bronze_batch(spark, ref_iso, settings=settings)
    elif args.layer == "silver":
        transform_silver_batch(spark, ref_iso, settings=settings)
    elif args.layer == "gold":
        build_gold_layer(spark, ref_date=ref_iso, settings=settings)
    elif args.layer == "dq_audit":
        run_dq_audit(spark, ref_iso, settings=settings)

    return 0


if __name__ == "__main__":
    exit_code = main()
    if exit_code != 0:
        raise SystemExit(exit_code)
