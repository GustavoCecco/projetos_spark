"""Centralized settings loader for local Docker and Databricks dual-mode runs.

Reads environment variables (with `.env` fallback via python-dotenv). Explicit
process environment variables (such as Docker Compose / Airflow overrides)
always take precedence over `.env`.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Literal
from urllib.parse import quote_plus

try:
    from dotenv import load_dotenv
except ImportError:  # pragma: no cover - optional inside Databricks Serverless
    load_dotenv = None

DEFAULT_PROJECT_ROOT = Path(__file__).resolve().parents[2]


def _resolve_path(raw: str, base: Path) -> Path:
    path = Path(raw)
    return path if path.is_absolute() else (base / path).resolve()


@dataclass(frozen=True)
class Settings:
    """Immutable runtime configuration for replay, ingestion, and Spark jobs."""

    project_root: Path
    execution_mode: Literal["local", "databricks"]

    # Replay bounds (from Kaggle inspection: Decision D4)
    replay_start_date: str
    replay_end_date: str

    # Local filesystem paths
    raw_kaggle_dir: Path
    wms_landing_dir: Path
    lakehouse_dir: Path

    # ERP PostgreSQL source
    erp_db_host: str
    erp_db_port: int
    erp_db_name: str
    erp_db_user: str
    erp_db_password: str
    erp_db_schema: str

    # Data quality & security
    dq_invalid_rate_threshold: float
    pii_hash_salt: str

    # Databricks (used when execution_mode == "databricks")
    databricks_host: str
    databricks_token: str
    databricks_catalog: str
    databricks_landing_schema: str
    databricks_volume: str
    databricks_job_id: str

    # ---------- Derived paths ----------
    @property
    def landing_dir(self) -> Path:
        return self.lakehouse_dir / "landing"

    @property
    def bronze_dir(self) -> Path:
        return self.lakehouse_dir / "bronze"

    @property
    def silver_dir(self) -> Path:
        return self.lakehouse_dir / "silver"

    @property
    def gold_dir(self) -> Path:
        return self.lakehouse_dir / "gold"

    @property
    def watermark_file(self) -> Path:
        return self.landing_dir / "_watermarks.json"

    # ---------- Database helpers ----------
    @property
    def erp_sqlalchemy_url(self) -> str:
        user = quote_plus(self.erp_db_user)
        password = quote_plus(self.erp_db_password)
        return (
            f"postgresql+psycopg2://{user}:{password}"
            f"@{self.erp_db_host}:{self.erp_db_port}/{self.erp_db_name}"
        )

    # ---------- Databricks helpers ----------
    @property
    def databricks_volume_root(self) -> str:
        return (
            f"/Volumes/{self.databricks_catalog}"
            f"/{self.databricks_landing_schema}/{self.databricks_volume}"
        )

    def databricks_volume_path(self, source: str, entity: str, ref_date: str) -> str:
        return f"{self.databricks_volume_root}/{source}/{entity}/ref_date={ref_date}"

    def local_landing_path(self, source: str, entity: str, ref_date: str) -> Path:
        return self.landing_dir / source / entity / f"ref_date={ref_date}"


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Load and cache runtime settings from environment + `.env`."""
    project_root = Path(os.getenv("PROJECT_ROOT", str(DEFAULT_PROJECT_ROOT))).resolve()
    if load_dotenv is not None:
        load_dotenv(project_root / ".env", override=False)

    mode = os.getenv("EXECUTION_MODE", "local").strip().lower()
    if mode not in ("local", "databricks"):
        raise ValueError(f"EXECUTION_MODE must be 'local' or 'databricks', got: {mode!r}")

    return Settings(
        project_root=project_root,
        execution_mode=mode,  # type: ignore[arg-type]
        replay_start_date=os.getenv("REPLAY_START_DATE", "2024-12-17"),
        replay_end_date=os.getenv("REPLAY_END_DATE", "2026-01-30"),
        raw_kaggle_dir=_resolve_path(os.getenv("RAW_KAGGLE_DIR", "data/raw_kaggle"), project_root),
        wms_landing_dir=_resolve_path(
            os.getenv("WMS_LANDING_DIR", "data/landing/wms"), project_root
        ),
        lakehouse_dir=_resolve_path(os.getenv("LAKEHOUSE_DIR", "data/lakehouse"), project_root),
        erp_db_host=os.getenv("ERP_DB_HOST", "localhost"),
        erp_db_port=int(os.getenv("ERP_DB_PORT", "5433")),
        erp_db_name=os.getenv("ERP_DB_NAME", "erp_db"),
        erp_db_user=os.getenv("ERP_DB_USER", "erp_user"),
        erp_db_password=os.getenv("ERP_DB_PASSWORD", "erp_password"),
        erp_db_schema=os.getenv("ERP_DB_SCHEMA", "erp"),
        dq_invalid_rate_threshold=float(os.getenv("DQ_INVALID_RATE_THRESHOLD", "0.10")),
        pii_hash_salt=os.getenv("PII_HASH_SALT", "change-me-local-salt"),
        databricks_host=os.getenv("DATABRICKS_HOST", "").rstrip("/"),
        databricks_token=os.getenv("DATABRICKS_TOKEN", ""),
        databricks_catalog=os.getenv("DATABRICKS_CATALOG", "erp_lakehouse"),
        databricks_landing_schema=os.getenv("DATABRICKS_LANDING_SCHEMA", "landing"),
        databricks_volume=os.getenv("DATABRICKS_VOLUME", "raw_files"),
        databricks_job_id=os.getenv("DATABRICKS_JOB_ID", ""),
    )
