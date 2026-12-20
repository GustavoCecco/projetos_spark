"""Shared pytest fixtures: session-scoped local PySpark + Delta Lake & temp Settings."""

from __future__ import annotations

from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from src.config.settings import Settings
from src.jobs.common.spark_session import get_spark_session


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> SparkSession:
    """Single local PySpark + Delta Lake session shared across all unit tests."""
    tmp_root = tmp_path_factory.mktemp("spark_test_root")
    test_settings = Settings(
        project_root=tmp_root,
        execution_mode="local",
        replay_start_date="2024-12-17",
        replay_end_date="2026-01-30",
        raw_kaggle_dir=tmp_root / "raw_kaggle",
        wms_landing_dir=tmp_root / "landing" / "wms",
        lakehouse_dir=tmp_root / "lakehouse",
        erp_db_host="localhost",
        erp_db_port=5433,
        erp_db_name="erp_db",
        erp_db_user="erp_user",
        erp_db_password="erp_password",
        erp_db_schema="erp",
        dq_invalid_rate_threshold=0.10,
        pii_hash_salt="test-salt",
        databricks_host="",
        databricks_token="",
        databricks_catalog="erp_lakehouse",
        databricks_landing_schema="landing",
        databricks_volume="raw_files",
        databricks_job_id="",
    )
    session = get_spark_session(
        "erp-lakehouse-pytest",
        settings=test_settings,
        shuffle_partitions=2,
    )
    yield session
    session.stop()


@pytest.fixture()
def local_settings(tmp_path: Path) -> Settings:
    """Isolated per-test `Settings` pointing to a clean temporary lakehouse directory."""
    return Settings(
        project_root=tmp_path,
        execution_mode="local",
        replay_start_date="2024-12-17",
        replay_end_date="2026-01-30",
        raw_kaggle_dir=tmp_path / "raw_kaggle",
        wms_landing_dir=tmp_path / "landing" / "wms",
        lakehouse_dir=tmp_path / "lakehouse",
        erp_db_host="localhost",
        erp_db_port=5433,
        erp_db_name="erp_db",
        erp_db_user="erp_user",
        erp_db_password="erp_password",
        erp_db_schema="erp",
        dq_invalid_rate_threshold=0.10,
        pii_hash_salt="unit-test-salt",
        databricks_host="",
        databricks_token="",
        databricks_catalog="erp_lakehouse",
        databricks_landing_schema="landing",
        databricks_volume="raw_files",
        databricks_job_id="",
    )
