"""Smoke-test the Databricks Free Edition setup before Phase 2.

Checks, in order:
  1. Authentication (DATABRICKS_HOST + DATABRICKS_TOKEN from .env)
  2. Unity Catalog objects created by setup_unity_catalog.sql (catalog, schemas, volume)
  3. Write/delete permission on the landing Volume via the Files API
  4. SQL Warehouse availability (for the dashboard in Phase 5)

Usage (repo root, venv active):
    python src/databricks/check_connection.py
"""

from __future__ import annotations

import io
import os
import sys
from datetime import UTC, datetime
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")

try:
    from databricks.sdk import WorkspaceClient
except ImportError:  # pragma: no cover
    sys.exit("databricks-sdk not installed. Run: pip install -e .[dev]")

OK, FAIL = "[ OK ]", "[FAIL]"


def main() -> int:
    host, token = os.getenv("DATABRICKS_HOST", ""), os.getenv("DATABRICKS_TOKEN", "")
    catalog = os.getenv("DATABRICKS_CATALOG", "erp_lakehouse")
    landing = os.getenv("DATABRICKS_LANDING_SCHEMA", "landing")
    volume = os.getenv("DATABRICKS_VOLUME", "raw_files")
    if not host or "<" in host or not token:
        print(f"{FAIL} DATABRICKS_HOST / DATABRICKS_TOKEN not set in .env")
        return 1

    w = WorkspaceClient(host=host, token=token)
    failures = 0

    def check(label: str, fn) -> object | None:
        nonlocal failures
        try:
            result = fn()
            print(f"{OK} {label}")
            return result
        except Exception as exc:  # noqa: BLE001 - surface any SDK error to the user
            failures += 1
            print(f"{FAIL} {label}: {exc}")
            return None

    me = check("authentication", lambda: w.current_user.me())
    if me is None:
        return 1
    print(f"       user: {me.user_name}")

    check(f"catalog {catalog}", lambda: w.catalogs.get(catalog))
    for schema in (landing, "bronze", "silver", "gold"):
        check(f"schema  {catalog}.{schema}", lambda s=schema: w.schemas.get(f"{catalog}.{s}"))
    check(
        f"volume  {catalog}.{landing}.{volume}",
        lambda: w.volumes.read(f"{catalog}.{landing}.{volume}"),
    )

    probe = f"/Volumes/{catalog}/{landing}/{volume}/_healthcheck/probe.txt"
    payload = f"healthcheck {datetime.now(UTC).isoformat()}".encode()
    before = failures
    check(f"upload  {probe}", lambda: w.files.upload(probe, io.BytesIO(payload), overwrite=True))
    if failures == before:  # only clean up if the upload succeeded
        check(f"delete  {probe}", lambda: w.files.delete(probe))

    warehouses = check("list SQL warehouses", lambda: list(w.warehouses.list())) or []
    for wh in warehouses:
        print(f"       warehouse: {wh.name} (id={wh.id}, size={wh.cluster_size}, state={wh.state})")

    print("\nAll checks passed." if failures == 0 else f"\n{failures} check(s) failed.")
    return 0 if failures == 0 else 2


if __name__ == "__main__":
    raise SystemExit(main())
