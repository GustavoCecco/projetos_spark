"""Upload daily Landing Parquet files to a Databricks Unity Catalog Volume.

Scans local Landing partitions for `--ref-date YYYY-MM-DD`:
    data/lakehouse/landing/<source>/<entity>/ref_date=YYYY-MM-DD/*.parquet

and uploads them (idempotently, with `overwrite=True`) to:
    /Volumes/<catalog>/<landing_schema>/<volume>/<source>/<entity>/ref_date=YYYY-MM-DD/

Usage:
    python -m src.ingestion.upload_to_databricks --ref-date 2025-01-03 --dry-run
    python -m src.ingestion.upload_to_databricks --ref-date 2025-01-03
"""

from __future__ import annotations

import argparse
import logging
from datetime import date
from pathlib import Path

from databricks.sdk import WorkspaceClient

from src.config.settings import Settings, get_settings

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
)
logger = logging.getLogger("ingestion.upload_to_databricks")


def discover_landing_parquets(landing_dir: Path, ref_date: str) -> list[tuple[str, str, Path]]:
    """Return `(source, entity, local_file)` triples for a given `ref_date`."""
    results: list[tuple[str, str, Path]] = []
    if not landing_dir.exists():
        return results

    partition_name = f"ref_date={ref_date}"
    for source_dir in sorted(p for p in landing_dir.iterdir() if p.is_dir()):
        for entity_dir in sorted(p for p in source_dir.iterdir() if p.is_dir()):
            part_dir = entity_dir / partition_name
            if not part_dir.is_dir():
                continue
            for parquet_file in sorted(part_dir.glob("*.parquet")):
                results.append((source_dir.name, entity_dir.name, parquet_file))

    return results


def upload_landing_batch(
    ref_date: date,
    *,
    dry_run: bool = False,
    settings: Settings | None = None,
) -> list[str]:
    """Upload all local Landing Parquet files for `ref_date` to the UC Volume."""
    cfg = settings or get_settings()
    ref_iso = ref_date.isoformat()
    files = discover_landing_parquets(cfg.landing_dir, ref_iso)

    if not files:
        raise FileNotFoundError(
            f"No Parquet files found under {cfg.landing_dir} for ref_date={ref_iso}. "
            f"Run `python -m src.ingestion.extract_to_landing --ref-date {ref_iso}` first."
        )

    if not dry_run and (
        not cfg.databricks_host or "<" in cfg.databricks_host or not cfg.databricks_token
    ):
        raise ValueError(
            "DATABRICKS_HOST and DATABRICKS_TOKEN must be configured in .env before uploading."
        )

    client = (
        None if dry_run else WorkspaceClient(host=cfg.databricks_host, token=cfg.databricks_token)
    )
    uploaded: list[str] = []

    for source, entity, local_path in files:
        remote_dir = cfg.databricks_volume_path(source, entity, ref_iso)
        remote_path = f"{remote_dir}/{local_path.name}"
        size_bytes = local_path.stat().st_size

        if dry_run:
            logger.info("[DRY-RUN] %s (%d bytes) -> %s", local_path, size_bytes, remote_path)
        else:
            assert client is not None
            with local_path.open("rb") as fh:
                client.files.upload(remote_path, fh, overwrite=True)
            logger.info("Uploaded %s (%d bytes) -> %s", local_path.name, size_bytes, remote_path)

        uploaded.append(remote_path)

    logger.info(
        "%s %d Parquet file(s) for ref_date=%s (root: %s)",
        "Dry-run listed" if dry_run else "Uploaded",
        len(uploaded),
        ref_iso,
        cfg.databricks_volume_root,
    )
    return uploaded


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Upload daily Landing Parquet files to Databricks Unity Catalog Volume."
    )
    parser.add_argument(
        "--ref-date",
        required=True,
        type=date.fromisoformat,
        help="Operational date to upload (YYYY-MM-DD, e.g. 2025-01-03)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="List target UC Volume paths without uploading",
    )
    args = parser.parse_args(argv)
    upload_landing_batch(args.ref_date, dry_run=args.dry_run)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
