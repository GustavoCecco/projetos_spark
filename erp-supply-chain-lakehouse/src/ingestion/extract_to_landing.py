"""Extract incremental ERP slices (PostgreSQL) + WMS/reference file drops to Landing Parquet.

Writes explicitly typed PyArrow Parquet files (Spark-compatible `timestamp[us]`,
`date32`, `decimal128`) into:
    data/lakehouse/landing/<source>/<entity>/ref_date=YYYY-MM-DD/data.parquet

Watermark strategy:
  * Watermarks per ERP table are persisted in `data/lakehouse/landing/_watermarks.json`.
  * First run (no watermark): extracts all rows with `updated_at < ref_date + 1d`.
  * Normal forward run (`ref_date > last_ref_date`): extracts incrementally
    `updated_at > last_watermark AND updated_at < ref_date + 1d`.
  * Idempotent re-run or backfill (`ref_date <= last_ref_date`): extracts the
    day slice `[ref_date, ref_date + 1d)` without regressing the stored watermark.
  * `--full-refresh`: extracts all rows with `updated_at < ref_date + 1d`.

Usage:
    python -m src.ingestion.extract_to_landing --ref-date 2025-01-03
    python -m src.ingestion.extract_to_landing --ref-date 2025-01-03 --full-refresh
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import psycopg2
import pyarrow as pa
import pyarrow.parquet as pq

from src.config.settings import Settings, get_settings

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
)
logger = logging.getLogger("ingestion.extract_to_landing")

TS_UTC = pa.timestamp("us", tz="UTC")

# Explicit PyArrow schemas (100% Spark 3.5 / Databricks Serverless compatible)
ERP_SCHEMAS: dict[str, pa.Schema] = {
    "products": pa.schema(
        [
            ("product_id", pa.int32()),
            ("product_code", pa.string()),
            ("product_name", pa.string()),
            ("category", pa.string()),
            ("uom", pa.string()),
            ("is_active", pa.bool_()),
            ("pro_currency", pa.string()),
            ("base_price", pa.decimal128(18, 2)),
            ("base_cost", pa.decimal128(18, 2)),
            ("holding_cost_rate", pa.decimal128(6, 4)),
            ("created_at", TS_UTC),
            ("updated_at", TS_UTC),
        ]
    ),
    "suppliers": pa.schema(
        [
            ("supplier_id", pa.int32()),
            ("supplier_name", pa.string()),
            ("supplier_city", pa.string()),
            ("supplier_country", pa.string()),
            ("is_active", pa.bool_()),
            ("created_at", TS_UTC),
            ("updated_at", TS_UTC),
        ]
    ),
    "product_suppliers": pa.schema(
        [
            ("product_supplier_id", pa.int32()),
            ("product_id", pa.int32()),
            ("supplier_id", pa.int32()),
            ("is_primary", pa.bool_()),
            ("min_order_qty", pa.int32()),
            ("created_at", TS_UTC),
            ("updated_at", TS_UTC),
        ]
    ),
    "supply_routes": pa.schema(
        [
            ("route_id", pa.int32()),
            ("supplier_id", pa.int32()),
            ("origin_city", pa.string()),
            ("destination_city", pa.string()),
            ("transport_mode", pa.string()),
            ("lead_time_mean_days", pa.int32()),
            ("lead_time_std_days", pa.int32()),
            ("shipment_cost", pa.decimal128(18, 2)),
            ("created_at", TS_UTC),
            ("updated_at", TS_UTC),
        ]
    ),
    "customers": pa.schema(
        [
            ("customer_id", pa.int32()),
            ("customer_name", pa.string()),
            ("customer_city", pa.string()),
            ("customer_segment", pa.string()),
            ("created_at", TS_UTC),
            ("updated_at", TS_UTC),
        ]
    ),
    "sales_channels": pa.schema(
        [
            ("channel_id", pa.int32()),
            ("channel_name", pa.string()),
            ("fulfillment_type", pa.string()),
            ("ship_mode", pa.string()),
            ("sla_days", pa.int32()),
            ("created_at", TS_UTC),
            ("updated_at", TS_UTC),
        ]
    ),
    "purchasing": pa.schema(
        [
            ("erp_row_id", pa.int64()),
            ("po_line_id", pa.int32()),
            ("product_id", pa.int32()),
            ("supplier_id", pa.int32()),
            ("route_id", pa.int32()),
            ("order_date", pa.date32()),
            ("receipt_date", pa.date32()),
            ("qty_ordered", pa.int32()),
            ("qty_received", pa.int32()),
            ("unit_cost", pa.decimal128(18, 2)),
            ("purch_currency", pa.string()),
            ("created_at", TS_UTC),
            ("updated_at", TS_UTC),
        ]
    ),
    "sales": pa.schema(
        [
            ("sales_id", pa.int32()),
            ("product_id", pa.int32()),
            ("customer_id", pa.int32()),
            ("channel_id", pa.int32()),
            ("order_date", pa.date32()),
            ("qty", pa.int32()),
            ("unit_price", pa.decimal128(18, 2)),
            ("discount_rate", pa.decimal128(12, 10)),
            ("sale_currency", pa.string()),
            ("created_at", TS_UTC),
            ("updated_at", TS_UTC),
        ]
    ),
}

# Mapping: csv_filename -> (landing_source, entity_name, arrow_schema)
FILE_DROP_SPECS: list[tuple[str, str, str, pa.Schema]] = [
    (
        "daily_stock.csv",
        "wms",
        "daily_stock",
        pa.schema(
            [
                ("product_id", pa.int32()),
                ("date", pa.date32()),
                ("on_hand_qty", pa.int32()),
                ("in_transit_qty", pa.int32()),
                ("reserved_qty", pa.int32()),
            ]
        ),
    ),
    (
        "weather_clean.csv",
        "wms",
        "weather_clean",
        pa.schema(
            [
                ("date", pa.date32()),
                ("city", pa.string()),
                ("temp_c", pa.decimal128(8, 2)),
                ("precip_mm", pa.decimal128(8, 2)),
                ("is_extreme", pa.bool_()),
            ]
        ),
    ),
    (
        "special_events.csv",
        "wms",
        "special_events",
        pa.schema(
            [
                ("event_id", pa.int32()),
                ("date", pa.date32()),
                ("event_name", pa.string()),
                ("event_type", pa.string()),
                ("city", pa.string()),
                ("impact_level", pa.decimal128(6, 4)),
            ]
        ),
    ),
    (
        "calendar.csv",
        "reference",
        "calendar",
        pa.schema(
            [
                ("date", pa.date32()),
                ("dow", pa.int32()),
                ("week_of_year", pa.int32()),
                ("month", pa.int32()),
                ("is_weekend", pa.bool_()),
            ]
        ),
    ),
    (
        "abc_segment.csv",
        "reference",
        "abc_segment",
        pa.schema(
            [
                ("abc_id", pa.int32()),
                ("product_id", pa.int32()),
                ("period_start", pa.date32()),
                ("period_end", pa.date32()),
                ("abc_class", pa.string()),
            ]
        ),
    ),
]


# =============================================================================
# Watermark state helpers
# =============================================================================
def _load_watermarks(path: Path) -> dict[str, dict[str, str]]:
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def _save_watermarks(path: Path, state: dict[str, dict[str, str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(state, indent=2, sort_keys=True), encoding="utf-8")


# =============================================================================
# Conversion & Parquet writer
# =============================================================================
def _coerce_value(raw: Any, arrow_type: pa.DataType) -> Any:
    if raw is None:
        return None
    if isinstance(raw, str):
        raw = raw.strip()
        if raw == "":
            return None

    if pa.types.is_integer(arrow_type):
        return int(raw)
    if pa.types.is_boolean(arrow_type):
        if isinstance(raw, bool):
            return raw
        return str(raw).strip().lower() in {"true", "t", "1", "yes"}
    if pa.types.is_decimal(arrow_type):
        return raw if isinstance(raw, Decimal) else Decimal(str(raw))
    if pa.types.is_date(arrow_type):
        return (
            raw
            if isinstance(raw, date) and not isinstance(raw, datetime)
            else date.fromisoformat(str(raw))
        )
    if pa.types.is_timestamp(arrow_type):
        if isinstance(raw, datetime):
            return raw if raw.tzinfo is not None else raw.replace(tzinfo=UTC)
        dt = datetime.fromisoformat(str(raw))
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=UTC)
    return str(raw)


def _write_parquet(rows: list[tuple[Any, ...]], schema: pa.Schema, target_dir: Path) -> int:
    target_dir.mkdir(parents=True, exist_ok=True)
    columns: dict[str, list[Any]] = {field.name: [] for field in schema}
    for row in rows:
        for field, value in zip(schema, row, strict=True):
            columns[field.name].append(_coerce_value(value, field.type))

    table = pa.Table.from_pydict(columns, schema=schema)
    out_file = target_dir / "data.parquet"
    pq.write_table(table, out_file, compression="snappy")
    return table.num_rows


# =============================================================================
# Extractors
# =============================================================================
def extract_erp_tables(
    settings: Settings, ref_date: date, *, full_refresh: bool = False
) -> dict[str, int]:
    """Extract all 8 ERP tables from PostgreSQL using `updated_at` watermarks."""
    ref_iso = ref_date.isoformat()
    day_start = datetime(ref_date.year, ref_date.month, ref_date.day, tzinfo=UTC)
    day_end = day_start + timedelta(days=1)

    watermarks = _load_watermarks(settings.watermark_file)
    counts: dict[str, int] = {}

    conn = psycopg2.connect(
        host=settings.erp_db_host,
        port=settings.erp_db_port,
        dbname=settings.erp_db_name,
        user=settings.erp_db_user,
        password=settings.erp_db_password,
        connect_timeout=10,
    )
    try:
        with conn, conn.cursor() as cur:
            for table_name, schema in ERP_SCHEMAS.items():
                col_list = ", ".join(schema.names)
                prev = watermarks.get(table_name)

                if full_refresh or prev is None or ref_iso == prev.get("initial_ref_date"):
                    query = (
                        f"SELECT {col_list} FROM {settings.erp_db_schema}.{table_name} "
                        "WHERE updated_at < %s ORDER BY updated_at ASC"
                    )
                    cur.execute(query, (day_end,))
                    if full_refresh:
                        mode_used = "full"
                    elif prev is None:
                        mode_used = "initial"
                    else:
                        mode_used = "initial_rerun"
                elif ref_iso > prev["last_ref_date"]:
                    last_wm = datetime.fromisoformat(prev["last_watermark"])
                    query = (
                        f"SELECT {col_list} FROM {settings.erp_db_schema}.{table_name} "
                        "WHERE updated_at > %s AND updated_at < %s ORDER BY updated_at ASC"
                    )
                    cur.execute(query, (last_wm, day_end))
                    mode_used = f"incremental(>{prev['last_watermark']})"
                else:
                    # Re-run / historical backfill for an already-processed date
                    query = (
                        f"SELECT {col_list} FROM {settings.erp_db_schema}.{table_name} "
                        "WHERE updated_at >= %s AND updated_at < %s ORDER BY updated_at ASC"
                    )
                    cur.execute(query, (day_start, day_end))
                    mode_used = "backfill_window"

                rows = cur.fetchall()
                target_dir = settings.local_landing_path("erp", table_name, ref_iso)
                row_count = _write_parquet(rows, schema, target_dir)
                counts[f"erp/{table_name}"] = row_count

                # Advance watermark only on forward runs (or initial/full)
                if prev is None or full_refresh or ref_iso >= prev["last_ref_date"]:
                    if rows:
                        max_updated: datetime = max(r[-1] for r in rows)
                        new_wm = max_updated.astimezone(UTC).isoformat()
                    elif prev is not None:
                        new_wm = prev["last_watermark"]
                    else:
                        new_wm = day_start.isoformat()

                    watermarks[table_name] = {
                        "initial_ref_date": prev["initial_ref_date"] if prev else ref_iso,
                        "last_watermark": new_wm,
                        "last_ref_date": max(ref_iso, prev["last_ref_date"]) if prev else ref_iso,
                    }

                logger.info(
                    "Extracted erp.%-18s | mode=%-34s | rows=%5d -> %s",
                    table_name,
                    mode_used,
                    row_count,
                    target_dir,
                )
    finally:
        conn.close()

    _save_watermarks(settings.watermark_file, watermarks)
    return counts


def extract_wms_and_reference(settings: Settings, ref_date: date) -> dict[str, int]:
    """Convert daily WMS & reference CSV drops into standardized Landing Parquet."""
    ref_iso = ref_date.isoformat()
    drop_dir = settings.wms_landing_dir / f"ref_date={ref_iso}"
    if not drop_dir.exists():
        raise FileNotFoundError(
            f"WMS/reference drop directory not found: {drop_dir}. "
            f"Run `python -m src.replay.load_daily_erp --ref-date {ref_iso}` first."
        )

    counts: dict[str, int] = {}
    for filename, source, entity, schema in FILE_DROP_SPECS:
        csv_path = drop_dir / filename
        if not csv_path.exists():
            raise FileNotFoundError(f"Expected daily drop file missing: {csv_path}")

        rows: list[tuple[Any, ...]] = []
        with csv_path.open("r", encoding="utf-8-sig", newline="") as fh:
            reader = csv.DictReader(fh)
            for rec in reader:
                rows.append(tuple(rec[col] for col in schema.names))

        target_dir = settings.local_landing_path(source, entity, ref_iso)
        row_count = _write_parquet(rows, schema, target_dir)
        counts[f"{source}/{entity}"] = row_count
        logger.info(
            "Converted %-20s | rows=%5d -> %s",
            f"{source}/{entity}",
            row_count,
            target_dir,
        )

    return counts


# =============================================================================
# Orchestrator & CLI
# =============================================================================
def run_extraction(
    ref_date: date,
    *,
    full_refresh: bool = False,
    skip_wms: bool = False,
    settings: Settings | None = None,
) -> dict[str, int]:
    """Run ERP + WMS/reference extraction to local Landing Parquet."""
    cfg = settings or get_settings()
    counts = extract_erp_tables(cfg, ref_date, full_refresh=full_refresh)
    if not skip_wms:
        counts.update(extract_wms_and_reference(cfg, ref_date))
    logger.info("Landing extraction complete for %s: %s", ref_date.isoformat(), counts)
    return counts


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Extract incremental ERP + WMS/reference slices to Landing Parquet."
    )
    parser.add_argument(
        "--ref-date",
        required=True,
        type=date.fromisoformat,
        help="Operational date to extract (YYYY-MM-DD, e.g. 2025-01-03)",
    )
    parser.add_argument(
        "--full-refresh",
        action="store_true",
        help="Ignore stored watermarks and extract all ERP rows up to ref_date",
    )
    parser.add_argument(
        "--skip-wms",
        action="store_true",
        help="Only extract PostgreSQL ERP tables; skip WMS/reference drops",
    )
    args = parser.parse_args(argv)
    run_extraction(
        args.ref_date,
        full_refresh=args.full_refresh,
        skip_wms=args.skip_wms,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
