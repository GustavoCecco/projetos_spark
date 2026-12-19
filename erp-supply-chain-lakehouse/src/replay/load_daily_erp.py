"""Daily ERP replay CLI + WMS/reference file-drop exporter.

Simulates one operational day (`--ref-date YYYY-MM-DD`) from the raw Kaggle CSVs:
  1. Seeds the 6 ERP master tables idempotently (`ON CONFLICT DO NOTHING`) using
     `REPLAY_START_DATE` as their initial `updated_at` watermark.
  2. Replays transactional ERP activity for `ref_date`:
     - `erp.purchasing`: inserts open POs (`order_date == ref_date`, receipt NULL)
       and updates goods receipts (`receipt_date == ref_date`), moving `updated_at`
       so incremental watermark extraction captures both lifecycle events.
     - `erp.sales`: inserts sales lines with `order_date == ref_date`.
  3. Optionally injects deterministic controlled anomalies (`--inject-anomalies`)
     for deduplication, DQ quarantine, and SCD Type 2 testing.
  4. Exports WMS & reference daily slices to `data/landing/wms/ref_date=YYYY-MM-DD/`,
     dynamically discarding the corrupted tail of `WEATHER_CLEAN.csv` (Decision D2)
     and including `ABC_SEGMENT_v22.csv` (Decision D3).

Usage:
    python -m src.replay.load_daily_erp --ref-date 2025-01-03
    python -m src.replay.load_daily_erp --ref-date 2025-01-04 --inject-anomalies
"""

from __future__ import annotations

import argparse
import csv
import logging
import random
import re
from datetime import UTC, date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from typing import Any

import psycopg2
from psycopg2.extras import execute_values

from src.config.settings import Settings, get_settings

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
)
logger = logging.getLogger("replay.load_daily_erp")

HEADER_TOKEN_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

# Fixed synthetic ID offsets so chaos rows never collide with real Kaggle IDs.
CHAOS_PO_BASE_ID = 900_000
CHAOS_SALES_BASE_ID = 9_000_000


def _ts(ref_date: date, hour: int) -> datetime:
    return datetime(ref_date.year, ref_date.month, ref_date.day, hour, 0, 0, tzinfo=UTC)


def _parse_bool(raw: str) -> bool:
    return raw.strip().lower() in {"true", "t", "1", "yes"}


def _parse_nullable_str(raw: str) -> str | None:
    cleaned = raw.strip()
    return cleaned if cleaned else None


def _read_csv_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8-sig", newline="") as fh:
        reader = csv.DictReader(fh)
        header = list(reader.fieldnames or [])
        rows = list(reader)
    return header, rows


def read_clean_weather_csv(path: Path) -> tuple[list[str], list[dict[str, str]], int]:
    """Read WEATHER_CLEAN.csv, dynamically stopping before any embedded foreign header.

    Implements Decision D2: WEATHER_CLEAN.csv contains the full ABC_SEGMENT CSV
    appended mid-file. We detect any foreign header dynamically rather than
    hard-coding a line number, log the discarded rows, and return only clean rows.
    """
    clean_rows: list[dict[str, str]] = []
    discarded = 0
    embedded_line: int | None = None
    embedded_header: list[str] | None = None

    with path.open("r", encoding="utf-8-sig", newline="") as fh:
        reader = csv.reader(fh)
        header = [h.strip() for h in next(reader)]
        for row in reader:
            if not row:
                continue
            if embedded_line is not None:
                discarded += 1
                continue

            first = row[0].strip()
            non_empty = [c.strip() for c in row if c.strip()]
            looks_like_foreign_header = (
                not DATE_RE.match(first)
                and len(non_empty) > 1
                and all(HEADER_TOKEN_RE.match(c) and "_" in c for c in non_empty)
            )
            if looks_like_foreign_header:
                embedded_line = reader.line_num
                embedded_header = [c.strip() for c in row]
                continue

            if len(row) == len(header):
                clean_rows.append(dict(zip(header, (c.strip() for c in row), strict=True)))

    if embedded_line is not None:
        logger.warning(
            "Decision D2: Detected embedded foreign header in %s at line %d (%s); "
            "discarded %d trailing rows and kept %d valid weather rows.",
            path.name,
            embedded_line,
            ",".join(embedded_header or []),
            discarded,
            len(clean_rows),
        )

    return header, clean_rows, discarded


def _connect_erp(settings: Settings):
    return psycopg2.connect(
        host=settings.erp_db_host,
        port=settings.erp_db_port,
        dbname=settings.erp_db_name,
        user=settings.erp_db_user,
        password=settings.erp_db_password,
        connect_timeout=10,
    )


def _execute_values_count(cur, sql: str, values: list[tuple[Any, ...]]) -> int:
    """Run execute_values across all pages and return the exact inserted row count.

    `psycopg2.extras.execute_values` splits writes into 100-row pages, so
    `cur.rowcount` only reflects the last page. Using `RETURNING 1` with
    `fetch=True` yields the true total across all pages.
    """
    if not values:
        return 0
    return len(execute_values(cur, f"{sql} RETURNING 1", values, fetch=True))


# =============================================================================
# 1. Master data seeding (idempotent)
# =============================================================================
def seed_master_tables(cur, settings: Settings) -> dict[str, int]:
    """Seed all 6 ERP master tables idempotently (FK-safe order)."""
    raw_dir = settings.raw_kaggle_dir
    schema = settings.erp_db_schema
    seed_ts = _ts(date.fromisoformat(settings.replay_start_date), 0)
    inserted: dict[str, int] = {}

    # 1. products
    _, rows = _read_csv_rows(raw_dir / "PRODUCT.csv")
    values = [
        (
            int(r["product_id"]),
            r["product_code"].strip(),
            r["product_name"].strip(),
            r["category"].strip(),
            r["uom"].strip(),
            _parse_bool(r["is_active"]),
            r["pro_currency"].strip(),
            Decimal(r["base_price"]),
            Decimal(r["base_cost"]),
            Decimal(r["holding_cost_rate"]),
            seed_ts,
            seed_ts,
        )
        for r in rows
    ]
    inserted["products"] = _execute_values_count(
        cur,
        f"""
        INSERT INTO {schema}.products (
            product_id, product_code, product_name, category, uom, is_active,
            pro_currency, base_price, base_cost, holding_cost_rate, created_at, updated_at
        ) VALUES %s
        ON CONFLICT (product_id) DO NOTHING
        """,
        values,
    )

    # 2. suppliers
    _, rows = _read_csv_rows(raw_dir / "SUPPLIER.csv")
    values = [
        (
            int(r["supplier_id"]),
            r["supplier_name"].strip(),
            r["supplier_city"].strip(),
            r["supplier_country"].strip(),
            _parse_bool(r["is_active"]),
            seed_ts,
            seed_ts,
        )
        for r in rows
    ]
    inserted["suppliers"] = _execute_values_count(
        cur,
        f"""
        INSERT INTO {schema}.suppliers (
            supplier_id, supplier_name, supplier_city, supplier_country, is_active,
            created_at, updated_at
        ) VALUES %s
        ON CONFLICT (supplier_id) DO NOTHING
        """,
        values,
    )

    # 3. product_suppliers
    _, rows = _read_csv_rows(raw_dir / "PRODUCT_SUPPLIER.csv")
    values = [
        (
            int(r["product_supplier_id"]),
            int(r["product_id"]),
            int(r["supplier_id"]),
            _parse_bool(r["is_primary"]),
            int(r["min_order_qty"]),
            seed_ts,
            seed_ts,
        )
        for r in rows
    ]
    inserted["product_suppliers"] = _execute_values_count(
        cur,
        f"""
        INSERT INTO {schema}.product_suppliers (
            product_supplier_id, product_id, supplier_id, is_primary, min_order_qty,
            created_at, updated_at
        ) VALUES %s
        ON CONFLICT (product_supplier_id) DO NOTHING
        """,
        values,
    )

    # 4. supply_routes
    _, rows = _read_csv_rows(raw_dir / "SUPPLY_ROUTE.csv")
    values = [
        (
            int(r["route_id"]),
            int(r["supplier_id"]),
            r["origin_city"].strip(),
            r["destination_city"].strip(),
            r["transport_mode"].strip(),
            int(r["lead_time_mean_days"]),
            int(r["lead_time_std_days"]),
            Decimal(r["shipment_cost"]),
            seed_ts,
            seed_ts,
        )
        for r in rows
    ]
    inserted["supply_routes"] = _execute_values_count(
        cur,
        f"""
        INSERT INTO {schema}.supply_routes (
            route_id, supplier_id, origin_city, destination_city, transport_mode,
            lead_time_mean_days, lead_time_std_days, shipment_cost, created_at, updated_at
        ) VALUES %s
        ON CONFLICT (route_id) DO NOTHING
        """,
        values,
    )

    # 5. customers
    _, rows = _read_csv_rows(raw_dir / "CUSTOMER_COMPANY.csv")
    values = [
        (
            int(r["customer_id"]),
            r["customer_name"].strip(),
            r["customer_city"].strip(),
            r["customer_segment"].strip(),
            seed_ts,
            seed_ts,
        )
        for r in rows
    ]
    inserted["customers"] = _execute_values_count(
        cur,
        f"""
        INSERT INTO {schema}.customers (
            customer_id, customer_name, customer_city, customer_segment, created_at, updated_at
        ) VALUES %s
        ON CONFLICT (customer_id) DO NOTHING
        """,
        values,
    )

    # 6. sales_channels
    _, rows = _read_csv_rows(raw_dir / "SALES_CHANNEL.csv")
    values = [
        (
            int(r["channel_id"]),
            r["channel_name"].strip(),
            r["fulfillment_type"].strip(),
            _parse_nullable_str(r["ship_mode"]),
            int(r["sla_days"]),
            seed_ts,
            seed_ts,
        )
        for r in rows
    ]
    inserted["sales_channels"] = _execute_values_count(
        cur,
        f"""
        INSERT INTO {schema}.sales_channels (
            channel_id, channel_name, fulfillment_type, ship_mode, sla_days,
            created_at, updated_at
        ) VALUES %s
        ON CONFLICT (channel_id) DO NOTHING
        """,
        values,
    )

    return inserted


# =============================================================================
# 2. Transactional daily replay (purchasing lifecycle + sales)
# =============================================================================
def replay_purchasing(cur, settings: Settings, ref_date: date) -> dict[str, int]:
    """Replay open PO creations and goods receipts occurring on `ref_date`."""
    schema = settings.erp_db_schema
    _, rows = _read_csv_rows(settings.raw_kaggle_dir / "PURCHASING.csv")

    ref_iso = ref_date.isoformat()
    ts_order = _ts(ref_date, 10)
    ts_receipt = _ts(ref_date, 16)

    order_rows = [r for r in rows if r["order_date"] == ref_iso]
    receipt_rows = [r for r in rows if r["receipt_date"] == ref_iso and r["order_date"] < ref_iso]

    candidate_ids = [int(r["po_line_id"]) for r in order_rows + receipt_rows]
    existing_status: dict[int, date | None] = {}
    if candidate_ids:
        cur.execute(
            f"""
            SELECT po_line_id, MAX(receipt_date)
            FROM {schema}.purchasing
            WHERE po_line_id = ANY(%s)
            GROUP BY po_line_id
            """,
            (candidate_ids,),
        )
        existing_status = {po_id: rec_dt for po_id, rec_dt in cur.fetchall()}

    # A) Orders placed on ref_date
    new_po_values: list[tuple[Any, ...]] = []
    for r in order_rows:
        po_id = int(r["po_line_id"])
        if po_id in existing_status:
            continue  # idempotent re-run
        same_day_receipt = r["receipt_date"] == ref_iso
        new_po_values.append(
            (
                po_id,
                int(r["product_id"]),
                int(r["supplier_id"]),
                int(r["route_id"]),
                date.fromisoformat(r["order_date"]),
                date.fromisoformat(r["receipt_date"]) if same_day_receipt else None,
                int(r["qty_ordered"]),
                int(r["qty_received"]) if same_day_receipt else None,
                Decimal(r["unit_cost"]),
                r["purch_currency"].strip(),
                ts_order,
                ts_receipt if same_day_receipt else ts_order,
            )
        )

    if new_po_values:
        execute_values(
            cur,
            f"""
            INSERT INTO {schema}.purchasing (
                po_line_id, product_id, supplier_id, route_id, order_date,
                receipt_date, qty_ordered, qty_received, unit_cost, purch_currency,
                created_at, updated_at
            ) VALUES %s
            """,
            new_po_values,
        )

    # B) Goods receipts arriving on ref_date for earlier orders
    updated_receipts = 0
    backfilled_receipts: list[tuple[Any, ...]] = []
    for r in receipt_rows:
        po_id = int(r["po_line_id"])
        if po_id in existing_status:
            if existing_status[po_id] is not None:
                continue  # already received (idempotent re-run)
            cur.execute(
                f"""
                UPDATE {schema}.purchasing
                SET receipt_date = %s,
                    qty_received = %s,
                    updated_at = %s
                WHERE po_line_id = %s
                  AND receipt_date IS NULL
                """,
                (date.fromisoformat(r["receipt_date"]), int(r["qty_received"]), ts_receipt, po_id),
            )
            updated_receipts += cur.rowcount
        else:
            # Standalone single-day run where the original order_date wasn't replayed yet
            orig_order_date = date.fromisoformat(r["order_date"])
            backfilled_receipts.append(
                (
                    po_id,
                    int(r["product_id"]),
                    int(r["supplier_id"]),
                    int(r["route_id"]),
                    orig_order_date,
                    date.fromisoformat(r["receipt_date"]),
                    int(r["qty_ordered"]),
                    int(r["qty_received"]),
                    Decimal(r["unit_cost"]),
                    r["purch_currency"].strip(),
                    _ts(orig_order_date, 10),
                    ts_receipt,
                )
            )

    if backfilled_receipts:
        execute_values(
            cur,
            f"""
            INSERT INTO {schema}.purchasing (
                po_line_id, product_id, supplier_id, route_id, order_date,
                receipt_date, qty_ordered, qty_received, unit_cost, purch_currency,
                created_at, updated_at
            ) VALUES %s
            """,
            backfilled_receipts,
        )

    return {
        "po_opened": len(new_po_values),
        "po_received_updated": updated_receipts,
        "po_received_inserted": len(backfilled_receipts),
    }


def replay_sales(cur, settings: Settings, ref_date: date) -> int:
    """Insert sales order lines for `ref_date` idempotently."""
    schema = settings.erp_db_schema
    _, rows = _read_csv_rows(settings.raw_kaggle_dir / "SALES.csv")
    ref_iso = ref_date.isoformat()
    ts_sale = _ts(ref_date, 12)

    day_rows = [r for r in rows if r["order_date"] == ref_iso]
    if not day_rows:
        return 0

    values = [
        (
            int(r["sales_id"]),
            int(r["product_id"]),
            int(r["customer_id"]),
            int(r["channel_id"]),
            date.fromisoformat(r["order_date"]),
            int(r["qty"]),
            Decimal(r["unit_price"]),
            Decimal(r["discount_rate"]).quantize(Decimal("0.0000000001"), rounding=ROUND_HALF_UP),
            r["sale_currency"].strip(),
            ts_sale,
            ts_sale,
        )
        for r in day_rows
    ]
    return _execute_values_count(
        cur,
        f"""
        INSERT INTO {schema}.sales (
            sales_id, product_id, customer_id, channel_id, order_date,
            qty, unit_price, discount_rate, sale_currency, created_at, updated_at
        ) VALUES %s
        ON CONFLICT (sales_id) DO NOTHING
        """,
        values,
    )


# =============================================================================
# 3. Controlled chaos injection (dedup, DQ quarantine, SCD Type 2)
# =============================================================================
def inject_erp_anomalies(cur, settings: Settings, ref_date: date) -> dict[str, int]:
    """Deterministically inject realistic defects + SCD2 updates for `ref_date`.

    Idempotent: re-running `--ref-date D --inject-anomalies` detects the existing
    `D 22:00:00Z` chaos slot and avoids duplicating chaos rows or double-bumping prices.
    """
    schema = settings.erp_db_schema
    day_start = _ts(ref_date, 0)
    day_end = _ts(ref_date + timedelta(days=1), 0)
    chaos_ts = _ts(ref_date, 22)
    rng = random.Random(f"erp-chaos-{ref_date.isoformat()}")
    day_seq = (ref_date - date(2024, 1, 1)).days
    stats = {
        "po_duplicates": 0,
        "po_dq_defects": 0,
        "sales_dq_defects": 0,
        "scd2_products_updated": 0,
        "scd2_suppliers_updated": 0,
    }

    # --- A) Purchasing chaos (only if not yet injected for this ref_date) ---
    cur.execute(
        f"SELECT COUNT(*) FROM {schema}.purchasing WHERE created_at = %s",
        (chaos_ts,),
    )
    if cur.fetchone()[0] == 0:
        cur.execute(
            f"""
            SELECT COUNT(*) FROM {schema}.purchasing
            WHERE updated_at >= %s AND updated_at < %s AND created_at <> %s
            """,
            (day_start, day_end, chaos_ts),
        )
        normal_po_today = cur.fetchone()[0]

        # 1. Duplicate PO key (tests Silver row_number() deduplication)
        cur.execute(
            f"""
            SELECT po_line_id, product_id, supplier_id, route_id, order_date,
                   receipt_date, qty_ordered, qty_received, unit_cost, purch_currency
            FROM {schema}.purchasing
            WHERE updated_at <= %s AND supplier_id IS NOT NULL
            ORDER BY updated_at DESC, erp_row_id DESC
            LIMIT 1
            """,
            (chaos_ts,),
        )
        sample_po = cur.fetchone()
        if sample_po is not None:
            cur.execute(
                f"""
                INSERT INTO {schema}.purchasing (
                    po_line_id, product_id, supplier_id, route_id, order_date,
                    receipt_date, qty_ordered, qty_received, unit_cost, purch_currency,
                    created_at, updated_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (*sample_po, chaos_ts, chaos_ts),
            )
            stats["po_duplicates"] += 1

        # 2. DQ quarantine defects: scale to stay safely under the 10% circuit breaker
        if normal_po_today >= 20:
            defects_to_inject = ["neg_qty", "null_supplier"]
        elif normal_po_today >= 9:
            defects_to_inject = ["neg_qty"] if day_seq % 2 == 0 else ["null_supplier"]
        else:
            defects_to_inject = []
        sample_product_id = rng.randint(1, 120)
        sample_supplier_id = rng.randint(1, 12)
        cur.execute(
            f"SELECT route_id FROM {schema}.supply_routes WHERE supplier_id = %s LIMIT 1",
            (sample_supplier_id,),
        )
        route_row = cur.fetchone()
        sample_route_id = route_row[0] if route_row else 1

        for idx, defect in enumerate(defects_to_inject, start=1):
            bad_po_id = CHAOS_PO_BASE_ID + day_seq * 10 + idx
            if defect == "neg_qty":
                cur.execute(
                    f"""
                    INSERT INTO {schema}.purchasing (
                        po_line_id, product_id, supplier_id, route_id, order_date,
                        receipt_date, qty_ordered, qty_received, unit_cost, purch_currency,
                        created_at, updated_at
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 'USD', %s, %s)
                    """,
                    (
                        bad_po_id,
                        sample_product_id,
                        sample_supplier_id,
                        sample_route_id,
                        ref_date,
                        ref_date,
                        100,
                        -15,  # violates qty_received >= 0
                        Decimal("95.00"),
                        chaos_ts,
                        chaos_ts,
                    ),
                )
            else:
                cur.execute(
                    f"""
                    INSERT INTO {schema}.purchasing (
                        po_line_id, product_id, supplier_id, route_id, order_date,
                        receipt_date, qty_ordered, qty_received, unit_cost, purch_currency,
                        created_at, updated_at
                    ) VALUES (%s, %s, NULL, %s, %s, %s, %s, %s, %s, 'USD', %s, %s)
                    """,
                    (
                        bad_po_id,
                        sample_product_id,
                        sample_route_id,
                        ref_date,
                        ref_date,
                        100,
                        100,
                        Decimal("105.00"),
                        chaos_ts,
                        chaos_ts,
                    ),
                )
            stats["po_dq_defects"] += 1

    # --- B) Sales DQ defects (~1.7% on a normal ~116-row day) ---
    cur.execute(
        f"SELECT COUNT(*) FROM {schema}.sales WHERE order_date = %s AND created_at <> %s",
        (ref_date, chaos_ts),
    )
    normal_sales_today = cur.fetchone()[0]
    if normal_sales_today >= 20:
        bad_sales = [
            (
                CHAOS_SALES_BASE_ID + day_seq * 10 + 1,
                rng.randint(1, 120),
                rng.randint(1, 120),
                rng.randint(1, 4),
                ref_date,
                -3,  # violates qty > 0
                Decimal("120.00"),
                Decimal("0.0500000000"),
                "USD",
                chaos_ts,
                chaos_ts,
            ),
            (
                CHAOS_SALES_BASE_ID + day_seq * 10 + 2,
                rng.randint(1, 120),
                rng.randint(1, 120),
                rng.randint(1, 4),
                ref_date,
                5,
                Decimal("-45.00"),  # violates unit_price >= 0
                Decimal("0.0000000000"),
                "EUR",
                chaos_ts,
                chaos_ts,
            ),
        ]
        stats["sales_dq_defects"] = _execute_values_count(
            cur,
            f"""
            INSERT INTO {schema}.sales (
                sales_id, product_id, customer_id, channel_id, order_date,
                qty, unit_price, discount_rate, sale_currency, created_at, updated_at
            ) VALUES %s
            ON CONFLICT (sales_id) DO NOTHING
            """,
            bad_sales,
        )

    # --- C) SCD Type 2 master updates (idempotent via updated_at check) ---
    cur.execute(f"SELECT COUNT(*) FROM {schema}.products WHERE updated_at = %s", (chaos_ts,))
    if cur.fetchone()[0] == 0:
        target_products = sorted(rng.sample(range(1, 121), 2))
        cur.execute(
            f"""
            UPDATE {schema}.products
            SET base_price = ROUND(base_price * 1.05, 2),
                base_cost  = ROUND(base_cost  * 1.03, 2),
                updated_at = %s
            WHERE product_id = ANY(%s)
            """,
            (chaos_ts, target_products),
        )
        stats["scd2_products_updated"] = cur.rowcount

    cur.execute(f"SELECT COUNT(*) FROM {schema}.suppliers WHERE updated_at = %s", (chaos_ts,))
    if cur.fetchone()[0] == 0:
        target_supplier = (day_seq % 12) + 1
        cur.execute(
            f"""
            UPDATE {schema}.suppliers
            SET is_active  = NOT is_active,
                updated_at = %s
            WHERE supplier_id = %s
            """,
            (chaos_ts, target_supplier),
        )
        stats["scd2_suppliers_updated"] = cur.rowcount

    return stats


# =============================================================================
# 4. WMS & Reference file-drop export (data/landing/wms/ref_date=YYYY-MM-DD/)
# =============================================================================
def _write_csv(path: Path, header: list[str], rows: list[dict[str, str]]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=header)
        writer.writeheader()
        writer.writerows(rows)
    return len(rows)


def export_wms_and_reference(
    settings: Settings, ref_date: date, inject_anomalies: bool = False
) -> dict[str, int]:
    """Export daily WMS & reference CSV drops into `wms_landing_dir/ref_date=YYYY-MM-DD/`."""
    ref_iso = ref_date.isoformat()
    out_dir = settings.wms_landing_dir / f"ref_date={ref_iso}"
    raw_dir = settings.raw_kaggle_dir
    counts: dict[str, int] = {}

    # 1. daily_stock (date == ref_date)
    header, rows = _read_csv_rows(raw_dir / "DAILY_STOCK.csv")
    stock_day = [r for r in rows if r["date"] == ref_iso]
    if inject_anomalies and len(stock_day) >= 20:
        rng = random.Random(f"wms-chaos-{ref_iso}")
        for idx in rng.sample(range(len(stock_day)), 2):
            stock_day[idx] = {**stock_day[idx], "on_hand_qty": "-5"}
    counts["daily_stock"] = _write_csv(out_dir / "daily_stock.csv", header, stock_day)

    # 2. weather_clean (Decision D2: discard corrupted embedded ABC_SEGMENT tail)
    header, clean_weather, _ = read_clean_weather_csv(raw_dir / "WEATHER_CLEAN.csv")
    weather_day = [r for r in clean_weather if r["date"] == ref_iso]
    counts["weather_clean"] = _write_csv(out_dir / "weather_clean.csv", header, weather_day)

    # 3. special_events (date == ref_date)
    header, rows = _read_csv_rows(raw_dir / "SPECIAL_EVENTS.csv")
    events_day = [r for r in rows if r["date"] == ref_iso]
    counts["special_events"] = _write_csv(out_dir / "special_events.csv", header, events_day)

    # 4. calendar (full 1,096-row reference so dim_date always covers future receipts)
    header, rows = _read_csv_rows(raw_dir / "CALENDAR.csv")
    counts["calendar"] = _write_csv(out_dir / "calendar.csv", header, rows)

    # 5. abc_segment (Decision D3: all segments active on or before ref_date)
    header, rows = _read_csv_rows(raw_dir / "ABC_SEGMENT_v22.csv")
    abc_known = [r for r in rows if r["period_start"] <= ref_iso]
    counts["abc_segment"] = _write_csv(out_dir / "abc_segment.csv", header, abc_known)

    return counts


# =============================================================================
# Orchestrator & CLI
# =============================================================================
def run_daily_replay(
    ref_date: date,
    *,
    inject_anomalies: bool = False,
    skip_wms: bool = False,
    settings: Settings | None = None,
) -> dict[str, Any]:
    """Execute one full idempotent replay day (ERP DB + WMS file drop)."""
    cfg = settings or get_settings()
    summary: dict[str, Any] = {
        "ref_date": ref_date.isoformat(),
        "inject_anomalies": inject_anomalies,
    }

    with _connect_erp(cfg) as conn, conn.cursor() as cur:
        summary["master_seeded"] = seed_master_tables(cur, cfg)
        po_stats = replay_purchasing(cur, cfg, ref_date)
        sales_inserted = replay_sales(cur, cfg, ref_date)
        summary["purchasing"] = po_stats
        summary["sales_inserted"] = sales_inserted

        if inject_anomalies:
            summary["chaos"] = inject_erp_anomalies(cur, cfg, ref_date)

    if not skip_wms:
        summary["wms_exported"] = export_wms_and_reference(
            cfg, ref_date, inject_anomalies=inject_anomalies
        )

    logger.info("Replay finished for %s: %s", ref_date.isoformat(), summary)
    return summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Replay one operational day into Postgres ERP + WMS landing drop."
    )
    parser.add_argument(
        "--ref-date",
        required=True,
        type=date.fromisoformat,
        help="Operational date to replay (YYYY-MM-DD, e.g. 2025-01-03)",
    )
    parser.add_argument(
        "--inject-anomalies",
        action="store_true",
        help="Inject deterministic defects (duplicates, negative qty, null supplier, SCD2 changes)",
    )
    parser.add_argument(
        "--skip-wms",
        action="store_true",
        help="Only replay PostgreSQL ERP tables; skip WMS/reference CSV export",
    )
    args = parser.parse_args(argv)
    run_daily_replay(
        args.ref_date,
        inject_anomalies=args.inject_anomalies,
        skip_wms=args.skip_wms,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
