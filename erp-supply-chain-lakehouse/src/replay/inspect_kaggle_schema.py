"""Inspect the raw Kaggle CSVs (umuttuygurr/supply-chain-v2) before writing any schema.

Zero third-party dependencies (stdlib only) so it can run before the project
environment is installed. For every CSV in ``data/raw_kaggle/`` it reports:

* real header names, row count, delimiter and encoding;
* per column: inferred logical type, null count, distinct count, min/max,
  max string length, decimal precision/scale and sample values;
* suggested PostgreSQL and Spark types;
* primary-key candidates (unique + non-null columns) and foreign-key
  candidates (``*_id`` columns whose values are a subset of another file's
  key column with the same name).

Outputs a Markdown report (human review) and a JSON report (machine-readable,
reused later by the replay/Spark schema code).

Usage:
    python src/replay/inspect_kaggle_schema.py
    python src/replay/inspect_kaggle_schema.py --raw-dir data/raw_kaggle --out-dir docs/data_inspection
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import sys
from dataclasses import asdict, dataclass, field
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_RAW_DIR = PROJECT_ROOT / "data" / "raw_kaggle"
DEFAULT_OUT_DIR = PROJECT_ROOT / "docs" / "data_inspection"

NULL_TOKENS = {"", "null", "none", "nan", "na", "n/a", "nat"}
BOOL_TRUE = {"true", "t", "yes", "y"}
BOOL_FALSE = {"false", "f", "no", "n"}
DISTINCT_CAP = 50_000
SAMPLE_SIZE = 5

INT_RE = re.compile(r"^[+-]?\d+$")
DEC_RE = re.compile(r"^[+-]?(\d+\.\d*|\.\d+|\d+)([eE][+-]?\d+)?$")
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
TS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}(:\d{2}(\.\d+)?)?$")

# Type lattice: each value narrows the set of types the column can still be.
TYPE_ORDER = ["boolean", "integer", "decimal", "date", "timestamp", "string"]


@dataclass
class ColumnProfile:
    name: str
    position: int
    non_null: int = 0
    nulls: int = 0
    candidates: set[str] = field(default_factory=lambda: set(TYPE_ORDER))
    distinct: set[str] = field(default_factory=set)
    distinct_overflow: bool = False
    samples: list[str] = field(default_factory=list)
    max_len: int = 0
    max_int_digits: int = 0
    max_scale: int = 0
    num_min: Decimal | None = None
    num_max: Decimal | None = None
    str_min: str | None = None
    str_max: str | None = None
    has_leading_trailing_ws: bool = False

    def observe(self, raw: str) -> None:
        if raw != raw.strip():
            self.has_leading_trailing_ws = True
        value = raw.strip()
        if value.lower() in NULL_TOKENS:
            self.nulls += 1
            return
        self.non_null += 1
        self.max_len = max(self.max_len, len(value))
        if len(self.samples) < SAMPLE_SIZE and value not in self.samples:
            self.samples.append(value)
        if not self.distinct_overflow:
            self.distinct.add(value)
            if len(self.distinct) > DISTINCT_CAP:
                self.distinct_overflow = True
                self.distinct.clear()
        self.str_min = value if self.str_min is None else min(self.str_min, value)
        self.str_max = value if self.str_max is None else max(self.str_max, value)
        self._narrow(value)

    def _narrow(self, value: str) -> None:
        low = value.lower()
        c = self.candidates
        if "boolean" in c and low not in BOOL_TRUE | BOOL_FALSE | {"0", "1"}:
            c.discard("boolean")
        if "integer" in c and not INT_RE.match(value):
            c.discard("integer")
        if "decimal" in c:
            if DEC_RE.match(value):
                self._track_numeric(value)
            else:
                c.discard("decimal")
        if "date" in c and not _is_date(value):
            c.discard("date")
        if "timestamp" in c and not (_is_date(value) or _is_ts(value)):
            c.discard("timestamp")

    def _track_numeric(self, value: str) -> None:
        try:
            num = Decimal(value)
        except InvalidOperation:
            self.candidates.discard("decimal")
            return
        self.num_min = num if self.num_min is None else min(self.num_min, num)
        self.num_max = num if self.num_max is None else max(self.num_max, num)
        digits = value.lstrip("+-").lower().split("e")[0]
        int_part, _, frac_part = digits.partition(".")
        self.max_int_digits = max(self.max_int_digits, len(int_part.lstrip("0")) or 1)
        self.max_scale = max(self.max_scale, len(frac_part.rstrip("0")))

    # ---------- derived properties ----------
    @property
    def inferred_type(self) -> str:
        if self.non_null == 0:
            return "string"
        c = self.candidates
        # "boolean" only if values are textual booleans OR an is_/has_ flag with 0/1.
        if "boolean" in c:
            textual = any(v.lower() in BOOL_TRUE | BOOL_FALSE for v in self.distinct)
            flag_name = self.name.lower().startswith(("is_", "has_", "flag_"))
            if textual or flag_name:
                return "boolean"
        for t in ("integer", "decimal", "date", "timestamp"):
            if t in c:
                return t
        return "string"

    @property
    def distinct_count(self) -> int | None:
        return None if self.distinct_overflow else len(self.distinct)

    @property
    def is_unique(self) -> bool:
        return (
            not self.distinct_overflow
            and self.nulls == 0
            and self.non_null > 0
            and len(self.distinct) == self.non_null
        )

    @property
    def postgres_type(self) -> str:
        t = self.inferred_type
        if t == "boolean":
            return "BOOLEAN"
        if t == "integer":
            big = self.num_max is not None and (
                abs(self.num_max) > 2_000_000_000 or abs(self.num_min or 0) > 2_000_000_000
            )
            return "BIGINT" if big else "INTEGER"
        if t == "decimal":
            scale = max(self.max_scale, 2)
            precision = max(self.max_int_digits + scale + 2, 12)
            return f"NUMERIC({min(precision, 38)},{min(scale, 10)})"
        if t == "date":
            return "DATE"
        if t == "timestamp":
            return "TIMESTAMP"
        # headroom over the observed max length
        return f"VARCHAR({max(16, _round_up(self.max_len * 2))})"

    @property
    def spark_type(self) -> str:
        t = self.inferred_type
        if t == "decimal":
            return (
                "DecimalType(18,2)"
                if self.max_scale <= 2
                else f"DecimalType(18,{min(self.max_scale, 6)})"
            )
        return {
            "boolean": "BooleanType()",
            "integer": "LongType()" if self.postgres_type == "BIGINT" else "IntegerType()",
            "date": "DateType()",
            "timestamp": "TimestampType()",
        }.get(t, "StringType()")

    def to_dict(self) -> dict:
        t = self.inferred_type
        numeric = t in {"integer", "decimal"}
        return {
            "name": self.name,
            "position": self.position,
            "inferred_type": t,
            "postgres_type": self.postgres_type,
            "spark_type": self.spark_type,
            "non_null": self.non_null,
            "nulls": self.nulls,
            "distinct_count": self.distinct_count,
            "is_unique": self.is_unique,
            "min": str(self.num_min) if numeric and self.num_min is not None else self.str_min,
            "max": str(self.num_max) if numeric and self.num_max is not None else self.str_max,
            "max_len": self.max_len,
            "max_scale": self.max_scale if t == "decimal" else None,
            "samples": self.samples,
            "low_cardinality_values": (
                sorted(self.distinct)
                if t in {"string", "boolean"}
                and self.distinct_count is not None
                and self.distinct_count <= 12
                else None
            ),
            "whitespace_issues": self.has_leading_trailing_ws,
        }


@dataclass
class TableProfile:
    file: str
    table: str
    encoding: str
    delimiter: str
    row_count: int
    columns: list[dict]
    pk_candidates: list[str]
    composite_pk_candidate: list[str] | None
    bad_rows: int
    embedded_segments: list[dict] = field(default_factory=list)
    fk_candidates: list[dict] = field(default_factory=list)


# ---------------------------------------------------------------- helpers
def _round_up(n: int, step: int = 16) -> int:
    return ((n + step - 1) // step) * step


def _is_date(v: str) -> bool:
    if not DATE_RE.match(v):
        return False
    try:
        date.fromisoformat(v)
        return True
    except ValueError:
        return False


def _is_ts(v: str) -> bool:
    if not TS_RE.match(v):
        return False
    try:
        datetime.fromisoformat(v.replace(" ", "T"))
        return True
    except ValueError:
        return False


def _detect_encoding(path: Path) -> str:
    raw = path.read_bytes()[:65536]
    if raw.startswith(b"\xef\xbb\xbf"):
        return "utf-8-sig"
    try:
        raw.decode("utf-8")
        return "utf-8"
    except UnicodeDecodeError:
        return "latin-1"


def _detect_delimiter(path: Path, encoding: str) -> str:
    with path.open("r", encoding=encoding, newline="") as fh:
        sample = fh.read(16384)
    try:
        return csv.Sniffer().sniff(sample, delimiters=",;|\t").delimiter
    except csv.Error:
        return ","


def _table_name(file_stem: str) -> str:
    name = re.sub(r"_v\d+$", "", file_stem, flags=re.IGNORECASE)
    return name.lower()


def _composite_key(
    path: Path, enc: str, delim: str, cols: list[ColumnProfile], max_rows: int
) -> list[str] | None:
    """Try common composite grains (e.g. product_id + date) when no single PK exists."""
    names = [c.name for c in cols]
    date_cols = [n for n in names if n.lower() in {"date", "order_date", "period_start"}]
    id_cols = [n for n in names if n.lower().endswith("_id") or n.lower() == "city"]
    combos = [[i, d] for d in date_cols for i in id_cols]
    for combo in combos:
        idx = [names.index(c) for c in combo]
        seen: set[tuple] = set()
        ok = True
        with path.open("r", encoding=enc, newline="") as fh:
            reader = csv.reader(fh, delimiter=delim)
            next(reader, None)
            for n, row in enumerate(reader):
                if n >= max_rows:  # ignore embedded foreign segments
                    break
                if len(row) != len(names):
                    continue
                key = tuple(row[i].strip() for i in idx)
                if key in seen or any(k == "" for k in key):
                    ok = False
                    break
                seen.add(key)
        if ok:
            return combo
    return None


def read_header(path: Path) -> tuple[str, ...]:
    enc = _detect_encoding(path)
    with path.open("r", encoding=enc, newline="") as fh:
        first = next(csv.reader(fh, delimiter=_detect_delimiter(path, enc)), [])
    return tuple(h.strip() for h in first)


HEADER_TOKEN_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _looks_like_header(row: list[str], known_headers: dict[tuple[str, ...], str]) -> str | None:
    """Return the owning file name if ``row`` is a header line (own or foreign)."""
    key = tuple(v.strip() for v in row)
    if key in known_headers:
        return known_headers[key]
    non_empty = [v for v in key if v]
    if len(non_empty) > 1 and all(HEADER_TOKEN_RE.match(v) and "_" in v for v in non_empty):
        return "<unknown>"
    return None


# ---------------------------------------------------------------- core
def profile_csv(
    path: Path, known_headers: dict[tuple[str, ...], str] | None = None
) -> tuple[TableProfile, dict[str, set[str]]]:
    """Profile one CSV. If another file's header is found mid-file (concatenated
    exports), profiling stops there: only the leading, genuine segment is typed,
    and the foreign segment is reported in ``embedded_segments``."""
    known_headers = known_headers or {}
    enc = _detect_encoding(path)
    delim = _detect_delimiter(path, enc)
    bad_rows = 0
    rows = 0
    segments: list[dict] = []
    with path.open("r", encoding=enc, newline="") as fh:
        reader = csv.reader(fh, delimiter=delim)
        header = [h.strip() for h in next(reader)]
        cols = [ColumnProfile(name=h, position=i + 1) for i, h in enumerate(header)]
        for row in reader:
            if not row:
                continue
            owner = _looks_like_header(row, known_headers)
            if owner is not None:
                segments.append(
                    {
                        "line": reader.line_num,
                        "header": [v.strip() for v in row],
                        "matches_file": owner,
                        "trailing_rows": 0,
                    }
                )
                continue
            if segments:  # inside a foreign segment: count, do not profile
                segments[-1]["trailing_rows"] += 1
                continue
            if len(row) != len(header):
                bad_rows += 1
                continue
            rows += 1
            for col, val in zip(cols, row, strict=True):
                col.observe(val)

    pk = [c.name for c in cols if c.is_unique and c.inferred_type in {"integer", "string", "date"}]
    composite = None if pk else _composite_key(path, enc, delim, cols, max_rows=rows)
    id_values = {
        c.name: set(c.distinct)
        for c in cols
        if c.name.lower().endswith("_id") and not c.distinct_overflow
    }
    table = TableProfile(
        file=path.name,
        table=_table_name(path.stem),
        encoding=enc,
        delimiter=delim,
        row_count=rows,
        columns=[c.to_dict() for c in cols],
        pk_candidates=pk,
        composite_pk_candidate=composite,
        bad_rows=bad_rows,
        embedded_segments=segments,
    )
    return table, id_values


def detect_fks(tables: list[TableProfile], id_values: dict[str, dict[str, set[str]]]) -> None:
    """A column X_id in table A references table B if B has X_id as a single-column PK
    and every value of A.X_id exists in B.X_id."""
    owners = {pk: t.table for t in tables for pk in t.pk_candidates if pk.lower().endswith("_id")}
    for t in tables:
        for col, values in id_values[t.table].items():
            owner = owners.get(col)
            if not owner or owner == t.table:
                continue
            parent_values = id_values[owner][col]
            orphans = values - parent_values
            t.fk_candidates.append(
                {
                    "column": col,
                    "references": f"{owner}.{col}",
                    "orphan_distinct_values": len(orphans),
                    "orphan_examples": sorted(orphans)[:5],
                }
            )


# ---------------------------------------------------------------- reports
def render_markdown(tables: list[TableProfile], raw_dir: Path) -> str:
    out = [
        "# Kaggle Raw Data Inspection Report",
        "",
        f"- Source dir: `{raw_dir.relative_to(PROJECT_ROOT) if raw_dir.is_relative_to(PROJECT_ROOT) else raw_dir}`",
        f"- Generated at: `{datetime.now().isoformat(timespec='seconds')}`",
        f"- Files inspected: **{len(tables)}**",
        "",
        "## Summary",
        "",
        "| File | Table | Rows | Cols | PK candidate(s) | Composite grain | Bad rows | Embedded segments |",
        "|---|---|---:|---:|---|---|---:|---|",
    ]
    for t in tables:
        emb = "; ".join(
            f"⚠️ line {s['line']}: `{s['matches_file']}` (+{s['trailing_rows']} rows)"
            for s in t.embedded_segments
        )
        out.append(
            f"| `{t.file}` | `{t.table}` | {t.row_count:,} | {len(t.columns)} | "
            f"{', '.join(f'`{p}`' for p in t.pk_candidates) or '-'} | "
            f"{' + '.join(f'`{c}`' for c in t.composite_pk_candidate) if t.composite_pk_candidate else '-'} | "
            f"{t.bad_rows} | {emb or '-'} |"
        )
    issues = [t for t in tables if t.embedded_segments or t.bad_rows]
    if issues:
        out += ["", "## ⚠️ Structural issues detected", ""]
        for t in issues:
            for s in t.embedded_segments:
                out.append(
                    f"- `{t.file}`: header of `{s['matches_file']}` found at physical line {s['line']} "
                    f"followed by {s['trailing_rows']} rows (`{','.join(s['header'])}`). "
                    f"Only the first {t.row_count:,} rows were profiled; loaders must stop at line {s['line'] - 1}."
                )
            if t.bad_rows:
                out.append(f"- `{t.file}`: {t.bad_rows} rows with wrong column count were skipped.")
    for t in tables:
        out += [
            "",
            f"## `{t.file}` → `{t.table}`",
            "",
            f"Rows: **{t.row_count:,}** · encoding `{t.encoding}` · delimiter `{t.delimiter!r}`",
            "",
            "| # | Column | Inferred | Postgres | Spark | Nulls | Distinct | Min | Max | Samples / Domain |",
            "|---:|---|---|---|---|---:|---:|---|---|---|",
        ]
        for c in t.columns:
            dom = c["low_cardinality_values"] or c["samples"]
            out.append(
                f"| {c['position']} | `{c['name']}`{' 🔑' if c['is_unique'] else ''} | {c['inferred_type']} | "
                f"`{c['postgres_type']}` | `{c['spark_type']}` | {c['nulls']} | "
                f"{c['distinct_count'] if c['distinct_count'] is not None else '>cap'} | "
                f"{c['min']} | {c['max']} | {', '.join(str(v) for v in dom)} |"
            )
        if t.fk_candidates:
            out += ["", "**FK candidates:**", ""]
            for fk in t.fk_candidates:
                status = (
                    "✅ 0 orphans"
                    if fk["orphan_distinct_values"] == 0
                    else (
                        f"⚠️ {fk['orphan_distinct_values']} orphan values e.g. {fk['orphan_examples']}"
                    )
                )
                out.append(f"- `{fk['column']}` → `{fk['references']}` ({status})")
    out.append("")
    return "\n".join(out)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--raw-dir", type=Path, default=DEFAULT_RAW_DIR)
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    parser.add_argument("--quiet", action="store_true", help="Do not print the report to stdout")
    parser.add_argument(
        "--strict", action="store_true", help="Exit with code 2 if structural issues are found"
    )
    args = parser.parse_args(argv)

    raw_dir: Path = args.raw_dir.resolve()
    files = sorted(raw_dir.glob("*.csv"))
    if not files:
        print(f"[inspect] No CSV files found in {raw_dir}", file=sys.stderr)
        return 1

    known_headers = {read_header(f): f.name for f in files}
    tables: list[TableProfile] = []
    id_values: dict[str, dict[str, set[str]]] = {}
    for f in files:
        print(f"[inspect] profiling {f.name} ...", file=sys.stderr)
        table, ids = profile_csv(f, known_headers)
        tables.append(table)
        id_values[table.table] = ids
    detect_fks(tables, id_values)

    out_dir: Path = args.out_dir.resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    md = render_markdown(tables, raw_dir)
    (out_dir / "kaggle_schema_report.md").write_text(md, encoding="utf-8")
    (out_dir / "kaggle_schema_report.json").write_text(
        json.dumps([asdict(t) for t in tables], indent=2, ensure_ascii=False), encoding="utf-8"
    )
    if not args.quiet:
        sys.stdout.reconfigure(encoding="utf-8")
        print(md)
    print(f"[inspect] reports written to {out_dir}", file=sys.stderr)
    issues = sum(len(t.embedded_segments) + (1 if t.bad_rows else 0) for t in tables)
    if issues:
        print(f"[inspect] WARNING: {issues} structural issue(s) found, see report", file=sys.stderr)
        if args.strict:
            return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
