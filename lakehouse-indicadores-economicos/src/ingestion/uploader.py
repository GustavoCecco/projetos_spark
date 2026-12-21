"""Upload idempotente de payloads JSON brutos para o Unity Catalog Volume (ou dry-run local)."""

from __future__ import annotations

import argparse
import io
import json
import logging
import os
import re
from collections.abc import Iterable, Sequence
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from databricks.sdk import WorkspaceClient

from src.ingestion.awesomeapi_client import DEFAULT_CURRENCY_PAIRS, AwesomeApiClient
from src.ingestion.bcb_client import DEFAULT_BCB_SERIES, BcbSgsClient

logger = logging.getLogger(__name__)

_SAFE_SEGMENT_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")


def _validate_path_segment(value: str, field_name: str) -> str:
    """Valida segmentos de caminho para evitar path traversal ou valores vazios."""
    cleaned = value.strip()
    if not cleaned or ".." in cleaned or not _SAFE_SEGMENT_PATTERN.match(cleaned):
        raise ValueError(f"Segmento invalido para {field_name}: {value!r}")
    return cleaned


def _normalize_execution_date(execution_date: date | str) -> str:
    """Padroniza a data de execucao para o formato ISO YYYY-MM-DD."""
    if isinstance(execution_date, date):
        return execution_date.isoformat()
    parsed = date.fromisoformat(execution_date)
    return parsed.isoformat()


def build_landing_path(
    catalog: str,
    source: str,
    entity: str,
    execution_date: date | str,
) -> str:
    """Monta o caminho deterministico no Volume de Landing do Unity Catalog."""
    safe_catalog = _validate_path_segment(catalog, "catalog")
    safe_source = _validate_path_segment(source, "source")
    safe_entity = _validate_path_segment(entity, "entity")
    dt_str = _normalize_execution_date(execution_date)
    return (
        f"/Volumes/{safe_catalog}/landing/raw_files/"
        f"{safe_source}/{safe_entity}/dt={dt_str}/payload.json"
    )


def serialize_payload(payload: list[dict[str, Any]] | dict[str, Any]) -> bytes:
    """Serializa o payload bruto em JSON UTF-8 preservando acentuacao."""
    return json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")


class LandingUploader:
    """Responsavel por persistir payloads JSON na camada Landing de forma idempotente."""

    def __init__(
        self,
        catalog: str,
        dry_run: bool = False,
        local_output_dir: Path | str = Path("data/landing"),
        workspace_client: WorkspaceClient | None = None,
    ) -> None:
        self._catalog = _validate_path_segment(catalog, "catalog")
        self._dry_run = dry_run
        self._local_output_dir = Path(local_output_dir)
        self._workspace_client = workspace_client

    def _get_workspace_client(self) -> WorkspaceClient:
        """Instancia WorkspaceClient sob demanda usando DATABRICKS_HOST e DATABRICKS_TOKEN."""
        if self._workspace_client is None:
            self._workspace_client = WorkspaceClient()
        return self._workspace_client

    def upload_json(
        self,
        source: str,
        entity: str,
        execution_date: date | str,
        payload: list[dict[str, Any]] | dict[str, Any],
    ) -> str:
        """Grava o JSON bruto localmente (dry-run) ou no Volume do Databricks com overwrite=True."""
        safe_source = _validate_path_segment(source, "source")
        safe_entity = _validate_path_segment(entity, "entity")
        dt_str = _normalize_execution_date(execution_date)
        payload_bytes = serialize_payload(payload)
        record_count = len(payload) if isinstance(payload, list) else 1

        if self._dry_run:
            local_path = (
                self._local_output_dir / safe_source / safe_entity / f"dt={dt_str}" / "payload.json"
            )
            local_path.parent.mkdir(parents=True, exist_ok=True)
            local_path.write_bytes(payload_bytes)
            logger.info(
                "Dry-run gravado localmente | source=%s | entity=%s | dt=%s "
                "| registros=%s | bytes=%s | destino=%s",
                safe_source,
                safe_entity,
                dt_str,
                record_count,
                len(payload_bytes),
                local_path,
            )
            return str(local_path)

        volume_path = build_landing_path(
            catalog=self._catalog,
            source=safe_source,
            entity=safe_entity,
            execution_date=dt_str,
        )
        client = self._get_workspace_client()
        client.files.upload(
            file_path=volume_path,
            contents=io.BytesIO(payload_bytes),
            overwrite=True,
        )
        logger.info(
            "Upload concluido no Unity Catalog Volume | source=%s | entity=%s | dt=%s "
            "| registros=%s | bytes=%s | destino=%s",
            safe_source,
            safe_entity,
            dt_str,
            record_count,
            len(payload_bytes),
            volume_path,
        )
        return volume_path


def ingest_bcb(
    uploader: LandingUploader,
    execution_date: date,
    start_date: date,
    end_date: date,
    client: BcbSgsClient | None = None,
    series_codes: Iterable[int] = DEFAULT_BCB_SERIES.keys(),
) -> dict[str, str]:
    """Extrai as series configuradas do BCB SGS e envia os JSONs brutos para a Landing."""
    bcb_client = client or BcbSgsClient()
    all_series = bcb_client.fetch_all_series(
        start_date=start_date,
        end_date=end_date,
        series_codes=series_codes,
    )
    uploaded: dict[str, str] = {}
    for series_code, records in all_series.items():
        entity = f"serie_{series_code}"
        uploaded[entity] = uploader.upload_json(
            source="bcb",
            entity=entity,
            execution_date=execution_date,
            payload=records,
        )
    return uploaded


def ingest_awesomeapi(
    uploader: LandingUploader,
    execution_date: date,
    days: int = 30,
    start_date: date | None = None,
    end_date: date | None = None,
    client: AwesomeApiClient | None = None,
    pairs: Iterable[str] = DEFAULT_CURRENCY_PAIRS,
) -> dict[str, str]:
    """Extrai cotacoes diarias da AwesomeAPI e envia os JSONs brutos para a Landing."""
    awesome_client = client or AwesomeApiClient()
    all_quotes = awesome_client.fetch_all_pairs(
        days=days,
        pairs=pairs,
        start_date=start_date,
        end_date=end_date,
    )
    uploaded: dict[str, str] = {}
    for pair, records in all_quotes.items():
        uploaded[pair] = uploader.upload_json(
            source="awesomeapi",
            entity=pair,
            execution_date=execution_date,
            payload=records,
        )
    return uploaded


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    """Interpreta os argumentos da CLI local de ingestao."""
    parser = argparse.ArgumentParser(
        description="Extrai indicadores do BCB e cotacoes da AwesomeAPI para o Volume Landing."
    )
    parser.add_argument(
        "--catalog",
        default=os.getenv("DATABRICKS_CATALOG", "workspace"),
        help="Catalogo no Unity Catalog (padrao: DATABRICKS_CATALOG ou 'workspace').",
    )
    parser.add_argument(
        "--execution-date",
        default=date.today().isoformat(),
        help="Data logica da execucao no formato YYYY-MM-DD (padrao: hoje).",
    )
    parser.add_argument(
        "--days",
        type=int,
        default=30,
        help="Janela retroativa em dias quando --start-date nao e informado (padrao: 30).",
    )
    parser.add_argument(
        "--start-date",
        default=None,
        help="Data inicial explicita para backfill no formato YYYY-MM-DD.",
    )
    parser.add_argument(
        "--end-date",
        default=None,
        help="Data final explicita para backfill no formato YYYY-MM-DD (padrao: execution-date).",
    )
    parser.add_argument(
        "--sources",
        nargs="+",
        choices=["bcb", "awesomeapi"],
        default=["bcb", "awesomeapi"],
        help="Fontes a ingerir (padrao: bcb awesomeapi).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Grava os arquivos JSON localmente em vez de enviar ao Databricks.",
    )
    parser.add_argument(
        "--local-dir",
        default="data/landing",
        help="Diretorio raiz para gravacao em modo --dry-run (padrao: data/landing).",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """Ponto de entrada CLI para ingestao manual ou backfill local."""
    log_level = os.getenv("LOG_LEVEL", "INFO").upper()
    logging.basicConfig(
        level=getattr(logging, log_level, logging.INFO),
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )

    args = _parse_args(argv)
    execution_date = date.fromisoformat(args.execution_date)
    end_date = date.fromisoformat(args.end_date) if args.end_date else execution_date
    start_date = (
        date.fromisoformat(args.start_date)
        if args.start_date
        else end_date - timedelta(days=max(args.days - 1, 0))
    )

    uploader = LandingUploader(
        catalog=args.catalog,
        dry_run=args.dry_run,
        local_output_dir=Path(args.local_dir),
    )

    total_files = 0
    if "bcb" in args.sources:
        bcb_files = ingest_bcb(
            uploader=uploader,
            execution_date=execution_date,
            start_date=start_date,
            end_date=end_date,
        )
        total_files += len(bcb_files)

    if "awesomeapi" in args.sources:
        awesome_days = min(max((end_date - start_date).days + 1, 1), 360)
        awesome_files = ingest_awesomeapi(
            uploader=uploader,
            execution_date=execution_date,
            days=awesome_days,
            start_date=start_date if args.start_date else None,
            end_date=end_date if args.end_date else None,
        )
        total_files += len(awesome_files)

    logger.info(
        "Ingestao finalizada com sucesso | catalog=%s | dt=%s | arquivos=%s | dry_run=%s",
        args.catalog,
        execution_date.isoformat(),
        total_files,
        args.dry_run,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
