"""Cliente resiliente para a API SGS (Series Temporais) do Banco Central do Brasil."""

from __future__ import annotations

import logging
from collections.abc import Iterable
from datetime import date, timedelta
from typing import Any

import requests
from tenacity import Retrying, retry_if_exception, stop_after_attempt, wait_exponential

logger = logging.getLogger(__name__)

BCB_SGS_BASE_URL = "https://api.bcb.gov.br/dados/serie/bcdata.sgs.{series_code}/dados"
DEFAULT_BCB_SERIES: dict[int, str] = {
    1: "ptax_venda",
    11: "selic_diaria",
    433: "ipca_mensal",
}
MAX_WINDOW_YEARS = 5
DEFAULT_TIMEOUT_SECONDS = 30.0
RETRYABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})


def _is_retryable_exception(exc: BaseException) -> bool:
    """Identifica falhas transitorias elegiveis para retry com backoff."""
    if isinstance(exc, (requests.Timeout, requests.ConnectionError)):
        return True
    if isinstance(exc, requests.HTTPError) and exc.response is not None:
        return exc.response.status_code in RETRYABLE_STATUS_CODES
    return False


def _add_years(base_date: date, years: int) -> date:
    """Soma anos calendario a uma data, tratando 29 de fevereiro com seguranca."""
    target_year = base_date.year + years
    try:
        return base_date.replace(year=target_year)
    except ValueError:
        return base_date.replace(year=target_year, day=28)


def split_date_range(
    start_date: date,
    end_date: date,
    max_years: int = MAX_WINDOW_YEARS,
) -> list[tuple[date, date]]:
    """Divide um intervalo de datas em blocos contiguos de no maximo `max_years` anos."""
    if start_date > end_date:
        raise ValueError(
            f"start_date ({start_date.isoformat()}) nao pode ser maior que "
            f"end_date ({end_date.isoformat()})."
        )
    if max_years < 1:
        raise ValueError("max_years deve ser maior ou igual a 1.")

    windows: list[tuple[date, date]] = []
    current_start = start_date

    while current_start <= end_date:
        window_limit = _add_years(current_start, max_years) - timedelta(days=1)
        current_end = min(window_limit, end_date)
        windows.append((current_start, current_end))
        current_start = current_end + timedelta(days=1)

    return windows


class BcbSgsClient:
    """Cliente HTTP resiliente para consulta de series temporais do BCB SGS."""

    def __init__(
        self,
        session: requests.Session | None = None,
        timeout: float = DEFAULT_TIMEOUT_SECONDS,
        max_attempts: int = 3,
        backoff_min_seconds: float = 1.0,
        backoff_max_seconds: float = 10.0,
        max_window_years: int = MAX_WINDOW_YEARS,
    ) -> None:
        self._session = session or requests.Session()
        self._timeout = timeout
        self._max_attempts = max_attempts
        self._backoff_min_seconds = backoff_min_seconds
        self._backoff_max_seconds = backoff_max_seconds
        self._max_window_years = max_window_years

    def _fetch_chunk(
        self,
        series_code: int,
        start_date: date,
        end_date: date,
    ) -> list[dict[str, Any]]:
        """Executa uma requisicao para uma janela temporal da serie com retry/backoff."""
        url = BCB_SGS_BASE_URL.format(series_code=series_code)
        params = {
            "formato": "json",
            "dataInicial": start_date.strftime("%d/%m/%Y"),
            "dataFinal": end_date.strftime("%d/%m/%Y"),
        }
        headers = {
            "Accept": "application/json",
            "User-Agent": "lakehouse-indicadores-economicos/0.1",
        }

        retrying = Retrying(
            stop=stop_after_attempt(self._max_attempts),
            wait=wait_exponential(
                multiplier=self._backoff_min_seconds,
                min=self._backoff_min_seconds,
                max=self._backoff_max_seconds,
            ),
            retry=retry_if_exception(_is_retryable_exception),
            reraise=True,
        )

        for attempt in retrying:
            with attempt:
                attempt_num = attempt.retry_state.attempt_number
                logger.info(
                    "Consultando BCB SGS | serie=%s | inicio=%s | fim=%s | tentativa=%s/%s",
                    series_code,
                    start_date.isoformat(),
                    end_date.isoformat(),
                    attempt_num,
                    self._max_attempts,
                )
                response = self._session.get(
                    url,
                    params=params,
                    headers=headers,
                    timeout=self._timeout,
                )
                response.raise_for_status()

                if response.status_code == 204 or not response.text.strip():
                    logger.warning(
                        "Resposta vazia da API BCB SGS | serie=%s | inicio=%s | fim=%s",
                        series_code,
                        start_date.isoformat(),
                        end_date.isoformat(),
                    )
                    return []

                try:
                    payload = response.json()
                except ValueError as exc:
                    raise ValueError(
                        f"Resposta JSON invalida da API BCB SGS para serie {series_code}."
                    ) from exc

                if not isinstance(payload, list):
                    raise ValueError(
                        f"Payload inesperado da API BCB SGS para serie {series_code}: "
                        f"esperado list, recebido {type(payload).__name__}."
                    )

                if not payload:
                    logger.warning(
                        "Nenhum registro retornado pela API BCB SGS "
                        "| serie=%s | inicio=%s | fim=%s",
                        series_code,
                        start_date.isoformat(),
                        end_date.isoformat(),
                    )
                    return []

                return payload

        return []  # pragma: no cover

    def fetch_series(
        self,
        series_code: int,
        start_date: date,
        end_date: date,
    ) -> list[dict[str, Any]]:
        """Consulta uma serie do BCB fatiando automaticamente janelas maiores que 5 anos."""
        windows = split_date_range(
            start_date=start_date,
            end_date=end_date,
            max_years=self._max_window_years,
        )
        records: list[dict[str, Any]] = []

        for window_start, window_end in windows:
            chunk = self._fetch_chunk(
                series_code=series_code,
                start_date=window_start,
                end_date=window_end,
            )
            records.extend(chunk)

        logger.info(
            "Extracao BCB SGS concluida | serie=%s | janelas=%s | registros=%s",
            series_code,
            len(windows),
            len(records),
        )
        return records

    def fetch_all_series(
        self,
        start_date: date,
        end_date: date,
        series_codes: Iterable[int] = DEFAULT_BCB_SERIES.keys(),
    ) -> dict[int, list[dict[str, Any]]]:
        """Consulta multiplas series do BCB para o mesmo intervalo de datas."""
        results: dict[int, list[dict[str, Any]]] = {}
        for series_code in series_codes:
            results[series_code] = self.fetch_series(
                series_code=series_code,
                start_date=start_date,
                end_date=end_date,
            )
        return results
