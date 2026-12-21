"""Cliente resiliente para a AwesomeAPI (cotacoes de moedas e cripto)."""

from __future__ import annotations

import logging
from collections.abc import Iterable
from datetime import date
from typing import Any

import requests
from tenacity import Retrying, retry_if_exception, stop_after_attempt, wait_exponential

logger = logging.getLogger(__name__)

AWESOMEAPI_DAILY_URL = "https://economia.awesomeapi.com.br/json/daily/{pair}/{days}"
DEFAULT_CURRENCY_PAIRS: tuple[str, ...] = ("USD-BRL", "EUR-BRL", "BTC-BRL")
MAX_DAILY_RECORDS = 360
DEFAULT_TIMEOUT_SECONDS = 30.0
RETRYABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})


def _is_retryable_exception(exc: BaseException) -> bool:
    """Identifica falhas transitorias e rate limit elegiveis para backoff exponencial."""
    if isinstance(exc, (requests.Timeout, requests.ConnectionError)):
        return True
    if isinstance(exc, requests.HTTPError) and exc.response is not None:
        return exc.response.status_code in RETRYABLE_STATUS_CODES
    return False


class AwesomeApiClient:
    """Cliente HTTP resiliente para consulta de cotacoes diarias na AwesomeAPI."""

    def __init__(
        self,
        session: requests.Session | None = None,
        timeout: float = DEFAULT_TIMEOUT_SECONDS,
        max_attempts: int = 3,
        backoff_min_seconds: float = 1.0,
        backoff_max_seconds: float = 15.0,
    ) -> None:
        self._session = session or requests.Session()
        self._timeout = timeout
        self._max_attempts = max_attempts
        self._backoff_min_seconds = backoff_min_seconds
        self._backoff_max_seconds = backoff_max_seconds

    def fetch_daily_quotes(
        self,
        pair: str,
        days: int = 30,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> list[dict[str, Any]]:
        """Consulta o historico diario de cotacoes de um par na AwesomeAPI."""
        normalized_pair = pair.strip().upper()
        if not normalized_pair:
            raise ValueError("pair nao pode ser vazio.")
        if days < 1 or days > MAX_DAILY_RECORDS:
            raise ValueError(f"days deve estar entre 1 e {MAX_DAILY_RECORDS} (recebido: {days}).")
        if start_date and end_date and start_date > end_date:
            raise ValueError(
                f"start_date ({start_date.isoformat()}) nao pode ser maior que "
                f"end_date ({end_date.isoformat()})."
            )

        url = AWESOMEAPI_DAILY_URL.format(pair=normalized_pair, days=days)
        params: dict[str, str] = {}
        if start_date:
            params["start_date"] = start_date.strftime("%Y%m%d")
        if end_date:
            params["end_date"] = end_date.strftime("%Y%m%d")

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
                    "Consultando AwesomeAPI | par=%s | dias=%s | tentativa=%s/%s",
                    normalized_pair,
                    days,
                    attempt_num,
                    self._max_attempts,
                )
                response = self._session.get(
                    url,
                    params=params or None,
                    headers=headers,
                    timeout=self._timeout,
                )
                response.raise_for_status()

                if response.status_code == 204 or not response.text.strip():
                    logger.warning(
                        "Resposta vazia da AwesomeAPI | par=%s | dias=%s",
                        normalized_pair,
                        days,
                    )
                    return []

                try:
                    payload = response.json()
                except ValueError as exc:
                    raise ValueError(
                        f"Resposta JSON invalida da AwesomeAPI para par {normalized_pair}."
                    ) from exc

                if not isinstance(payload, list):
                    raise ValueError(
                        f"Payload inesperado da AwesomeAPI para par {normalized_pair}: "
                        f"esperado list, recebido {type(payload).__name__}."
                    )

                if not all(isinstance(item, dict) for item in payload):
                    raise ValueError(
                        f"Itens invalidos no payload da AwesomeAPI para par {normalized_pair}."
                    )

                if not payload:
                    logger.warning(
                        "Nenhuma cotacao retornada pela AwesomeAPI | par=%s | dias=%s",
                        normalized_pair,
                        days,
                    )
                    return []

                logger.info(
                    "Extracao AwesomeAPI concluida | par=%s | registros=%s",
                    normalized_pair,
                    len(payload),
                )
                return payload

        return []  # pragma: no cover

    def fetch_all_pairs(
        self,
        days: int = 30,
        pairs: Iterable[str] = DEFAULT_CURRENCY_PAIRS,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> dict[str, list[dict[str, Any]]]:
        """Consulta cotacoes diarias para multiplos pares de moedas/cripto."""
        results: dict[str, list[dict[str, Any]]] = {}
        for pair in pairs:
            normalized_pair = pair.strip().upper()
            results[normalized_pair] = self.fetch_daily_quotes(
                pair=normalized_pair,
                days=days,
                start_date=start_date,
                end_date=end_date,
            )
        return results
