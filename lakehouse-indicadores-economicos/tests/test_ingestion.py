"""Testes unitarios de ingestao com mocks HTTP e mock do Databricks SDK (sem acesso a rede)."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
import requests

from src.ingestion.awesomeapi_client import AwesomeApiClient
from src.ingestion.bcb_client import BcbSgsClient, split_date_range
from src.ingestion.uploader import (
    LandingUploader,
    build_landing_path,
    ingest_awesomeapi,
    ingest_bcb,
)


def _mock_response(
    status_code: int = 200,
    json_data: Any = None,
    text: str | None = None,
) -> MagicMock:
    """Cria um objeto semelhante a requests.Response para testes deterministas."""
    response = MagicMock(spec=requests.Response)
    response.status_code = status_code

    if text is not None:
        response.text = text
    elif json_data is not None:
        response.text = json.dumps(json_data)
    else:
        response.text = ""

    if json_data is not None:
        response.json.return_value = json_data
    else:
        response.json.side_effect = ValueError("No JSON content")

    if status_code >= 400:
        http_error = requests.HTTPError(f"HTTP {status_code}", response=response)
        response.raise_for_status.side_effect = http_error
    else:
        response.raise_for_status.return_value = None

    return response


# ---------------------------------------------------------------------------
# Testes: BcbSgsClient e fatiamento de janelas
# ---------------------------------------------------------------------------


def test_split_date_range_single_window() -> None:
    windows = split_date_range(date(2025, 1, 1), date(2025, 1, 30), max_years=5)
    assert windows == [(date(2025, 1, 1), date(2025, 1, 30))]


def test_split_date_range_long_backfill_contiguous() -> None:
    windows = split_date_range(date(2015, 1, 1), date(2026, 6, 15), max_years=5)
    assert windows == [
        (date(2015, 1, 1), date(2019, 12, 31)),
        (date(2020, 1, 1), date(2024, 12, 31)),
        (date(2025, 1, 1), date(2026, 6, 15)),
    ]


def test_split_date_range_handles_leap_day() -> None:
    windows = split_date_range(date(2020, 2, 29), date(2026, 3, 1), max_years=5)
    assert windows == [
        (date(2020, 2, 29), date(2025, 2, 27)),
        (date(2025, 2, 28), date(2026, 3, 1)),
    ]


def test_split_date_range_invalid_order_raises() -> None:
    with pytest.raises(ValueError, match="start_date"):
        split_date_range(date(2025, 2, 1), date(2025, 1, 1))


def test_bcb_fetch_series_success() -> None:
    payload = [
        {"data": "02/01/2025", "valor": "6.1923"},
        {"data": "03/01/2025", "valor": "6.1540"},
    ]
    session = MagicMock(spec=requests.Session)
    session.get.return_value = _mock_response(status_code=200, json_data=payload)

    client = BcbSgsClient(session=session, backoff_min_seconds=0.0, backoff_max_seconds=0.0)
    result = client.fetch_series(1, date(2025, 1, 1), date(2025, 1, 5))

    assert result == payload
    session.get.assert_called_once()
    call_args = session.get.call_args
    assert "bcdata.sgs.1/dados" in call_args.args[0]
    assert call_args.kwargs["params"] == {
        "formato": "json",
        "dataInicial": "01/01/2025",
        "dataFinal": "05/01/2025",
    }
    assert call_args.kwargs["timeout"] == 30.0


def test_bcb_fetch_series_splits_long_window_and_concatenates() -> None:
    session = MagicMock(spec=requests.Session)
    session.get.side_effect = [
        _mock_response(json_data=[{"data": "02/01/2018", "valor": "3.26"}]),
        _mock_response(json_data=[{"data": "02/01/2024", "valor": "4.89"}]),
    ]

    client = BcbSgsClient(session=session, backoff_min_seconds=0.0, backoff_max_seconds=0.0)
    result = client.fetch_series(1, date(2018, 1, 1), date(2024, 1, 10))

    assert len(result) == 2
    assert session.get.call_count == 2


def test_bcb_fetch_series_retries_on_timeout_then_succeeds() -> None:
    session = MagicMock(spec=requests.Session)
    session.get.side_effect = [
        requests.Timeout("read timed out"),
        requests.Timeout("read timed out"),
        _mock_response(json_data=[{"data": "02/01/2025", "valor": "0.045513"}]),
    ]

    client = BcbSgsClient(
        session=session,
        max_attempts=3,
        backoff_min_seconds=0.0,
        backoff_max_seconds=0.0,
    )
    result = client.fetch_series(11, date(2025, 1, 1), date(2025, 1, 5))

    assert len(result) == 1
    assert session.get.call_count == 3


def test_bcb_fetch_series_raises_after_exhausting_retries() -> None:
    session = MagicMock(spec=requests.Session)
    session.get.side_effect = requests.Timeout("persistent timeout")

    client = BcbSgsClient(
        session=session,
        max_attempts=3,
        backoff_min_seconds=0.0,
        backoff_max_seconds=0.0,
    )
    with pytest.raises(requests.Timeout):
        client.fetch_series(433, date(2025, 1, 1), date(2025, 1, 31))

    assert session.get.call_count == 3


def test_bcb_fetch_series_does_not_retry_on_client_error_400() -> None:
    session = MagicMock(spec=requests.Session)
    session.get.return_value = _mock_response(status_code=400, text="Bad Request")

    client = BcbSgsClient(
        session=session,
        max_attempts=3,
        backoff_min_seconds=0.0,
        backoff_max_seconds=0.0,
    )
    with pytest.raises(requests.HTTPError):
        client.fetch_series(1, date(2025, 1, 1), date(2025, 1, 5))

    assert session.get.call_count == 1


@pytest.mark.parametrize(
    "response",
    [
        _mock_response(status_code=200, json_data=[]),
        _mock_response(status_code=200, text=""),
        _mock_response(status_code=204, text=""),
    ],
)
def test_bcb_fetch_series_handles_empty_response(response: MagicMock) -> None:
    session = MagicMock(spec=requests.Session)
    session.get.return_value = response

    client = BcbSgsClient(session=session, backoff_min_seconds=0.0, backoff_max_seconds=0.0)
    assert client.fetch_series(433, date(2025, 1, 1), date(2025, 1, 5)) == []


def test_bcb_fetch_series_invalid_payload_type_raises() -> None:
    session = MagicMock(spec=requests.Session)
    session.get.return_value = _mock_response(status_code=200, json_data={"error": "invalid"})

    client = BcbSgsClient(session=session, backoff_min_seconds=0.0, backoff_max_seconds=0.0)
    with pytest.raises(ValueError, match="Payload inesperado"):
        client.fetch_series(1, date(2025, 1, 1), date(2025, 1, 5))


# ---------------------------------------------------------------------------
# Testes: AwesomeApiClient
# ---------------------------------------------------------------------------


def test_awesomeapi_fetch_daily_quotes_success() -> None:
    payload = [
        {
            "code": "USD",
            "codein": "BRL",
            "bid": "5.8210",
            "ask": "5.8230",
            "high": "5.8500",
            "low": "5.7900",
            "timestamp": "1735862400",
        }
    ]
    session = MagicMock(spec=requests.Session)
    session.get.return_value = _mock_response(status_code=200, json_data=payload)

    client = AwesomeApiClient(session=session, backoff_min_seconds=0.0, backoff_max_seconds=0.0)
    result = client.fetch_daily_quotes("usd-brl", days=30)

    assert result == payload
    session.get.assert_called_once()
    assert session.get.call_args.args[0].endswith("/json/daily/USD-BRL/30")


def test_awesomeapi_retries_on_rate_limit_and_timeout() -> None:
    session = MagicMock(spec=requests.Session)
    session.get.side_effect = [
        _mock_response(status_code=429, text="Too Many Requests"),
        requests.Timeout("timeout"),
        _mock_response(
            status_code=200,
            json_data=[{"bid": "6.10", "ask": "6.12", "timestamp": "1735862400"}],
        ),
    ]

    client = AwesomeApiClient(
        session=session,
        max_attempts=3,
        backoff_min_seconds=0.0,
        backoff_max_seconds=0.0,
    )
    result = client.fetch_daily_quotes("EUR-BRL", days=7)

    assert len(result) == 1
    assert session.get.call_count == 3


def test_awesomeapi_does_not_retry_on_404() -> None:
    session = MagicMock(spec=requests.Session)
    session.get.return_value = _mock_response(status_code=404, text="Not Found")

    client = AwesomeApiClient(
        session=session,
        max_attempts=3,
        backoff_min_seconds=0.0,
        backoff_max_seconds=0.0,
    )
    with pytest.raises(requests.HTTPError):
        client.fetch_daily_quotes("XXX-BRL", days=5)

    assert session.get.call_count == 1


@pytest.mark.parametrize(
    "response",
    [
        _mock_response(status_code=200, json_data=[]),
        _mock_response(status_code=200, text="   "),
    ],
)
def test_awesomeapi_handles_empty_response(response: MagicMock) -> None:
    session = MagicMock(spec=requests.Session)
    session.get.return_value = response

    client = AwesomeApiClient(session=session, backoff_min_seconds=0.0, backoff_max_seconds=0.0)
    assert client.fetch_daily_quotes("BTC-BRL", days=5) == []


def test_awesomeapi_validates_days_bounds() -> None:
    client = AwesomeApiClient(session=MagicMock(spec=requests.Session))
    with pytest.raises(ValueError, match="days"):
        client.fetch_daily_quotes("USD-BRL", days=0)
    with pytest.raises(ValueError, match="days"):
        client.fetch_daily_quotes("USD-BRL", days=400)


# ---------------------------------------------------------------------------
# Testes: LandingUploader e funcoes de ingestao
# ---------------------------------------------------------------------------


def test_build_landing_path_matches_spec() -> None:
    path = build_landing_path(
        catalog="economic_lakehouse",
        source="bcb",
        entity="serie_1",
        execution_date=date(2025, 1, 15),
    )
    expected = (
        "/Volumes/economic_lakehouse/landing/raw_files/bcb/serie_1/dt=2025-01-15/payload.json"
    )
    assert path == expected


def test_build_landing_path_rejects_traversal() -> None:
    with pytest.raises(ValueError, match="Segmento invalido"):
        build_landing_path("workspace", "../evil", "serie_1", "2025-01-15")


def test_uploader_dry_run_writes_and_overwrites_idempotently(tmp_path: Path) -> None:
    uploader = LandingUploader(
        catalog="economic_lakehouse",
        dry_run=True,
        local_output_dir=tmp_path,
    )

    first_payload = [{"data": "02/01/2025", "valor": "6.10"}]
    second_payload = [{"data": "02/01/2025", "valor": "6.12"}]

    dest_1 = uploader.upload_json("bcb", "serie_1", date(2025, 1, 15), first_payload)
    dest_2 = uploader.upload_json("bcb", "serie_1", date(2025, 1, 15), second_payload)

    assert dest_1 == dest_2
    saved = json.loads(Path(dest_2).read_text(encoding="utf-8"))
    assert saved == second_payload


def test_uploader_databricks_uploads_with_overwrite_true() -> None:
    mock_ws = MagicMock()
    uploader = LandingUploader(
        catalog="economic_lakehouse",
        dry_run=False,
        workspace_client=mock_ws,
    )
    payload = [{"bid": "5.80", "ask": "5.82", "timestamp": "1735862400"}]

    result_path = uploader.upload_json("awesomeapi", "USD-BRL", date(2025, 1, 15), payload)

    expected_path = (
        "/Volumes/economic_lakehouse/landing/raw_files/"
        "awesomeapi/USD-BRL/dt=2025-01-15/payload.json"
    )
    assert result_path == expected_path
    mock_ws.files.upload.assert_called_once()
    call_kwargs = mock_ws.files.upload.call_args.kwargs
    assert call_kwargs["file_path"] == expected_path
    assert call_kwargs["overwrite"] is True
    uploaded_json = json.loads(call_kwargs["contents"].read().decode("utf-8"))
    assert uploaded_json == payload


def test_ingest_bcb_and_awesomeapi_end_to_end_with_mocks(tmp_path: Path) -> None:
    bcb_session = MagicMock(spec=requests.Session)
    bcb_session.get.return_value = _mock_response(
        json_data=[{"data": "02/01/2025", "valor": "5.90"}]
    )
    awesome_session = MagicMock(spec=requests.Session)
    awesome_session.get.return_value = _mock_response(
        json_data=[{"bid": "5.91", "ask": "5.93", "timestamp": "1735862400"}]
    )

    uploader = LandingUploader(
        catalog="economic_lakehouse",
        dry_run=True,
        local_output_dir=tmp_path,
    )
    bcb_client = BcbSgsClient(session=bcb_session, backoff_min_seconds=0.0, backoff_max_seconds=0.0)
    awesome_client = AwesomeApiClient(
        session=awesome_session,
        backoff_min_seconds=0.0,
        backoff_max_seconds=0.0,
    )

    bcb_files = ingest_bcb(
        uploader=uploader,
        execution_date=date(2025, 1, 15),
        start_date=date(2025, 1, 1),
        end_date=date(2025, 1, 15),
        client=bcb_client,
    )
    awesome_files = ingest_awesomeapi(
        uploader=uploader,
        execution_date=date(2025, 1, 15),
        days=15,
        client=awesome_client,
    )

    assert set(bcb_files.keys()) == {"serie_1", "serie_11", "serie_433"}
    assert set(awesome_files.keys()) == {"USD-BRL", "EUR-BRL", "BTC-BRL"}
    for file_path in [*bcb_files.values(), *awesome_files.values()]:
        assert Path(file_path).exists()
