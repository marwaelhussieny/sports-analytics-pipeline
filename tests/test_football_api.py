"""
Unit tests for football-data.org ingestion. No live network calls —
mocks requests.get to test retry/rate-limit handling in isolation.
"""

from unittest.mock import patch, MagicMock

import pytest

from src.ingestion.football_api import _get, MAX_RETRIES


@patch("src.ingestion.football_api.API_KEY", "fake-key-for-testing")
@patch("src.ingestion.football_api.requests.get")
def test_get_success(mock_get):
    mock_response = MagicMock()
    mock_response.status_code = 200
    mock_response.json.return_value = {"teams": [{"id": 1, "name": "Test FC"}]}
    mock_response.raise_for_status = MagicMock()
    mock_get.return_value = mock_response

    result = _get("/competitions/PL/teams")

    assert result["teams"][0]["name"] == "Test FC"


@patch("src.ingestion.football_api.API_KEY", "fake-key-for-testing")
@patch("src.ingestion.football_api.time.sleep", return_value=None)
@patch("src.ingestion.football_api.requests.get")
def test_get_retries_on_rate_limit(mock_get, mock_sleep):
    rate_limited = MagicMock()
    rate_limited.status_code = 429

    success = MagicMock()
    success.status_code = 200
    success.json.return_value = {"teams": []}
    success.raise_for_status = MagicMock()

    mock_get.side_effect = [rate_limited, success]

    result = _get("/competitions/PL/teams")

    assert result == {"teams": []}
    assert mock_get.call_count == 2


def test_get_raises_without_api_key():
    with patch("src.ingestion.football_api.API_KEY", ""):
        with pytest.raises(RuntimeError, match="FOOTBALL_DATA_API_KEY not set"):
            _get("/competitions/PL/teams")
