"""Unit tests for BGGAPIClient construction. No network."""

import pytest

from src.api_client.client import BGGAPIClient


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("abc123", "abc123"),
        ("abc123\n", "abc123"),  # trailing newline from a pasted secret
        ("abc123\r\n", "abc123"),
        ("  abc123  ", "abc123"),
        ("", None),
        ("   \n", None),  # whitespace-only is the same as unset
    ],
)
def test_api_token_is_normalized(monkeypatch, raw, expected):
    """A newline in the token makes http.client reject the Authorization header."""
    monkeypatch.setenv("BGG_API_TOKEN", raw)

    client = BGGAPIClient(log_requests=False)

    assert client.api_token == expected


def test_api_token_missing(monkeypatch):
    monkeypatch.delenv("BGG_API_TOKEN", raising=False)

    client = BGGAPIClient(log_requests=False)

    assert client.api_token is None


def test_throttle_delay_defaults_to_class_constant():
    client = BGGAPIClient(log_requests=False)

    assert client.throttle_delay == BGGAPIClient.THROTTLE_DELAY


def test_throttle_delay_override():
    client = BGGAPIClient(throttle_delay=2.0, log_requests=False)

    assert client.throttle_delay == 2.0


class _Response:
    def __init__(self, status_code=200, text="<items><item id='1' rank='1'/></items>"):
        self.status_code = status_code
        self.text = text


def _client_with(monkeypatch, response=None):
    monkeypatch.setenv("BGG_API_TOKEN", "tok")
    client = BGGAPIClient(throttle_delay=0, log_requests=False)
    calls, logs = [], []

    def get(url, params=None, headers=None):
        calls.append((url, params, headers))
        return response or _Response()

    monkeypatch.setattr(client.session, "get", get)
    monkeypatch.setattr(client, "_log_request", lambda **kw: logs.append(kw))
    return client, calls, logs


def test_get_hot_requests_the_board_game_hot_list(monkeypatch):
    client, calls, logs = _client_with(monkeypatch)

    data = client.get_hot()

    assert data == {"items": {"item": {"@id": "1", "@rank": "1"}}}
    ((url, params, headers),) = calls
    assert url == "https://boardgamegeek.com/xmlapi2/hot"
    assert params == {"type": "boardgame"}
    assert headers == {"Authorization": "Bearer tok"}
    ((log,),) = [[entry] for entry in logs]
    assert log["url"] == "https://boardgamegeek.com/xmlapi2/hot"
    assert log["success"] is True


def test_get_hot_returns_none_on_error(monkeypatch):
    client, _, logs = _client_with(monkeypatch, _Response(status_code=401, text="no"))

    assert client.get_hot() is None
    assert logs[-1]["success"] is False


def test_get_thing_still_logs_the_thing_url(monkeypatch):
    client, calls, logs = _client_with(monkeypatch)

    client.get_thing([1, 2])

    ((url, params, _),) = calls
    assert url == "https://boardgamegeek.com/xmlapi2/thing"
    assert params == {"id": "1,2", "stats": 1, "type": "boardgame"}
    assert logs[-1]["url"] == "https://boardgamegeek.com/xmlapi2/thing"
    assert logs[-1]["game_ids"] == [1, 2]
