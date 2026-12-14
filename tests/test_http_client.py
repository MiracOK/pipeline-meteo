import pytest

from meteo.http_client import ApiError, get_json


class FakeResponse:
    def __init__(self, status_code, payload=None, headers=None):
        self.status_code = status_code
        self.payload = payload
        self.headers = headers or {}
        self.text = ""

    def json(self):
        return self.payload


class FakeSession:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = 0

    def get(self, url, params, timeout):
        self.calls += 1
        return self.responses.pop(0)


def call(session, max_retries=3):
    sleeps = []
    result = get_json("http://api", {}, timeout=1, max_retries=max_retries, session=session, sleep=sleeps.append)
    return result, sleeps


def test_retry_after_429():
    session = FakeSession(FakeResponse(429), FakeResponse(200, {"ok": True}))
    result, sleeps = call(session)
    assert result == {"ok": True}
    assert session.calls == 2
    assert len(sleeps) == 1


def test_retry_after_header_is_used():
    session = FakeSession(FakeResponse(429, headers={"Retry-After": "7"}), FakeResponse(200, {}))
    _, sleeps = call(session)
    assert sleeps == [7.0]


def test_client_error_fails_immediately():
    session = FakeSession(FakeResponse(404))
    with pytest.raises(ApiError):
        call(session)
    assert session.calls == 1


def test_gives_up_after_max_retries():
    session = FakeSession(*[FakeResponse(503)] * 3)
    sleeps = []
    with pytest.raises(ApiError):
        get_json("http://api", {}, timeout=1, max_retries=2, session=session, sleep=sleeps.append)
    assert session.calls == 3
    assert len(sleeps) == 2
