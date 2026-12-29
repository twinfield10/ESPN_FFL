"""``Scripts.http_timeout``: a server that goes quiet must not hang a job for ever."""

import socket
import time

import pytest
import requests

from Scripts import http_timeout


@pytest.fixture
def restore():
    original = requests.adapters.HTTPAdapter.send
    yield
    requests.adapters.HTTPAdapter.send = original


@pytest.fixture
def silent_server():
    """Accepts connections and never answers, as ESPN did on 2026-12-07."""
    with socket.create_server(("127.0.0.1", 0)) as s:
        yield f"http://127.0.0.1:{s.getsockname()[1]}/"


def test_a_call_without_a_timeout_gives_up(restore, silent_server):
    http_timeout.install((1, 0.2))
    start = time.monotonic()
    with pytest.raises(requests.exceptions.ReadTimeout):
        requests.get(silent_server)
    assert time.monotonic() - start < 5


def test_a_callers_own_timeout_wins_and_installing_twice_is_safe(restore, silent_server):
    http_timeout.install((1, 30))
    http_timeout.install((1, 30))
    start = time.monotonic()
    with pytest.raises(requests.exceptions.ReadTimeout):
        requests.get(silent_server, timeout=0.2)
    assert time.monotonic() - start < 5
