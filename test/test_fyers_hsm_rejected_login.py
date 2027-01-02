"""A login that Fyers refuses is repeated with a growing delay, by one client only.

The socket opens before the login is judged. Counting the opening as success
started the delay again at 5 seconds after every refusal, and a connect that
failed left its client reconnecting in its own thread. Clients added up, and a
server wrote six million error lines in one day. No network is used here.
"""

import base64
import json
import struct
import threading
import time
import types

import pytest

from broker.fyers.streaming import fyers_adapter, fyers_hsm_websocket
from broker.fyers.streaming.fyers_adapter import FyersAdapter
from broker.fyers.streaming.fyers_hsm_websocket import FyersHSMWebSocket


def _token():
    def part(data):
        return base64.urlsafe_b64encode(json.dumps(data).encode()).decode().rstrip("=")

    return f"app:{part({})}.{part({'hsm_key': 'k', 'exp': int(time.time()) + 3600})}.sig"


def _login_answer(status):
    return bytes([0, 0, 1, 1, 1]) + struct.pack("!H", len(status)) + status


class _Server:
    """Stands in for the feed. Each connection takes the next answer, then the last one again."""

    def __init__(self, *answers):
        self.answers = list(answers)
        self.connections = 0

    def app(self, url, on_open, on_message, on_close, **kwargs):
        def run_forever(**options):
            self.connections += 1
            answer = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
            if answer is None:
                return  # no server reached
            on_open(ws)
            on_message(ws, _login_answer(answer))
            on_close(ws, None, None)

        ws = types.SimpleNamespace(
            run_forever=run_forever, send=lambda *a, **k: None, close=lambda: None
        )
        return ws


@pytest.fixture
def serve(monkeypatch):
    def use(*answers):
        server = _Server(*answers)
        monkeypatch.setattr(fyers_hsm_websocket.websocket, "WebSocketApp", server.app)
        return server

    return use


def _run_and_record_delays(client, rounds):
    """Run the reconnect loop without waiting, and stop it after ``rounds`` waits."""
    delays = []

    def wait(delay):
        delays.append(delay)
        if len(delays) == rounds:
            client.running = False

    client._reconnect_stop_event = types.SimpleNamespace(wait=wait, set=lambda: None)
    client.running = client.reconnect_enabled = True
    client._run_websocket()
    return delays


def test_a_refused_login_is_repeated_ever_more_slowly_and_never_given_up(serve):
    serve(b"NO")
    delays = _run_and_record_delays(FyersHSMWebSocket(_token()), rounds=14)
    assert delays == [5, 10, 20, 40] + [60] * 10


def test_an_accepted_login_starts_the_delay_again(serve):
    serve(b"NO", b"NO", b"NO", b"K", b"NO")
    delays = _run_and_record_delays(FyersHSMWebSocket(_token()), rounds=6)
    assert delays == [5, 10, 20, 5, 5, 10]


def test_a_server_that_cannot_be_reached_is_still_given_up(serve):
    server = serve(None)
    client = FyersHSMWebSocket(_token())
    delays = _run_and_record_delays(client, rounds=99)
    assert len(delays) == client.MAX_RECONNECT_ATTEMPTS
    assert server.connections == client.MAX_RECONNECT_ATTEMPTS + 1
    assert client.running is False


def test_failed_connects_leave_no_client_running(serve, monkeypatch):
    serve(b"NO")
    clock = iter(range(0, 10_000, 4))
    monkeypatch.setattr(
        fyers_adapter,
        "time",
        types.SimpleNamespace(time=lambda: next(clock), sleep=lambda s: time.sleep(0.01)),
    )
    built = []
    real = fyers_adapter.FyersHSMWebSocket

    def build(**kwargs):
        built.append(real(**kwargs))
        return built[-1]

    monkeypatch.setattr(fyers_adapter, "FyersHSMWebSocket", build)
    monkeypatch.setattr(real, "_refresh_access_token", lambda self: None)
    before = threading.active_count()

    adapter = FyersAdapter(_token(), "user")
    results = [adapter.connect() for _ in range(3)]

    assert results == [False, False, False]
    assert adapter.last_error is not None
    assert "authenticate" in adapter.last_error
    assert len(built) == 3
    assert [client.running for client in built] == [False, False, False]
    assert adapter.ws_client is None
    assert threading.active_count() == before


def test_disconnect_does_not_wait_for_the_delay(serve):
    serve(b"NO")
    client = FyersHSMWebSocket(_token())
    client.connect()
    thread = client.ws_thread
    assert thread is not None
    started = time.monotonic()
    client.disconnect()
    assert time.monotonic() - started < 2
    thread.join(timeout=1)
    assert not thread.is_alive()
