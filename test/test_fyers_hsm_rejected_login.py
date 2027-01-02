"""A login that Fyers refuses is repeated with a growing delay, by one client only.

The socket opens before the login is judged. Counting the opening as success
started the delay again at 5 seconds after every refusal, and each further
connect started one more client beside the one that was still trying. A server
wrote six million error lines in one day. No network is used here.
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

#: Ends a test that hangs. No result depends on it.
HANG_S = 30


def _token():
    def part(data):
        return base64.urlsafe_b64encode(json.dumps(data).encode()).decode().rstrip("=")

    return f"app:{part({})}.{part({'hsm_key': 'k', 'exp': int(time.time()) + 3600})}.sig"


def _login_answer(status):
    return bytes([0, 0, 1, 1, 1]) + struct.pack("!H", len(status)) + status


class _Server:
    """Stands in for the feed. Each connection takes the next answer, then the last one again.

    An accepted connection stays open until ``drop()`` or the client closes it.
    """

    def __init__(self, *answers):
        self.answers = list(answers)
        self.connections = 0
        self.hold = True
        self._ended = threading.Event()

    def drop(self, *next_answers):
        """Lose the open connection, and answer the next ones with ``next_answers``."""
        self.answers = list(next_answers)
        self._ended.set()

    def app(self, url, on_open, on_message, on_close, **kwargs):
        def run_forever(**options):
            self.connections += 1
            answer = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
            if answer is None:
                return  # no server reached
            self._ended.clear()
            on_open(ws)
            on_message(ws, _login_answer(answer))
            if answer == b"K" and self.hold:
                assert self._ended.wait(HANG_S)
            on_close(ws, None, None)

        ws = types.SimpleNamespace(
            run_forever=run_forever, send=lambda *a, **k: None, close=self._ended.set
        )
        return ws


class _Waits:
    """Takes the place of the stop event: records each delay, and lets the test end it."""

    def __init__(self, client):
        self.delays = []
        self.entered = threading.Semaphore(0)
        self._go_on = threading.Semaphore(0)
        self._stopped = False
        client._reconnect_stop_event = self

    def wait(self, delay):
        self.delays.append(delay)
        self.entered.release()
        assert self._go_on.acquire(timeout=HANG_S)
        return self._stopped

    def set(self):
        self._stopped = True
        self._go_on.release()

    def clear(self):
        self._stopped = False

    def next_try(self):
        self._go_on.release()

    def until_waiting(self):
        assert self.entered.acquire(timeout=HANG_S)


@pytest.fixture
def serve(monkeypatch):
    def use(*answers):
        server = _Server(*answers)
        monkeypatch.setattr(fyers_hsm_websocket.websocket, "WebSocketApp", server.app)
        return server

    return use


def _delays_of_the_loop(monkeypatch, server, rounds):
    """Run the reconnect loop in this thread, without waiting, for ``rounds`` waits."""
    server.hold = False
    client = FyersHSMWebSocket(_token())
    delays = []

    def wait(delay):
        delays.append(delay)
        return len(delays) == rounds

    monkeypatch.setattr(client._reconnect_stop_event, "wait", wait)
    client.running = client.reconnect_enabled = True
    try:
        client._run_websocket()
        return delays, client.running
    finally:
        client.disconnect()


def test_a_refused_login_is_repeated_ever_more_slowly_and_never_given_up(serve, monkeypatch):
    delays, running = _delays_of_the_loop(monkeypatch, serve(b"NO"), rounds=14)
    assert delays == [5, 10, 20, 40] + [60] * 10
    assert running is True


def test_an_accepted_login_starts_the_delay_again(serve, monkeypatch):
    delays, _ = _delays_of_the_loop(monkeypatch, serve(b"NO", b"NO", b"NO", b"K", b"NO"), rounds=6)
    assert delays == [5, 10, 20, 5, 10, 20]


def test_an_unreachable_server_between_two_refusals_does_not_shorten_the_delay(serve, monkeypatch):
    delays, _ = _delays_of_the_loop(monkeypatch, serve(b"NO", None, None, b"NO"), rounds=5)
    assert delays == [5, 10, 20, 40, 60]


def test_a_server_that_cannot_be_reached_is_still_given_up(serve, monkeypatch):
    server = serve(None)
    delays, running = _delays_of_the_loop(monkeypatch, server, rounds=99)
    assert len(delays) == FyersHSMWebSocket.MAX_RECONNECT_ATTEMPTS
    assert server.connections == FyersHSMWebSocket.MAX_RECONNECT_ATTEMPTS + 1
    assert running is False


def test_disconnect_ends_the_wait_and_the_thread(serve, monkeypatch):
    server = serve(b"NO")
    client = FyersHSMWebSocket(_token(), user_id="user")
    read_again = []
    monkeypatch.setattr(client, "_refresh_access_token", lambda: read_again.append(1))
    waits = _Waits(client)
    client.connect()
    thread = client.ws_thread
    assert thread is not None
    waits.until_waiting()
    client.disconnect()
    thread.join(timeout=HANG_S)
    assert not thread.is_alive()
    assert read_again == [], "a stopped client does not read the token again"
    assert server.connections == 1


@pytest.fixture
def adapter(monkeypatch):
    """An adapter whose clients are recorded, and whose 15 seconds pass at once."""
    built = []
    real = fyers_adapter.FyersHSMWebSocket

    def build(**kwargs):
        client = real(**kwargs)
        monkeypatch.setattr(client, "_refresh_access_token", lambda: None)
        built.append((client, _Waits(client)))
        return client

    monkeypatch.setattr(fyers_adapter, "FyersHSMWebSocket", build)
    subject = FyersAdapter(_token(), "user")
    yield types.SimpleNamespace(subject=subject, built=built)
    subject.disconnect()


def _let_the_wait_run_out(monkeypatch):
    clock = iter(range(0, 10_000, 4))
    monkeypatch.setattr(
        fyers_adapter,
        "time",
        types.SimpleNamespace(time=lambda: next(clock), sleep=lambda s: None),
    )


def test_repeated_connects_keep_one_client_and_its_growing_delay(serve, adapter, monkeypatch):
    server = serve(b"NO")
    _let_the_wait_run_out(monkeypatch)
    for _ in range(4):
        assert adapter.subject.connect() is False
        assert "authenticate" in (adapter.subject.last_error or "")
        adapter.built[0][1].until_waiting()
        adapter.built[0][1].next_try()
    adapter.built[0][1].until_waiting()
    assert len(adapter.built) == 1
    assert adapter.built[0][1].delays == [5, 10, 20, 40, 60]
    assert server.connections == 5


def test_a_refused_client_picks_up_the_next_accepted_login(serve, adapter, monkeypatch):
    server = serve(b"NO")
    with monkeypatch.context() as quick:
        _let_the_wait_run_out(quick)
        assert adapter.subject.connect() is False
    client, waits = adapter.built[0]
    waits.until_waiting()
    server.answers = [b"K"]
    waits.next_try()
    assert adapter.subject.connect() is True
    assert adapter.subject.ws_client is client
    assert len(adapter.built) == 1


def test_a_client_that_came_back_by_itself_is_used_again(serve, adapter):
    server = serve(b"K")
    assert adapter.subject.connect() is True
    client, waits = adapter.built[0]
    server.drop(b"K")
    waits.until_waiting()
    assert adapter.subject.connected is False
    waits.next_try()
    assert adapter.subject.connect() is True
    assert adapter.subject.ws_client is client
    assert len(adapter.built) == 1


def _stop_and_forget_the_connection(adapter):
    """Leave the client as it is after its last try: stopped, its symbols still known."""
    client, _ = adapter.built[-1]
    client.running = False
    client.ws.close()
    client.ws_thread.join(timeout=HANG_S)
    assert not client.ws_thread.is_alive()


def test_a_client_that_gave_up_is_replaced_and_its_symbols_are_kept(serve, adapter, monkeypatch):
    sent = []

    def send(self, ws, chunks, paced):
        sent.append([topic for chunk in chunks for topic in chunk])
        return []

    monkeypatch.setattr(FyersHSMWebSocket, "_send_subscription_frames", send)
    server = serve(b"K")
    assert adapter.subject.connect() is True
    adapter.built[0][0].subscribe_symbols(["sf|nse_fo|1"], {"sf|nse_fo|1": "NFO:A"})
    _stop_and_forget_the_connection(adapter)

    server.answers = [None]  # the first replacement reaches no server
    monkeypatch.setattr(FyersHSMWebSocket, "OPEN_TIMEOUT", 0)
    assert adapter.subject.connect() is False
    server.answers = [b"K"]
    monkeypatch.setattr(FyersHSMWebSocket, "OPEN_TIMEOUT", HANG_S)
    assert adapter.subject.connect() is True

    assert len(adapter.built) == 3
    assert adapter.subject.ws_client is adapter.built[2][0]
    assert sent == [["sf|nse_fo|1"], ["sf|nse_fo|1"]], "once by the caller, once by the new client"
    assert adapter.built[2][0].symbol_mappings == {"sf|nse_fo|1": "NFO:A"}


def test_disconnect_also_ends_the_wait_for_the_first_connection(serve):
    serve(None)
    client = FyersHSMWebSocket(_token())
    waits = _Waits(client)
    failed = []

    def connect():
        try:
            client.connect()
        except ConnectionError as error:
            failed.append(str(error))

    thread = threading.Thread(target=connect)
    thread.start()
    waits.until_waiting()
    client.disconnect()
    thread.join(timeout=10)  # well below the 15 seconds connect() waits by itself
    assert not thread.is_alive()
    assert failed == ["Failed to connect to HSM WebSocket"]
