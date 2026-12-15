import asyncio
import itertools
import json

from hl_recorder.connection import Backoff, Connection, RateGate
from hl_recorder.sink import GapLog

from .fakes import FakeConnector, FakeSocket, run_until

SUBS = [{"type": "trades", "coin": "BTC"}, {"type": "bbo", "coin": "xyz:AAPL"}]
DATA = {"channel": "bbo", "data": {"coin": "xyz:AAPL", "time": 1, "bbo": [None, None]}}
ACK = {"channel": "subscriptionResponse", "data": {}}


def make(connector, received, tmp_path=None, **kw):
    clock = itertools.count(1_000)
    return Connection(
        0,
        SUBS,
        lambda msg, ns: received.append((msg, ns)),
        GapLog(tmp_path / "gaps.jsonl") if tmp_path else None,
        connect=connector,
        backoff=Backoff(base=0.001, cap=0.002),
        clock_ns=lambda: next(clock),
        **kw,
    )


def subscribed(sock):
    return [m["subscription"] for m in sock.sent if m["method"] == "subscribe"]


def test_reconnect_resubscribes_and_logs_gap(tmp_path):
    first = FakeSocket([ACK, DATA, ConnectionError("reset by peer")])
    second = FakeSocket([ACK, DATA])
    connector = FakeConnector(first, OSError("dns"), second)
    received = []
    conn = make(connector, received, tmp_path)
    asyncio.run(run_until(conn.run, lambda: len(received) == 2))

    assert subscribed(first) == SUBS and subscribed(second) == SUBS
    assert first.closed and connector.calls == 3
    # every frame is stamped (1000 = ack), but only market data is forwarded
    assert [ns for _, ns in received] == [1_001, 1_003]
    (gap,) = [json.loads(x) for x in (tmp_path / "gaps.jsonl").read_text().splitlines()]
    assert gap["last_recv_ns"] == 1_001 and gap["resumed_ns"] == 1_003
    assert "reset by peer" in gap["reason"] and gap["reconnect_attempts"] == 2


def test_heartbeat_pings_on_quiet_connection():
    sock = FakeSocket([])
    conn = make(FakeConnector(sock), [], ping_interval=0.02, stale_after=5)
    asyncio.run(run_until(conn.run, lambda: sock.sent.count({"method": "ping"}) >= 3))


def test_stale_connection_is_replaced(tmp_path):
    silent, fresh = FakeSocket([DATA]), FakeSocket([DATA])
    connector = FakeConnector(silent, fresh)
    received = []
    conn = make(connector, received, tmp_path, ping_interval=0.02, stale_after=0.05)
    asyncio.run(run_until(conn.run, lambda: len(received) == 2))
    assert silent.closed and connector.calls == 2
    assert "StaleConnection" in (tmp_path / "gaps.jsonl").read_text()


def test_open_gap_recorded_on_shutdown(tmp_path):
    connector = FakeConnector(FakeSocket([DATA, ConnectionError("x")]))  # then hangs
    received = []
    conn = make(connector, received, tmp_path)
    asyncio.run(run_until(conn.run, lambda: connector.calls == 2))
    (gap,) = [json.loads(x) for x in (tmp_path / "gaps.jsonl").read_text().splitlines()]
    assert gap["resumed_ns"] is None


def test_invalid_json_frame_is_skipped():
    sock = FakeSocket(["not json", DATA])
    received = []
    connector = FakeConnector(sock)
    asyncio.run(run_until(make(connector, received).run, lambda: len(received) == 1))
    assert connector.calls == 1


def test_backoff_grows_caps_and_resets():
    b = Backoff(base=1, cap=8, rng=lambda: 1.0)
    assert [b.next_delay() for _ in range(5)] == [1, 2, 4, 8, 8]
    b.reset()
    assert b.next_delay() == 1
    assert Backoff(base=4, rng=lambda: 0.0).next_delay() == 2  # jitter floor is half


def test_rate_gate_limits_events_per_window():
    now = [0.0]
    sleeps = []

    async def fake_sleep(s):
        sleeps.append(s)
        now[0] += s

    gate = RateGate(2, window=60, clock=lambda: now[0], sleep=fake_sleep)

    async def go():
        for _ in range(3):
            await gate.acquire()

    asyncio.run(go())
    assert sleeps == [60.0]


def test_find_unknown_coins():
    from hl_recorder.connection import find_unknown_coins

    ok = {"channel": "activeAssetCtx", "data": {"coin": "BTC", "ctx": {}}}
    err = {"channel": "error", "data": 'Invalid subscription {"type":"bbo","coin":"xyz:NOPE"}'}
    sock = FakeSocket([ACK, ok, err])  # rejected explicitly -> returns without waiting
    coins = ["BTC", "xyz:NOPE", "SILENT"]  # SILENT is never answered -> unconfirmed
    unknown = asyncio.run(find_unknown_coins(coins, connect=FakeConnector(sock), timeout=0.1))
    assert unknown == ["xyz:NOPE", "SILENT"] and sock.closed
    assert [m["subscription"]["coin"] for m in sock.sent] == coins
