"""One self-healing WebSocket connection: subscribe, heartbeat, reconnect, log gaps."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import random
import time
from collections import deque
from collections.abc import Awaitable, Callable
from typing import Any, Protocol

from websockets.exceptions import WebSocketException

from .sink import GapLog

log = logging.getLogger(__name__)

MAINNET_WS = "wss://api.hyperliquid.xyz/ws"
PING = json.dumps({"method": "ping"})


class WebSocketLike(Protocol):
    async def send(self, message: str) -> None: ...
    async def recv(self) -> str | bytes: ...
    async def close(self) -> None: ...


Connector = Callable[[str], Awaitable[WebSocketLike]]
MessageHandler = Callable[[dict[str, Any], int], None]


async def websockets_connect(url: str) -> WebSocketLike:
    from websockets.asyncio.client import connect

    return await connect(url, open_timeout=15, close_timeout=2, max_size=2**23)


class StaleConnection(Exception):
    """Nothing (not even a pong) arrived within ``stale_after`` seconds."""


RECOVERABLE = (OSError, WebSocketException, TimeoutError, StaleConnection)


class Backoff:
    """Exponential backoff with "equal jitter": delay in [d/2, d], d = min(cap, base * 2^n)."""

    def __init__(
        self, base: float = 1.0, cap: float = 60.0, rng: Callable[[], float] = random.random
    ):
        self.base, self.cap, self.rng = base, cap, rng
        self.attempt = 0

    def next_delay(self) -> float:
        delay = min(self.cap, self.base * 2**self.attempt)
        self.attempt += 1
        return delay * (0.5 + 0.5 * self.rng())

    def reset(self) -> None:
        self.attempt = 0


class RateGate:
    """Shared sliding-window limiter, e.g. for new connections per minute and IP."""

    def __init__(
        self,
        limit: int,
        window: float = 60.0,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ):
        self.limit, self.window, self.clock, self.sleep = limit, window, clock, sleep
        self._events: deque[float] = deque()

    async def acquire(self) -> None:
        while True:
            now = self.clock()
            while self._events and self._events[0] <= now - self.window:
                self._events.popleft()
            if len(self._events) < self.limit:
                self._events.append(now)
                return
            await self.sleep(self._events[0] + self.window - now)


class Connection:
    """Keeps one set of subscriptions alive until the task is cancelled.

    A *gap* is the window between the last message received before a failure and the
    first market-data message after resubscribing; it is written to the ``GapLog``.
    """

    def __init__(
        self,
        conn_id: int,
        subscriptions: list[dict[str, str]],
        on_message: MessageHandler,
        gaps: GapLog | None = None,
        *,
        url: str = MAINNET_WS,
        connect: Connector = websockets_connect,
        gate: RateGate | None = None,
        backoff: Backoff | None = None,
        ping_interval: float = 30.0,
        stale_after: float = 60.0,
        clock_ns: Callable[[], int] = time.time_ns,
    ):
        self.conn_id = conn_id
        self.subscriptions = subscriptions
        self.on_message = on_message
        self.gaps = gaps
        self.url = url
        self.connect = connect
        self.gate = gate
        self.backoff = backoff or Backoff()
        self.ping_interval = ping_interval
        self.stale_after = stale_after
        self.clock_ns = clock_ns
        self.messages = 0
        self._last_recv_ns: int | None = None
        self._gap: tuple[int, str] | None = None  # (last_recv_ns, reason) while disconnected
        self._attempts = 0

    async def run(self) -> None:
        try:
            while True:
                reason = await self._connect_once()
                log.warning("connection %d lost: %s", self.conn_id, reason)
                if self._gap is None and self._last_recv_ns is not None:
                    self._gap = (self._last_recv_ns, reason)
                await asyncio.sleep(self.backoff.next_delay())
        finally:  # cancelled (shutdown) while disconnected: record an open-ended gap
            if self._gap is not None:
                self._close_gap(None)

    async def _connect_once(self) -> str:
        if self.gate is not None:
            await self.gate.acquire()
        self._attempts += 1
        try:
            ws = await self.connect(self.url)
        except RECOVERABLE as exc:
            return f"connect failed: {exc!r}"
        try:
            await self._session(ws)
            return "session ended"
        except RECOVERABLE as exc:
            return repr(exc)
        finally:
            with contextlib.suppress(Exception):  # closing a broken socket may fail any way
                await asyncio.wait_for(ws.close(), 5)

    async def _session(self, ws: WebSocketLike) -> None:
        for sub in self.subscriptions:
            await ws.send(json.dumps({"method": "subscribe", "subscription": sub}))
        loop = asyncio.get_running_loop()
        last_send = last_recv = loop.time()
        while True:
            now = loop.time()
            if now - last_recv >= self.stale_after:
                raise StaleConnection(f"no message for {now - last_recv:.1f}s")
            if now - last_send >= self.ping_interval:
                await ws.send(PING)
                last_send = now
            timeout = min(last_send + self.ping_interval, last_recv + self.stale_after) - now
            try:
                raw = await asyncio.wait_for(ws.recv(), max(timeout, 0.001))
            except TimeoutError:
                continue
            recv_ns = self.clock_ns()
            last_recv = loop.time()
            try:
                msg = json.loads(raw)
            except ValueError:
                log.error("connection %d: invalid JSON frame skipped", self.conn_id)
                continue
            self._handle(msg, recv_ns)

    def _handle(self, msg: dict[str, Any], recv_ns: int) -> None:
        channel = msg.get("channel")
        if channel in ("pong", "subscriptionResponse"):
            return
        if channel == "error":
            log.error("connection %d: server error: %s", self.conn_id, msg.get("data"))
            return
        self._last_recv_ns = recv_ns
        self.messages += 1
        if self._gap is not None:
            self._close_gap(recv_ns)
        self._attempts = 0
        self.backoff.reset()
        self.on_message(msg, recv_ns)

    def _close_gap(self, resumed_ns: int | None) -> None:
        assert self._gap is not None
        last_recv_ns, reason = self._gap
        self._gap = None
        if self.gaps is not None:
            self.gaps.record(
                self.conn_id,
                last_recv_ns,
                resumed_ns,
                reason,
                self._attempts,
                len(self.subscriptions),
            )


async def find_unknown_coins(
    coins: list[str],
    connect: Connector = websockets_connect,
    url: str = MAINNET_WS,
    timeout: float = 10.0,
) -> list[str]:
    """Return the coins the exchange does not confirm, using one short-lived connection.

    Subscribing ``l2Book``/``trades``/``bbo`` to an unknown coin makes the server drop the
    whole connection without an error message, so coins are checked up front via
    ``activeAssetCtx``, which answers either with a snapshot or with an explicit error.
    """
    pending = set(coins)
    rejected: set[str] = set()
    ws = await connect(url)
    try:
        for coin in coins:
            sub = {"type": "activeAssetCtx", "coin": coin}
            await ws.send(json.dumps({"method": "subscribe", "subscription": sub}))
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(timeout):
                while pending:
                    msg = json.loads(await ws.recv())
                    if msg.get("channel") == "activeAssetCtx":
                        pending.discard(msg["data"]["coin"])
                    elif msg.get("channel") == "error":
                        log.error("server rejected subscription: %s", msg.get("data"))
                        bad = _rejected_coin(str(msg.get("data")))
                        if bad in pending:
                            pending.discard(bad)
                            rejected.add(bad)
    finally:
        with contextlib.suppress(Exception):
            await ws.close()
    return [c for c in coins if c in pending or c in rejected]


def _rejected_coin(error: str) -> str | None:
    """Extract the coin from 'Invalid subscription {"type":...,"coin":"X"}'."""
    try:
        return json.loads(error[error.index("{") :])["coin"]
    except (ValueError, KeyError, TypeError):
        return None
