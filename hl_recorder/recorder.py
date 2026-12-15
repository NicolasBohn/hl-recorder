"""Wires connections, parser and Parquet sink together; flushes periodically."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections import OrderedDict
from typing import Any

from .config import MAX_NEW_CONNECTIONS_PER_MINUTE, Config, connection_groups
from .connection import Connection, Connector, RateGate, websockets_connect
from .parse import parse_message
from .sink import GapLog, ParquetSink

log = logging.getLogger(__name__)


class Recorder:
    def __init__(self, cfg: Config, connect: Connector = websockets_connect):
        self.cfg = cfg
        self.sink = ParquetSink(cfg.out, cfg.flush_rows, cfg.compression)
        self.gaps = GapLog(cfg.out / "gaps.jsonl")
        self.parse_errors = 0
        self.duplicates = 0
        self._seen_trades: OrderedDict[tuple[str, int], None] = OrderedDict()
        gate = RateGate(MAX_NEW_CONNECTIONS_PER_MINUTE)
        self.connections = [
            Connection(
                i,
                group,
                self._on_message,
                self.gaps,
                url=cfg.url,
                connect=connect,
                gate=gate,
                ping_interval=cfg.ping_interval,
                stale_after=cfg.stale_after,
            )
            for i, group in enumerate(connection_groups(cfg))
        ]

    def _on_message(self, msg: dict[str, Any], recv_ns: int) -> None:
        try:
            parsed = parse_message(msg, recv_ns)
        except (KeyError, TypeError, ValueError, IndexError) as exc:
            self.parse_errors += 1
            log.error("unparseable %s message: %r", msg.get("channel"), exc)
            return
        if parsed is None:
            return
        channel, rows = parsed
        if channel == "trades" and self.cfg.dedupe_trades:
            rows = self._drop_seen_trades(rows)
        if rows:
            self.sink.add(channel, rows)

    def _drop_seen_trades(self, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Drop trades already recorded; the feed replays recent trades on every (re)subscribe."""
        fresh = []
        for row in rows:
            key = (row["coin"], row["tid"])
            if key in self._seen_trades:
                self.duplicates += 1
                continue
            self._seen_trades[key] = None
            fresh.append(row)
        while len(self._seen_trades) > self.cfg.dedupe_window:
            self._seen_trades.popitem(last=False)
        return fresh

    async def run(self, stop: asyncio.Event) -> None:
        """Record until ``stop`` is set (or ``cfg.duration`` elapses), then flush and close."""
        log.info(
            "recording %d coins x %d channels over %d connection(s) to %s",
            len(self.cfg.coins),
            len(self.cfg.channels),
            len(self.connections),
            self.cfg.out,
        )
        tasks = [asyncio.create_task(c.run()) for c in self.connections]
        deadline = None if self.cfg.duration is None else time.monotonic() + self.cfg.duration
        try:
            while not stop.is_set():
                wait = self.cfg.flush_seconds
                if deadline is not None:
                    wait = min(wait, max(deadline - time.monotonic(), 0))
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(stop.wait(), wait)
                self.sink.flush(now_ns=time.time_ns())
                if deadline is not None and time.monotonic() >= deadline:
                    break
                log.info("rows written: %s", dict(self.sink.rows_written))
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            self.sink.close()
            log.info(
                "stopped; rows written: %s; duplicate trades dropped: %d",
                dict(self.sink.rows_written),
                self.duplicates,
            )
