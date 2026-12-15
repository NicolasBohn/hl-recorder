"""Buffered, hourly rotating Parquet output and the JSONL gap log."""

from __future__ import annotations

import itertools
import json
import logging
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from .parse import SCHEMAS, Row

log = logging.getLogger(__name__)

NS_PER_HOUR = 3_600 * 1_000_000_000
IN_PROGRESS = ".inprogress"


def hour_of(ts_ns: int) -> int:
    """Hours since the Unix epoch (UTC) - the rotation key."""
    return ts_ns // NS_PER_HOUR


def iso_utc(ts_ns: int) -> str:
    return datetime.fromtimestamp(ts_ns / 1e9, UTC).isoformat(timespec="milliseconds")


@dataclass
class _OpenFile:
    hour: int
    final: Path
    temp: Path
    writer: pq.ParquetWriter


class ParquetSink:
    """Buffers rows per channel and writes one Parquet file per channel per UTC hour.

    Rows are assigned to an hour by ``recv_ts_ns``. Each flush appends a row group to the
    open file, which is written as ``_<name>.parquet.inprogress`` and renamed to
    ``<name>.parquet`` once its hour is over or the sink is closed - so every ``*.parquet``
    file is complete, and dataset readers (which skip ``_*`` files) never see a partial one.
    """

    def __init__(self, out_dir: Path, flush_rows: int = 5_000, compression: str = "zstd"):
        self.out_dir = Path(out_dir)
        self.flush_rows = flush_rows
        self.compression = compression
        self.rows_written: Counter[str] = Counter()
        self._buffers: defaultdict[str, list[Row]] = defaultdict(list)
        self._open: dict[str, _OpenFile] = {}

    def add(self, channel: str, rows: list[Row]) -> None:
        buf = self._buffers[channel]
        buf.extend(rows)
        if len(buf) >= self.flush_rows:
            self._flush_channel(channel)

    def flush(self, now_ns: int | None = None) -> None:
        """Write all buffered rows; with ``now_ns``, also finalize files of past hours."""
        for channel in list(self._buffers):
            self._flush_channel(channel)
        if now_ns is not None:
            current = hour_of(now_ns)
            for channel, f in list(self._open.items()):
                if f.hour < current:
                    self._finalize(channel)

    def close(self) -> None:
        self.flush()
        for channel in list(self._open):
            self._finalize(channel)

    def _flush_channel(self, channel: str) -> None:
        rows = self._buffers.pop(channel, [])
        for hour, group in itertools.groupby(rows, key=lambda r: hour_of(r["recv_ts_ns"])):
            table = pa.Table.from_pylist(list(group), schema=SCHEMAS[channel])
            self._writer_for(channel, hour).write_table(table)
            self.rows_written[channel] += table.num_rows

    def _writer_for(self, channel: str, hour: int) -> pq.ParquetWriter:
        current = self._open.get(channel)
        if current is not None and current.hour == hour:
            return current.writer
        if current is not None:
            self._finalize(channel)
        final = self._free_path(channel, hour)
        temp = final.with_name("_" + final.name + IN_PROGRESS)  # "_": skipped by pyarrow
        writer = pq.ParquetWriter(temp, SCHEMAS[channel], compression=self.compression)
        self._open[channel] = _OpenFile(hour, final, temp, writer)
        log.info("opened %s", temp)
        return writer

    def _finalize(self, channel: str) -> None:
        f = self._open.pop(channel)
        f.writer.close()
        f.temp.rename(f.final)
        log.info("closed %s", f.final)

    def _free_path(self, channel: str, hour: int) -> Path:
        """Never overwrite: a restart within the same hour gets the next free index."""
        start = datetime.fromtimestamp(hour * 3_600, UTC)
        folder = self.out_dir / channel / start.strftime("%Y-%m-%d")
        folder.mkdir(parents=True, exist_ok=True)
        for index in itertools.count():
            path = folder / f"{channel}-{start:%Y%m%dT%H}Z-{index}.parquet"
            if not path.exists() and not path.with_name("_" + path.name + IN_PROGRESS).exists():
                return path
        raise AssertionError("unreachable")


class GapLog:
    """Append-only JSONL log of windows in which a connection delivered no data."""

    def __init__(self, path: Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def record(
        self,
        conn_id: int,
        last_recv_ns: int,
        resumed_ns: int | None,
        reason: str,
        attempts: int,
        subscriptions: int,
    ) -> None:
        entry = {
            "conn_id": conn_id,
            "last_recv_ns": last_recv_ns,
            "resumed_ns": resumed_ns,
            "last_recv_utc": iso_utc(last_recv_ns),
            "resumed_utc": None if resumed_ns is None else iso_utc(resumed_ns),
            "duration_s": None if resumed_ns is None else (resumed_ns - last_recv_ns) / 1e9,
            "reason": reason,
            "reconnect_attempts": attempts,
            "subscriptions": subscriptions,
        }
        with self.path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(entry) + "\n")
        log.warning("gap on connection %d: %s", conn_id, entry)
