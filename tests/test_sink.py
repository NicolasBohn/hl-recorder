import json

import pyarrow.parquet as pq

from hl_recorder.parse import parse_message
from hl_recorder.sink import NS_PER_HOUR, GapLog, ParquetSink

HOUR0 = 490_000 * NS_PER_HOUR  # 2025-11-24T16:00Z


def trade_rows(recv_ns: int, exch_ms: int, n: int = 1) -> list[dict]:
    t = {
        "coin": "BTC",
        "side": "B",
        "px": "1.5",
        "sz": "2",
        "hash": "0x0",
        "tid": 1,
        "time": exch_ms,
        "users": ["0xa", "0xb"],
    }
    return parse_message({"channel": "trades", "data": [t] * n}, recv_ns)[1]


def parquet_files(root):
    return sorted(root.rglob("*.parquet"))


def test_rotates_per_hour_by_receive_time(tmp_path):
    sink = ParquetSink(tmp_path, flush_rows=1_000)
    sink.add("trades", trade_rows(HOUR0 + 5, 111, n=3))
    sink.add("trades", trade_rows(HOUR0 + NS_PER_HOUR + 7, 222, n=2))
    sink.close()
    files = parquet_files(tmp_path)
    assert [f.name for f in files] == [
        "trades-20251124T16Z-0.parquet",
        "trades-20251124T17Z-0.parquet",
    ]
    first, second = (pq.read_table(f) for f in files)
    assert first.num_rows == 3 and second.num_rows == 2
    assert first["recv_ts_ns"].to_pylist() == [HOUR0 + 5] * 3
    assert second["exch_ts_ms"].to_pylist() == [222, 222]
    assert sink.rows_written["trades"] == 5


def test_flush_threshold_and_inprogress_file(tmp_path):
    sink = ParquetSink(tmp_path, flush_rows=2)
    sink.add("trades", trade_rows(HOUR0, 1))
    assert not list(tmp_path.rglob("*"))  # still buffered
    sink.add("trades", trade_rows(HOUR0, 1))
    assert [f.name for f in tmp_path.rglob("*.inprogress")] == [
        "_trades-20251124T16Z-0.parquet.inprogress"
    ]
    assert not parquet_files(tmp_path)  # only complete files carry .parquet
    sink.flush(now_ns=HOUR0 + NS_PER_HOUR)  # hour is over -> finalized
    assert len(parquet_files(tmp_path)) == 1 and not list(tmp_path.rglob("*.inprogress"))

    sink.add("trades", trade_rows(HOUR0 + NS_PER_HOUR, 1) * 2)  # next hour, file open
    assert len(list(tmp_path.rglob("*.inprogress"))) == 1
    assert pq.read_table(tmp_path / "trades").num_rows == 2  # dataset read skips the open file


def test_multiple_row_groups_and_no_overwrite_on_restart(tmp_path):
    for _ in range(2):  # two "process runs" in the same hour
        sink = ParquetSink(tmp_path, flush_rows=10)
        sink.add("trades", trade_rows(HOUR0, 1))
        sink.flush()
        sink.add("trades", trade_rows(HOUR0 + 1, 2))
        sink.close()
    files = parquet_files(tmp_path)
    assert [f.name[-11:] for f in files] == ["Z-0.parquet", "Z-1.parquet"]
    assert pq.ParquetFile(files[0]).metadata.num_row_groups == 2
    assert pq.read_table(files[1]).num_rows == 2


def test_gap_log(tmp_path):
    log = GapLog(tmp_path / "gaps.jsonl")
    log.record(0, HOUR0, HOUR0 + 2_500_000_000, "ConnectionError()", 2, 8)
    log.record(1, HOUR0, None, "shutdown", 1, 8)
    first, second = (json.loads(x) for x in (tmp_path / "gaps.jsonl").read_text().splitlines())
    assert first["duration_s"] == 2.5 and first["reconnect_attempts"] == 2
    assert second["resumed_ns"] is None and second["duration_s"] is None
