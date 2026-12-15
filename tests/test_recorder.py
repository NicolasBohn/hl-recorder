import asyncio

import pyarrow.parquet as pq

from hl_recorder import inspect
from hl_recorder.config import Config
from hl_recorder.recorder import Recorder

from .fakes import FakeConnector, FakeSocket


def test_end_to_end_with_fake_socket(tmp_path, messages, capsys):
    cfg = Config(coins=["BTC", "ETH", "xyz:AAPL"], out=tmp_path, duration=0.2, flush_seconds=0.05)
    broken = {"channel": "l2Book", "data": {"coin": "BTC"}}
    recorder = Recorder(cfg, connect=FakeConnector(FakeSocket(messages + [broken])))
    asyncio.run(recorder.run(asyncio.Event()))

    counts = {f.parent.parent.name: pq.read_table(f).num_rows for f in tmp_path.rglob("*.parquet")}
    assert counts == {"l2Book": 1, "trades": 2, "bbo": 1, "activeAssetCtx": 1}
    assert recorder.parse_errors == 1
    assert not list(tmp_path.rglob("*.inprogress"))

    inspect.main([str(tmp_path)])
    out = capsys.readouterr().out
    assert "trades-" in out and "activeAssetCtx" in out


def _trade(tid, coin="BTC"):
    return {"coin": coin, "side": "B", "px": "1", "sz": "1", "time": 1, "tid": tid, "hash": "0x0"}


def test_replayed_trades_are_dropped(tmp_path):
    cfg = Config(coins=["BTC"], out=tmp_path, channels=["trades"])
    rec = Recorder(cfg, connect=FakeConnector(FakeSocket([])))
    rec._on_message({"channel": "trades", "data": [_trade(1), _trade(2)]}, 0)
    rec._on_message({"channel": "trades", "data": [_trade(2), _trade(3), _trade(1, "ETH")]}, 0)
    rec.sink.close()
    tids = sorted(pq.read_table(tmp_path / "trades").column("tid").to_pylist())
    assert tids == [1, 1, 2, 3] and rec.duplicates == 1


def test_dedupe_can_be_disabled_and_window_is_bounded(tmp_path):
    rec = Recorder(
        Config(coins=["BTC"], out=tmp_path, dedupe_trades=False),
        connect=FakeConnector(FakeSocket([])),
    )
    rec._on_message({"channel": "trades", "data": [_trade(1), _trade(1)]}, 0)
    assert rec.duplicates == 0
    rec2 = Recorder(
        Config(coins=["BTC"], out=tmp_path / "b", dedupe_window=2),
        connect=FakeConnector(FakeSocket([])),
    )
    rec2._on_message({"channel": "trades", "data": [_trade(1), _trade(2), _trade(3)]}, 0)
    assert list(rec2._seen_trades) == [("BTC", 2), ("BTC", 3)]
