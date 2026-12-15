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
