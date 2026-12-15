import asyncio
import importlib.util
from pathlib import Path

from hl_recorder.config import Config
from hl_recorder.recorder import Recorder

from .fakes import FakeConnector, FakeSocket

_SPEC = importlib.util.spec_from_file_location(
    "summarize", Path(__file__).parents[1] / "examples" / "summarize.py"
)
summarize = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(summarize)


def test_summarize_runs_on_recorded_fixture(tmp_path, messages, capsys):
    cfg = Config(coins=["BTC", "ETH", "xyz:AAPL"], out=tmp_path, duration=0.2, flush_seconds=0.05)
    asyncio.run(Recorder(cfg, connect=FakeConnector(FakeSocket(messages))).run(asyncio.Event()))
    summarize.main([str(tmp_path)])
    out = capsys.readouterr().out
    assert "Quoted spread (bps)" in out and "Trades" in out


def test_summarize_handles_empty_dir(tmp_path, capsys):
    summarize.main([str(tmp_path)])
    assert "no bbo or trades files" in capsys.readouterr().out
