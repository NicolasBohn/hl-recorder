import pytest

from hl_recorder.config import Config, ConfigError, connection_groups


def test_groups_respect_per_connection_size():
    cfg = Config(coins=[f"C{i}" for i in range(30)], subscriptions_per_connection=50)
    groups = connection_groups(cfg)
    assert [len(g) for g in groups] == [50, 50, 20]
    assert groups[0][0] == {"type": "l2Book", "coin": "C0"}


def test_limits_enforced():
    with pytest.raises(ConfigError, match="1000"):
        Config(coins=[f"C{i}" for i in range(251)], subscriptions_per_connection=1000)
    with pytest.raises(ConfigError, match="connections"):
        Config(coins=[f"C{i}" for i in range(11)], subscriptions_per_connection=4)
    with pytest.raises(ConfigError, match="unknown channels"):
        Config(coins=["BTC"], channels=["candle"])


def test_toml_with_overrides_and_unknown_keys(tmp_path):
    path = tmp_path / "rec.toml"
    path.write_text('coins = ["BTC", "xyz:AAPL"]\nout = "x"\nflush_seconds = 5\n')
    cfg = Config.from_toml(path, out="y", coins=None)
    assert cfg.coins == ["BTC", "xyz:AAPL"] and str(cfg.out) == "y" and cfg.flush_seconds == 5
    path.write_text('coins = ["BTC"]\nflush_secnds = 5\n')
    with pytest.raises(ConfigError, match="flush_secnds"):
        Config.from_toml(path)


def test_example_config_is_valid():
    from pathlib import Path

    cfg = Config.from_toml(Path(__file__).parent.parent / "recorder.example.toml")
    assert "xyz:AAPL" in cfg.coins
