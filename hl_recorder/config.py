"""Recorder configuration (TOML file and/or CLI) and Hyperliquid limit checks."""

from __future__ import annotations

import tomllib
from dataclasses import dataclass, field, fields
from pathlib import Path
from typing import Any

from .connection import MAINNET_WS
from .parse import CHANNELS

# Published per-IP WebSocket limits (Hyperliquid docs, "Rate limits and user limits").
MAX_CONNECTIONS_PER_IP = 10
MAX_SUBSCRIPTIONS_PER_IP = 1_000
MAX_NEW_CONNECTIONS_PER_MINUTE = 30


class ConfigError(ValueError):
    pass


@dataclass
class Config:
    coins: list[str]
    out: Path = Path("data")
    channels: list[str] = field(default_factory=lambda: list(CHANNELS))
    url: str = MAINNET_WS
    flush_rows: int = 5_000
    flush_seconds: float = 10.0
    compression: str = "zstd"
    subscriptions_per_connection: int = 100
    ping_interval: float = 30.0
    stale_after: float = 60.0
    duration: float | None = None
    dedupe_trades: bool = True
    dedupe_window: int = 200_000

    def __post_init__(self) -> None:
        self.out = Path(self.out)
        self.coins = [c.strip() for c in self.coins if c.strip()]
        if not self.coins:
            raise ConfigError("no coins configured")
        if len(set(self.coins)) != len(self.coins):
            raise ConfigError("duplicate coins")
        unknown = set(self.channels) - set(CHANNELS)
        if unknown:
            raise ConfigError(f"unknown channels {sorted(unknown)}; valid: {list(CHANNELS)}")
        if not 1 <= self.subscriptions_per_connection <= MAX_SUBSCRIPTIONS_PER_IP:
            raise ConfigError("subscriptions_per_connection must be in 1..1000")
        if self.dedupe_window < 1:
            raise ConfigError("dedupe_window must be >= 1")
        if self.ping_interval >= self.stale_after:
            raise ConfigError("ping_interval must be shorter than stale_after")
        groups = connection_groups(self)
        total = sum(len(g) for g in groups)
        if total > MAX_SUBSCRIPTIONS_PER_IP:
            raise ConfigError(f"{total} subscriptions exceed the per-IP limit of 1000")
        if len(groups) > MAX_CONNECTIONS_PER_IP:
            raise ConfigError(
                f"{len(groups)} connections exceed the per-IP limit of 10; "
                "raise subscriptions_per_connection"
            )

    @classmethod
    def from_toml(cls, path: Path, **overrides: Any) -> Config:
        with Path(path).open("rb") as fh:
            data = tomllib.load(fh)
        known = {f.name for f in fields(cls)}
        unknown = set(data) - known
        if unknown:  # fail loudly: a typo must not silently fall back to a default
            raise ConfigError(f"unknown config keys: {sorted(unknown)}")
        data.update({k: v for k, v in overrides.items() if v is not None})
        if "coins" not in data:
            raise ConfigError("no coins configured")
        return cls(**data)


def subscriptions(cfg: Config) -> list[dict[str, str]]:
    return [{"type": ch, "coin": coin} for coin in cfg.coins for ch in cfg.channels]


def connection_groups(cfg: Config) -> list[list[dict[str, str]]]:
    """Split subscriptions into chunks; one WebSocket connection per chunk."""
    subs = subscriptions(cfg)
    size = cfg.subscriptions_per_connection
    return [subs[i : i + size] for i in range(0, len(subs), size)]
