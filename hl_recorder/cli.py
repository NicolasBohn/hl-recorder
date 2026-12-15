"""``python -m hl_recorder`` - record Hyperliquid market data to Parquet."""

from __future__ import annotations

import argparse
import asyncio
import logging
import signal
from pathlib import Path

from .config import Config, ConfigError
from .connection import find_unknown_coins
from .parse import CHANNELS
from .recorder import Recorder


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="hl_recorder", description=__doc__)
    p.add_argument("--config", type=Path, help="TOML file; CLI flags override its values")
    p.add_argument("--coins", nargs="+", help="e.g. BTC ETH xyz:AAPL (case-sensitive)")
    p.add_argument("--channels", nargs="+", choices=CHANNELS, help="default: all")
    p.add_argument("--out", type=Path, help="output directory (default: data)")
    p.add_argument("--duration", type=float, help="stop after N seconds")
    p.add_argument("--no-check", action="store_true", help="skip the start-up check of coin names")
    p.add_argument("--log-level", default="INFO")
    return p


def load_config(args: argparse.Namespace) -> Config:
    overrides = {
        "coins": args.coins,
        "channels": args.channels,
        "out": args.out,
        "duration": args.duration,
    }
    if args.config is not None:
        return Config.from_toml(args.config, **overrides)
    if not args.coins:
        raise ConfigError("pass --coins or --config")
    return Config(**{k: v for k, v in overrides.items() if v is not None})


async def _run(cfg: Config, check: bool) -> int:
    if check:
        unknown = await find_unknown_coins(cfg.coins, url=cfg.url)
        if unknown:
            logging.error("unknown or unconfirmed coins (names are case-sensitive): %s", unknown)
            return 2
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    await Recorder(cfg).run(stop)
    return 0


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=args.log_level.upper(), format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    try:
        cfg = load_config(args)
    except ConfigError as exc:
        logging.error("%s", exc)
        return 2
    return asyncio.run(_run(cfg, check=not args.no_check))
