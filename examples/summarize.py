"""Summarise recorded data per coin: quoted spread from ``bbo`` and traded volume from ``trades``.

Usage:
    python examples/summarize.py data/

Only needs pyarrow (already a dependency). Trades are deduplicated on ``(coin, tid)`` so that
files from several recorder runs can be combined safely.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq


def read_channel(root: Path, channel: str) -> pa.Table | None:
    files = sorted((root / channel).rglob("*.parquet"))
    if not files:
        return None
    return pa.concat_tables(pq.read_table(f) for f in files)


def spread_summary(bbo: pa.Table) -> pa.Table:
    """Median and mean quoted spread in basis points per coin."""
    bbo = bbo.filter(pc.and_(pc.is_valid(bbo["bid_px"]), pc.is_valid(bbo["ask_px"])))
    mid = pc.divide(pc.add(bbo["bid_px"], bbo["ask_px"]), 2)
    spread_bps = pc.multiply(pc.divide(pc.subtract(bbo["ask_px"], bbo["bid_px"]), mid), 10_000)
    t = pa.table({"coin": bbo["coin"], "spread_bps": spread_bps})
    return t.group_by("coin").aggregate(
        [("spread_bps", "approximate_median"), ("spread_bps", "mean"), ("spread_bps", "count")]
    )


def volume_summary(trades: pa.Table) -> pa.Table:
    """Trade count, notional volume and buyer-aggressor share per coin (deduplicated)."""
    keyed = trades.group_by(["coin", "tid"], use_threads=False).aggregate(
        [("px", "first"), ("sz", "first"), ("side", "first")]
    )
    notional = pc.multiply(keyed["px_first"], keyed["sz_first"])
    is_buy = pc.cast(pc.equal(keyed["side_first"], "B"), pa.float64())
    t = pa.table({"coin": keyed["coin"], "notional": notional, "buy": is_buy})
    return t.group_by("coin").aggregate(
        [("notional", "count"), ("notional", "sum"), ("buy", "mean")]
    )


def main(argv: list[str] | None = None) -> None:
    args = sys.argv[1:] if argv is None else argv
    root = Path(args[0] if args else "data")
    bbo = read_channel(root, "bbo")
    trades = read_channel(root, "trades")
    if bbo is not None:
        print("Quoted spread (bps)")
        for row in spread_summary(bbo).sort_by("coin").to_pylist():
            print(
                f"  {row['coin']:>12}  median {row['spread_bps_approximate_median']:8.3f}"
                f"  mean {row['spread_bps_mean']:8.3f}  n={row['spread_bps_count']}"
            )
    if trades is not None:
        print("Trades")
        for row in volume_summary(trades).sort_by("coin").to_pylist():
            print(
                f"  {row['coin']:>12}  trades {row['notional_count']:7d}"
                f"  notional {row['notional_sum']:14,.0f}  buyer-aggressor {row['buy_mean']:.0%}"
            )
    if bbo is None and trades is None:
        print(f"no bbo or trades files under {root}")


if __name__ == "__main__":
    main()
