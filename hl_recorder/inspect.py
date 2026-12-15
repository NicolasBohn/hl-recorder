"""``python -m hl_recorder.inspect DIR`` - row counts and time ranges per Parquet file."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import pyarrow.compute as pc
import pyarrow.parquet as pq

from .sink import IN_PROGRESS, iso_utc

TimeRange = tuple[str, str] | None


def describe(path: Path) -> tuple[int, TimeRange, TimeRange]:
    """Row count plus (first, last) receive and exchange time of one file, as UTC strings."""
    table = pq.read_table(path, columns=["recv_ts_ns", "exch_ts_ms"])
    ranges: list[TimeRange] = []
    for col, to_ns in (("recv_ts_ns", 1), ("exch_ts_ms", 1_000_000)):
        bounds = pc.min_max(table[col])
        lo, hi = bounds["min"].as_py(), bounds["max"].as_py()
        ranges.append(None if lo is None else (iso_utc(lo * to_ns), iso_utc(hi * to_ns)))
    return table.num_rows, ranges[0], ranges[1]


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="hl_recorder.inspect", description=__doc__)
    p.add_argument("path", type=Path, nargs="?", default=Path("data"))
    args = p.parse_args(argv)

    files = sorted(args.path.rglob("*.parquet"))
    print(f"{'rows':>9}  {'recv first .. last (UTC)':<53}  {'exchange first .. last':<53}  file")
    for f in files:
        rows, recv, exch = describe(f)
        recv_s, exch_s = (f"{r[0]} .. {r[1]}" if r else "-" for r in (recv, exch))
        print(f"{rows:>9}  {recv_s:<53}  {exch_s:<53}  {f.relative_to(args.path)}")
    open_files = sorted(args.path.rglob("*" + IN_PROGRESS))
    if open_files:
        print(f"{len(open_files)} file(s) still being written (or left by a hard kill):")
        for f in open_files:
            print(f"  {f.relative_to(args.path)}")
    gap_file = args.path / "gaps.jsonl"
    if gap_file.exists():
        gaps = [json.loads(line) for line in gap_file.read_text().splitlines() if line]
        total = sum(g["duration_s"] or 0 for g in gaps)
        print(f"gaps: {len(gaps)} disconnect window(s), {total:.1f}s total (see {gap_file})")
    if not files:
        print(f"no Parquet files under {args.path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
