"""Turn Hyperliquid WebSocket messages into flat rows, plus the Parquet schema per channel.

Every row carries two independent clocks that are never mixed:

* ``recv_ts_ns`` - local wall clock (``time.time_ns()``) when the frame was received.
* ``exch_ts_ms`` - the exchange's own timestamp from the payload, in milliseconds.
  ``activeAssetCtx`` carries no exchange timestamp, so the column is always null there.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pyarrow as pa

Row = dict[str, Any]

CHANNELS: tuple[str, ...] = ("l2Book", "trades", "bbo", "activeAssetCtx")

_F64 = pa.float64()
_COMMON = [
    pa.field("recv_ts_ns", pa.int64(), nullable=False),
    pa.field("exch_ts_ms", pa.int64()),
    pa.field("coin", pa.string(), nullable=False),
]


def _side_fields(prefix: str, as_list: bool) -> list[pa.Field]:
    wrap = pa.list_ if as_list else (lambda t: t)
    return [
        pa.field(f"{prefix}_px", wrap(_F64)),
        pa.field(f"{prefix}_sz", wrap(_F64)),
        pa.field(f"{prefix}_n", wrap(pa.int32())),
    ]


SCHEMAS: dict[str, pa.Schema] = {
    "l2Book": pa.schema(_COMMON + _side_fields("bid", True) + _side_fields("ask", True)),
    "bbo": pa.schema(_COMMON + _side_fields("bid", False) + _side_fields("ask", False)),
    "trades": pa.schema(
        _COMMON
        + [
            pa.field("side", pa.string()),
            pa.field("px", _F64),
            pa.field("sz", _F64),
            pa.field("tid", pa.int64()),
            pa.field("hash", pa.string()),
            pa.field("buyer", pa.string()),
            pa.field("seller", pa.string()),
        ]
    ),
    "activeAssetCtx": pa.schema(
        _COMMON
        + [
            pa.field(name, _F64)
            for name in (
                "mark_px",
                "mid_px",
                "oracle_px",
                "funding",
                "open_interest",
                "premium",
                "day_ntl_vlm",
                "day_base_vlm",
                "prev_day_px",
                "impact_bid_px",
                "impact_ask_px",
            )
        ]
    ),
}


def _num(value: Any) -> float | None:
    return None if value is None else float(value)


def _book_side(levels: list[dict[str, Any]], prefix: str) -> Row:
    return {
        f"{prefix}_px": [float(lv["px"]) for lv in levels],
        f"{prefix}_sz": [float(lv["sz"]) for lv in levels],
        f"{prefix}_n": [int(lv["n"]) for lv in levels],
    }


def _bbo_side(level: dict[str, Any] | None, prefix: str) -> Row:
    if level is None:
        return {f"{prefix}_px": None, f"{prefix}_sz": None, f"{prefix}_n": None}
    return {
        f"{prefix}_px": float(level["px"]),
        f"{prefix}_sz": float(level["sz"]),
        f"{prefix}_n": int(level["n"]),
    }


def _l2book(data: dict[str, Any], recv_ns: int) -> list[Row]:
    bids, asks = data["levels"]
    row: Row = {"recv_ts_ns": recv_ns, "exch_ts_ms": int(data["time"]), "coin": data["coin"]}
    return [row | _book_side(bids, "bid") | _book_side(asks, "ask")]


def _bbo(data: dict[str, Any], recv_ns: int) -> list[Row]:
    bid, ask = data["bbo"]
    row: Row = {"recv_ts_ns": recv_ns, "exch_ts_ms": int(data["time"]), "coin": data["coin"]}
    return [row | _bbo_side(bid, "bid") | _bbo_side(ask, "ask")]


def _trades(data: list[dict[str, Any]], recv_ns: int) -> list[Row]:
    rows = []
    for t in data:
        buyer, seller = t.get("users") or (None, None)
        rows.append(
            {
                "recv_ts_ns": recv_ns,
                "exch_ts_ms": int(t["time"]),
                "coin": t["coin"],
                "side": t["side"],
                "px": float(t["px"]),
                "sz": float(t["sz"]),
                "tid": int(t["tid"]),
                "hash": t.get("hash"),
                "buyer": buyer,
                "seller": seller,
            }
        )
    return rows


def _asset_ctx(data: dict[str, Any], recv_ns: int) -> list[Row]:
    ctx = data["ctx"]
    impact = ctx.get("impactPxs") or (None, None)
    return [
        {
            "recv_ts_ns": recv_ns,
            "exch_ts_ms": None,
            "coin": data["coin"],
            "mark_px": _num(ctx.get("markPx")),
            "mid_px": _num(ctx.get("midPx")),
            "oracle_px": _num(ctx.get("oraclePx")),
            "funding": _num(ctx.get("funding")),
            "open_interest": _num(ctx.get("openInterest")),
            "premium": _num(ctx.get("premium")),
            "day_ntl_vlm": _num(ctx.get("dayNtlVlm")),
            "day_base_vlm": _num(ctx.get("dayBaseVlm")),
            "prev_day_px": _num(ctx.get("prevDayPx")),
            "impact_bid_px": _num(impact[0]),
            "impact_ask_px": _num(impact[1]),
        }
    ]


_PARSERS: dict[str, Callable[[Any, int], list[Row]]] = {
    "l2Book": _l2book,
    "bbo": _bbo,
    "trades": _trades,
    "activeAssetCtx": _asset_ctx,
}


def parse_message(msg: dict[str, Any], recv_ns: int) -> tuple[str, list[Row]] | None:
    """Return ``(channel, rows)`` for a market-data message, ``None`` for anything else.

    Raises ``KeyError``/``TypeError``/``ValueError`` on a malformed payload.
    """
    parser = _PARSERS.get(msg.get("channel", ""))
    if parser is None:
        return None
    return msg["channel"], parser(msg["data"], recv_ns)
