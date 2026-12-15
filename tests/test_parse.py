import pyarrow as pa
import pytest

from hl_recorder.parse import SCHEMAS, parse_message

RECV = 1_765_800_000_999_000_000


def by_channel(messages, channel):
    return next(m for m in messages if m["channel"] == channel)


def test_control_messages_are_ignored(messages):
    assert parse_message(by_channel(messages, "pong"), RECV) is None
    assert parse_message(by_channel(messages, "subscriptionResponse"), RECV) is None


def test_l2book(messages):
    channel, rows = parse_message(by_channel(messages, "l2Book"), RECV)
    assert channel == "l2Book"
    (row,) = rows
    assert row["recv_ts_ns"] == RECV and row["exch_ts_ms"] == 1765800000123
    assert row["bid_px"] == [89750.0, 89749.0] and row["bid_n"] == [4, 1]
    assert row["ask_sz"] == [2.0]


def test_trades_keep_both_clocks(messages):
    channel, rows = parse_message(by_channel(messages, "trades"), RECV)
    assert channel == "trades" and len(rows) == 2
    assert [r["exch_ts_ms"] for r in rows] == [1765800000200, 1765800000201]
    assert all(r["recv_ts_ns"] == RECV for r in rows)
    assert rows[0]["side"] == "B" and rows[0]["buyer"].startswith("0x1111")
    assert rows[1]["tid"] == 123456789012346


def test_bbo_hip3_coin_and_empty_side(messages):
    _, (row,) = parse_message(by_channel(messages, "bbo"), RECV)
    assert row["coin"] == "xyz:AAPL"
    assert row["bid_px"] == 251.5 and row["ask_px"] is None and row["ask_n"] is None


def test_asset_ctx_has_no_exchange_time(messages):
    _, (row,) = parse_message(by_channel(messages, "activeAssetCtx"), RECV)
    assert row["exch_ts_ms"] is None
    assert row["mark_px"] == 3150.5 and row["impact_ask_px"] == 3150.6


def test_asset_ctx_optional_fields_missing():
    msg = {"channel": "activeAssetCtx", "data": {"coin": "X", "ctx": {"markPx": "1"}}}
    _, (row,) = parse_message(msg, RECV)
    assert row["mid_px"] is None and row["impact_bid_px"] is None


@pytest.mark.parametrize("channel", list(SCHEMAS))
def test_rows_match_schema(messages, channel):
    _, rows = parse_message(by_channel(messages, channel), RECV)
    table = pa.Table.from_pylist(rows, schema=SCHEMAS[channel])
    assert table.column_names == SCHEMAS[channel].names
    assert table.schema.field("recv_ts_ns").type == pa.int64()


def test_malformed_payload_raises():
    with pytest.raises(KeyError):
        parse_message({"channel": "l2Book", "data": {"coin": "BTC"}}, RECV)
