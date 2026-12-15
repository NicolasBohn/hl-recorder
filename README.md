# hl-recorder

[![CI](https://github.com/NicolasBohn/hl-recorder/actions/workflows/ci.yml/badge.svg)](https://github.com/NicolasBohn/hl-recorder/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13-3776AB)
![License](https://img.shields.io/badge/license-MIT-green)

A minimal, robust real-time market-data recorder for [Hyperliquid](https://hyperliquid.xyz)
perpetuals - core markets (`BTC`, `ETH`, ...) and HIP-3 builder-deployed markets (`xyz:AAPL`, ...).

It subscribes to the public WebSocket feed and writes hourly Parquet files per channel:

| Channel          | What you get                                                   |
|------------------|----------------------------------------------------------------|
| `l2Book`         | Order-book snapshots (up to 20 levels per side)                |
| `trades`         | Every public trade                                             |
| `bbo`            | Best bid / best offer updates                                  |
| `activeAssetCtx` | Mark, oracle and mid price, funding, open interest, volume     |

No API key, no account, no order sending - read-only public data.

## Quickstart

```bash
pip install -e .            # Python 3.11+; depends on websockets and pyarrow
python -m hl_recorder --coins BTC ETH xyz:AAPL --out data/
# Ctrl-C or SIGTERM flushes buffers and closes all files cleanly

python -m hl_recorder.inspect data/     # row counts and time ranges per file
```

Or with a config file (CLI flags override it); see [`recorder.example.toml`](recorder.example.toml):

```bash
python -m hl_recorder --config recorder.example.toml --duration 3600
```

Output layout (UTC hours, by receive time):

```
data/
  gaps.jsonl
  l2Book/2026-12-15/l2Book-20261215T21Z-0.parquet
  trades/2026-12-15/trades-20261215T21Z-0.parquet
  ...
```

```python
import pyarrow.parquet as pq

trades = pq.read_table("data/trades").to_pandas()  # all files of the channel at once
```

## Schema

All channels share three leading columns. The two clocks are **never mixed**:

| Column        | Type    | Meaning                                                           |
|---------------|---------|-------------------------------------------------------------------|
| `recv_ts_ns`  | int64   | Local wall clock when the recorder read the frame (`time_ns()`)   |
| `exch_ts_ms`  | int64   | Exchange timestamp from the payload, ms; null for `activeAssetCtx`|
| `coin`        | string  | As sent by the exchange, e.g. `BTC`, `xyz:AAPL`                   |

| Channel          | Further columns                                                                                     |
|------------------|-----------------------------------------------------------------------------------------------------|
| `l2Book`         | `bid_px`, `bid_sz`, `ask_px`, `ask_sz`: list<float64>, best first; `bid_n`, `ask_n`: list<int32> (order count per level) |
| `bbo`            | `bid_px`, `bid_sz`, `ask_px`, `ask_sz`: float64; `bid_n`, `ask_n`: int32 - null if a side is empty |
| `trades`         | `side` (`B` = buyer aggressor, `A` = seller aggressor), `px`, `sz`, `tid`, `hash`, `buyer`, `seller` |
| `activeAssetCtx` | `mark_px`, `mid_px`, `oracle_px`, `funding`, `open_interest`, `premium`, `day_ntl_vlm`, `day_base_vlm`, `prev_day_px`, `impact_bid_px`, `impact_ask_px` (all float64) |

`recv_ts_ns - exch_ts_ms * 1e6` is a direct, per-message measure of feed latency
(plus local clock error - run NTP/chrony if that matters to you).

### Gap log

Every disconnect window is appended to `gaps.jsonl`:

```json
{"conn_id": 0, "last_recv_ns": ..., "resumed_ns": ..., "duration_s": 3.2,
 "reason": "ConnectionClosedError(...)", "reconnect_attempts": 2, "subscriptions": 12, ...}
```

The window runs from the last message received before the failure to the first market-data
message after resubscribing, so it is a conservative bound on missing data. `resumed_ns` is
null if the process stopped while disconnected. Gaps between separate process runs are not
logged; they show up as a jump in `recv_ts_ns`.

## Design notes

- **Self-healing connections.** Each connection subscribes, sends an app-level
  `{"method": "ping"}` every 30 s (the server closes connections idle for 60 s), and reconnects
  if nothing - not even a pong - arrives for 60 s. Reconnects use exponential backoff with
  jitter (1 s doubling to 60 s), reset once data flows again; all subscriptions are re-sent.
- **Limits respected by construction** (see below): subscriptions are split into groups of
  `subscriptions_per_connection` (default 100), the config is rejected if it would exceed the
  per-IP limits, and a shared limiter keeps new connections under 30 per minute.
- **Complete files only.** Rows are buffered per channel and appended as Parquet row groups
  (every `flush_rows` rows or `flush_seconds`). The open file is named
  `_<name>.parquet.inprogress` and renamed to `<name>.parquet` when its hour ends or on
  shutdown, so readers never see a truncated file (dataset reads skip `_*` files). A restart
  within the same hour starts a new file (`-1`, `-2`, ...) rather than overwriting. A hard
  kill (SIGKILL, power loss) loses the open file of the current hour; `inspect` lists such
  leftovers.
- **Coin names are checked before recording.** Subscribing `l2Book`, `trades` or `bbo` to an
  unknown coin makes the server drop the whole connection without an error, which would take
  every other subscription on it down in a reconnect loop. So at start-up each coin is first
  probed via `activeAssetCtx` (which answers with a snapshot or an explicit error), and the
  recorder refuses to start on an unknown name. `--no-check` skips this.
- **Bad input does not stop recording.** A malformed frame or payload is logged and skipped.
- **Prices as float64.** Hyperliquid sends decimal strings; float64 holds them exactly enough
  for analysis (prices have at most 5 significant figures). If you need bit-exact decimal
  arithmetic, switch the schema to strings.
- **Testable without a network.** The socket is injected, so the reconnect, heartbeat and
  gap logic is tested against a scripted fake.

## Hyperliquid limits

Published per-IP WebSocket limits
([docs](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/rate-limits-and-user-limits)):

| Limit                                   | Value | How hl-recorder handles it                    |
|-----------------------------------------|-------|-----------------------------------------------|
| WebSocket connections                   | 10    | Config rejected if more would be needed       |
| New connections per minute              | 30    | Shared rate gate on (re)connects              |
| Subscriptions                           | 1000  | Config rejected above 1000 (= 250 coins × 4)  |
| Messages sent per minute (all conns)    | 2000  | Only subscribes and one ping per 30 s are sent|

Feed behaviour worth knowing:

- `l2Book` is a snapshot feed; the server decides the cadence (at most one push per block and
  0.5 s, often much less frequent). Use `bbo` for top-of-book at full update rate.
- Right after (re)subscribing, `trades` replays a batch of recent trades. The recorder drops
  these duplicates by `(coin, tid)` (`dedupe_trades`, on by default, remembering the last
  `dedupe_window` trades). Across restarts of the process, deduplicate on `(coin, tid)` when reading.
- `activeAssetCtx` has no exchange timestamp; use `recv_ts_ns`.
- Coin names are case-sensitive (`kPEPE`, `xyz:AAPL`). A coin that is delisted while the
  recorder runs will make its connection fail on every resubscribe; this shows up as
  growing entries in `gaps.jsonl` (backoff caps retries at one per minute).

## Examples

[`examples/summarize.py`](examples/summarize.py) prints the quoted spread (bps) per coin from
`bbo` and trade count, notional volume and buyer-aggressor share from `trades`:

```bash
python examples/summarize.py data/
```

## Development

```bash
pip install -e ".[dev]"
ruff check . && ruff format --check .
pytest -q
```

## License

MIT
