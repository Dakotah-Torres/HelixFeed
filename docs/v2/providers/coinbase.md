# HelixFeed v2 · Coinbase provider

How `helixfeed` collects Coinbase US perpetual-style futures (CDE) over the Advanced Trade
WebSocket and REST API, and how `normalize` turns that into the tables in
[../schema.md](../schema.md). Coinbase is the **out-of-sample validation** venue: trades,
L2 book and funding, with no L3.

> Status: **implemented** in the daemon (stage 4, `src/collector/coinbase/`). The
> `normalize` half below is still design. Facts here come from Coinbase's docs and AsyncAPI
> spec, checked against a live capture and REST calls on **2026-12-01**. Live-tested in
> the daemon the same day: all 6 pipelines subscribed, with no `sequence_num` jumps.

## Endpoints

| Endpoint | Used for | Auth |
|---|---|---|
| `wss://advanced-trade-ws.coinbase.com` | `level2`, `market_trades`, `heartbeats` | **none** (no JWT needed for public channels) |
| `GET https://api.coinbase.com/api/v3/brokerage/market/products/{id}` | funding rate, open interest, index price, contract size | none |

## Instruments

| Canonical | `venue_symbol` | `contract_size` | Price step | Funding |
|---|---|---|---|---|
| `BTC-PERP` | `BIP-20DEC30-CDE` | **0.01 BTC** | **5 USD** | hourly (`funding_interval: 3600s`) |
| `ETH-PERP` | `ETP-20DEC30-CDE` | **0.1 ETH** | **0.5 USD** | hourly |

Sizes come from REST `future_product_details.contract_size`. **All Coinbase quantities
(trade `size`, book `new_quantity`, `open_interest`) are in contracts**, so `normalize`
multiplies them by `contract_size` to get base units.

**Research note:** the Coinbase tick is 5× Kraken's for BTC (5 USD vs. 1 USD), and 5× for
ETH too (0.5 vs. 0.1). Spreads and queue behaviour will differ for that reason alone.

## One pipeline per (channel, instrument)

The same shape as Kraken: each pipeline has its own connection and `session_id`. Every
Coinbase connection also subscribes to **`heartbeats`**. Coinbase closes quiet
subscriptions after 60–90 s, and heartbeats arrive every second (19 in a 20 s sample),
which also drives the 10 s stale timeout.

```mermaid
sequenceDiagram
    participant P as pipeline
    participant DB as Postgres
    participant C as Coinbase WS
    P->>DB: nextval(session_id_seq), session_events: connecting
    P->>C: connect
    P->>C: subscribe { type: subscribe, channel: heartbeats }
    P->>C: subscribe { type: subscribe, channel: level2, product_ids: [BIP-20DEC30-CDE] }
    Note over P,C: must subscribe within 5 s or Coinbase disconnects
    C-->>P: subscriptions { heartbeats: [...], level2: [BIP-20DEC30-CDE] }
    P->>DB: session_events: subscribed, or subscribe_error if the product is missing
    loop every frame
        C-->>P: l2_data / market_trades / heartbeats
        P->>DB: raw_messages (verbatim)
    end
```

⚠️ **Bad subscriptions aren't reported as errors.** Subscribing to an unknown product
(`NOPE-NOPE`) got no error message at all. Coinbase just leaves it out of the
`subscriptions` reply. So the daemon checks that reply, and if our product isn't listed,
it writes `subscribe_error`.

**One `subscriptions` reply per subscribe, in order** (verified live 2026-12-01). The
pipeline subscribes to **its channel first, then `heartbeats`**, so:

| Reply | Good product | Bad product |
|---|---|---|
| 1st: the verdict | `{"level2":["BIP-20DEC30-CDE"]}` | `{}` |
| 2nd: skipped | `{"heartbeats":["heartbeats"],"level2":[…]}` | `{"heartbeats":["heartbeats"]}` |

The 2nd reply always lists `heartbeats`, which is how the daemon tells it apart without
keeping any state. With `heartbeats` sent first, the 1st reply would list only
heartbeats, and a good subscription would look like a failure.

## REST funding poller

One pipeline per instrument, `source = rest`. Every 60 s it calls the product endpoint
and stores the **whole response body** in `raw_messages` with `channel = product`.
Failures go to `session_events` as `poll_error`. Public limits are far above 2 requests
per minute.

The fields we use (live, `BIP-20DEC30-CDE`):

```json
{"product_id":"BIP-20DEC30-CDE","price_increment":"5","future_product_details":{"contract_size":"0.01","funding_interval":"3600s","funding_rate":"0.000001","funding_time":"2026-12-01T04:00:00Z","open_interest":"210593","index_price":"60391.351671","settlement_price":"58270","…":"…"}}
```

There's **no mark price** in this response.

## Messages (live samples)

Every frame has a `sequence_num`. **It counts per connection** (across every channel on
that connection), not per product. The AsyncAPI spec says "Per-connection message
sequence number", and live frames from different channels and products numbered 0, 1,
2, 3 … in order. The overview page says "for each product", which is wrong.

**Subscriptions ack:**

```json
{"channel":"subscriptions","timestamp":"2026-12-01T04:42:48.597358345Z","sequence_num":6,"events":[{"subscriptions":{"heartbeats":["heartbeats"],"level2":["BIP-20DEC30-CDE","ETP-20DEC30-CDE"]}}]}
```

**Level 2** (`level2` subscribe, frames arrive as `l2_data`). The snapshot is the **full
book**: 580 bids and 817 offers for BIP, 141 KB in one frame. `new_quantity` is the new
total at that level, not a change, and `"0"` removes the level:

```json
{"channel":"l2_data","timestamp":"2026-12-01T04:42:48.752017011Z","sequence_num":11,"events":[{"type":"update","product_id":"ETP-20DEC30-CDE","updates":[{"side":"bid","event_time":"2026-12-01T04:42:48.737257Z","price_level":"1696","new_quantity":"999"}]}]}
```

**Market trades:** batched over 250 ms. Subscribing sends a snapshot of the **last 100
trades**:

```json
{"channel":"market_trades","timestamp":"2026-12-01T04:42:48.592127461Z","sequence_num":1,"events":[{"type":"snapshot","trades":[{"product_id":"BIP-20DEC30-CDE","trade_id":"145492223965","price":"60370","size":"1","time":"2026-12-01T04:42:40.129355Z","side":"BUY"}]}]}
```

**Heartbeat:**

```json
{"channel":"heartbeats","timestamp":"2026-12-01T04:42:49.017619003Z","sequence_num":20,"events":[{"current_time":"2026-12-01 04:42:49.016487844 +0000 UTC m=+273469.281125568","heartbeat_counter":273469}]}
```

Coinbase sends prices and sizes as **strings**, so precision is never an issue.

## Mapping to normalized tables (`normalize`)

| Normalized | Coinbase source | Notes |
|---|---|---|
| `trades` | `market_trades` | ⚠️ `side` is the **maker's** side, so aggressor `side` = **the opposite**. `qty` = `size × contract_size`. `ts_exch_ns` ← `time` (µs). Trades are **deduplicated by `trade_id`** (see below). |
| `book_l2` | `l2_data` | `offer` → `ask`. `qty` = `new_quantity × contract_size`. `ts_exch_ns` ← `event_time` (µs). `checksum` is null. |
| `funding` | REST product | `funding_rate` ← `funding_rate`, `index` ← `index_price`, `open_interest` = `open_interest × contract_size`, `mark` null, `funding_rate_predicted` null, `source = rest` |

**How we know `side` is the maker's side:** the AsyncAPI spec defines it as "The maker's
side of the trade". The live capture agrees. Comparing 10 trades at the touch with the
book at that moment, 9 had a `SELL` print at the ask or a `BUY` print at the bid, which
is a resting order being hit. Kraken's `side` is the taker's, so getting this backwards
would flip every Coinbase order-flow signal.

**Why trades need deduplication:** every reconnect replays the last 100 trades as a
snapshot, and some of those were already received on the previous connection.
`trade_id` is unique, so `normalize` keeps the first copy.

Coinbase timestamps are **microseconds**, so `ts_exch_ns` ends in `000`.

## Integrity checks (`normalize`)

| Check | How | Finding |
|---|---|---|
| Dropped messages | `sequence_num` must go up by exactly 1 on each connection. Any jump is a hole in **every** channel on that connection, which is one more reason for one connection per pipeline. | `sequence_gap` |
| Connection gaps | From `session_events`, the same as Kraken. | `disconnected` |
| Silence | No data frame for longer than expected. | `silent` |
| Trade ids | **Not usable for gaps.** IDs are unique but not consecutive (they're shared across products). | — |
| L2 checksum | **Not available.** Coinbase says `level2` guarantees delivery, and `sequence_num` covers the rest. | — |

## Config (`helix_config.yml`, coinbase section)

| Key | Default |
|---|---|
| `instruments` | `[BIP-20DEC30-CDE, ETP-20DEC30-CDE]` |
| `rest_poll_secs` | 60 |
| `stale_timeout_secs` | 10 |
| `reconnect_backoff` | 1 s doubling to 30 s, never gives up |

## Open items

1. **What does `funding_time` mean?** At 04:42 it read `04:00`, which looks like the most
   recent funding time, not the next one. Until it's confirmed, `next_funding_ns` stays
   null for Coinbase, and the raw response keeps the value.
2. **Is `funding_rate` a plain fraction per hour?** Live values are 0.000001 for BTC and
   0.000002 for ETH, against Kraken's 0.0000164. Confirm the unit before comparing the
   two venues.
3. **The CDE trading session** rolls at 22:00 UTC. It's marked 24/7, but maintenance
   windows would show up as `silent`. The REST poll stores `fcm_trading_session_details`
   in raw, so `normalize` can tell planned downtime from a real problem.
