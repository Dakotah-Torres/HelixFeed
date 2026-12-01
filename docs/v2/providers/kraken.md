# HelixFeed v2 · Kraken provider

How `helixfeed` talks to Kraken's Unified WebSocket (UWS), and how `normalize` turns each
message into the tables in [../schema.md](../schema.md).

> Status: **implemented** in the daemon (stage 3, `src/collector/kraken/`). The
> `normalize` half below is still design. Live-tested 2026-12-01: all 8 pipelines
> subscribed, level3 included. Before that it was a design draft, branch `v2`. Facts here come from Kraken's UWS docs, checked
> against a live capture on **2026-12-01**. Where the docs and the live API disagree, the
> live behaviour wins, and the disagreement is called out.

## Endpoints

| Endpoint | Channels we use | Auth |
|---|---|---|
| `wss://uws.kraken.com/v2/public` | `trade`, `book`, `ticker`, `instrument` (plus `status`, `heartbeat`, which arrive automatically) | none |
| `wss://uws.kraken.com/v2/private` | `level3` | token in the subscribe request |

⚠️ **Docs vs. live:** the `level3` page lists the public endpoint, but on the live API a
`level3` subscribe there is refused with `"request not permitted on this instance"`. On
`/v2/private`, the same request with a token from our API key (`GetWebSocketsToken`) is
**accepted**. Verified on quant-node on 2026-12-01: `success: true`, a snapshot, then
live `add` / `delete` updates for `PF_XBTUSD`.

Every subscribe must include `"asset_class": "derivatives"`.

## Instruments

| Canonical | `venue_symbol` | Price step | Quantity step | `contract_size` |
|---|---|---|---|---|
| `BTC-PERP` | `PF_XBTUSD` | 1 | 0.0001 | **1** |
| `ETH-PERP` | `PF_ETHUSD` | 0.1 | 0.001 | **1** |

`PF_` quantities are already in base units (XBT, ETH), so `contract_size` is 1. The
`instrument` channel documents `qty_min` as "in base currency", and live trades show
quantities like `0.0005`. Kraken calls bitcoin **XBT**; the canonical name uses BTC.

## One pipeline per (channel, instrument)

The same as v1: each pipeline opens its **own** connection, subscribes to one channel
for one instrument, and stamps every message with that connection's `session_id`.

```mermaid
sequenceDiagram
    participant P as pipeline
    participant DB as Postgres
    participant R as api.kraken.com
    participant K as UWS
    P->>DB: nextval(session_id_seq), session_events: connecting
    opt level3 only
        P->>R: POST /0/private/GetWebSocketsToken
        R-->>P: token (good for 15 min, fetched fresh on every connect)
    end
    P->>K: connect
    K-->>P: status (always the first message)
    P->>DB: session_events: connected
    P->>K: subscribe { channel, asset_class: derivatives, symbol, req_id }
    K-->>P: ack: success true or false
    P->>DB: session_events: subscribed / subscribe_error
    loop every frame
        K-->>P: snapshot / update / heartbeat
        P->>DB: raw_messages (verbatim)
    end
    Note over P,K: no frame for 10 s, close, or error → disconnected, reconnect with backoff
```

**Every frame goes to raw, unfiltered**: status, acks, errors and heartbeats included.
This fixes the v1 blind spot where subscribe errors silently disappeared. The daemon only
peeks at a frame's `channel` / `method` field so it can fill the `channel` column and
write `session_events`. It never parses the data itself.

**Stale timeout: 10 s** (v1 used 60 s). Kraken sends a `heartbeat` about every second
when nothing else is happening (18 in a 20 s live sample), so 10 s of silence means the
connection is dead.

## Messages (live samples)

**Subscribe ack** (one per symbol):

```json
{"method":"subscribe","req_id":2,"result":{"channel":"book","depth":10,"snapshot":true,"symbol":"PF_XBTUSD"},"success":true,"time_in":"2026-12-01T04:36:36.420450Z","time_out":"2026-12-01T04:36:36.420578Z"}
```

**Subscribe error:** the same shape, with `"success":false` and an `error` string, e.g.
`"Unknown symbol: PF_NOPE"`.

**Status** (the first frame on every connection; it has fields the docs don't list):

```json
{"channel":"status","type":"update","data":[{"api_version":"v2","connection_id":1796099796257770667,"futures_exchange":"online","spot_exchange":"online","emergency":[],"upcoming_maintenance":[],"version":"1.15.0"}]}
```

**Trade:** one trade per message in practice, with nanosecond timestamps:

```json
{"channel":"trade","type":"update","data":[{"symbol":"PF_XBTUSD","side":"sell","price":60487,"qty":0.0005,"ord_type":"limit","trade_id":113196979,"timestamp":"2026-12-01T04:36:41.313976466Z"}]}
```

**Book (L2):**

```json
{"channel":"book","type":"update","data":[{"symbol":"PF_XBTUSD","checksum":4234495091,"timestamp":"2026-12-01T04:36:36.611581961Z","bids":[{"price":60482,"qty":0.0801}],"asks":[]}]}
```

**Ticker** (once a second; the funding fields aren't in the docs):

```json
{"channel":"ticker","type":"update","data":[{"symbol":"PF_XBTUSD","timestamp":"2026-12-01T04:36:37.000939814Z","bid":60487,"ask":60488,"last":60488,"mark":60484,"index":60476,"premium":0.018602,"open_interest":2315.5445,"funding_rate":0.991674875431875047,"funding_rate_prediction":1.160623010750686745,"relative_funding_rate":0.0000163911875,"relative_funding_rate_prediction":0.0000191787666,"next_funding_rate_time":"2026-12-01T05:00:00.000000000Z","…":"…"}]}
```

**Level3** (live, from `/v2/private`). On futures, `order_id` is a **UUID**, not the
`O…-…-…` style shown in the spot docs, so it's stored as text:

```json
{"channel":"level3","type":"update","data":[{"symbol":"PF_XBTUSD","checksum":1316910777,"timestamp":"2026-12-01T04:41:45.349652272Z","bids":[{"event":"delete","order_id":"a35ab6df-a042-4edb-9698-ee2f7f5c9edf","limit_price":60388,"order_qty":0.0170,"timestamp":"2026-12-01T04:41:45.349652272Z"}],"asks":[]}]}
```

The `status` message on `/v2/private` also has a `margin` field.

## Mapping to normalized tables (`normalize`)

| Normalized | Kraken source | Notes |
|---|---|---|
| `trades` | `trade` | `side` is the **taker** side, so it maps straight to aggressor `side`. `trade_id` → `trade_id`. |
| `book_l2` | `book` | One row per entry in `bids` / `asks`. `type` → `update_type`. `qty: 0` = level removed. `checksum` is copied to every row from that message. |
| `orders_l3` | `level3` | One row per order event. A snapshot's orders get `event = add`. |
| `funding` | `ticker` | `funding_rate` ← **`relative_funding_rate`**, `funding_rate_predicted` ← `relative_funding_rate_prediction`, `mark`, `index`, `open_interest`, `next_funding_ns` ← `next_funding_rate_time`, `source = ws_ticker` |

**Why `relative_funding_rate`:** Kraken's `funding_rate` is in **USD per contract**
(live: 0.9917 ÷ mark 60485 = 0.0000164, which is exactly `relative_funding_rate`). The
relative value is a plain fraction per hour, the same unit Coinbase uses, so the two
venues compare directly.

`ts_exch_ns` comes from each item's `timestamp` (or the message's `timestamp` for L3).
Kraken sends nanoseconds, so nothing is lost.

## Integrity checks (`normalize`)

| Check | How | Finding |
|---|---|---|
| Trade id gaps | `trade_id` is a sequence **per instrument**. Within a session, each id should be the last + 1. Live sample: ETH 76758011 → 76758021 with no gaps. | `trade_id_gap` |
| L2 checksum | Rebuild the top 10 levels after each message and compute the CRC32 (below). Compare it to `checksum`. | `checksum_mismatch` |
| L3 checksum | Same idea, order by order within each level (also checks queue priority). | `checksum_mismatch` |
| Connection gaps | From `session_events`: time between `disconnected` and the next session's snapshot. | `disconnected` |
| Silence | No data message for an instrument for longer than expected. | `silent` |

At a session boundary, the book resets from the new snapshot, and trade ids restart
checking from the new session's first trade. A jump across a reconnect is recorded as
`disconnected`, not as a gap.

### Checksum algorithm (L2 and L3)

1. Asks, the top 10 levels low → high. For each level (for L3, each order in the level):
   take `price` and `qty` **as the original text**, remove the `.`, strip leading zeros,
   and append price then qty.
2. Bids, the top 10 levels high → low, the same way.
3. `crc32(asks + bids)` as an unsigned 32-bit integer.

**Verified live, and it's why raw is stored as text:** the `PF_XBTUSD` snapshot above
gives `3850022283` from the raw text, matching Kraken. Parse the numbers as floats first,
and you get `481270355`. Float parsing loses the formatting the checksum depends on, so
`normalize` reads price and qty strings straight from the `payload` text.

### Level3 quirks for research

- **The book window creates synthetic adds.** When a price level leaves the subscribed
  depth, every order at the next level arrives as an `add`, even though those orders were
  already resting. You can spot them: the order's `timestamp` (when it was placed or last
  amended) is earlier than the message's `timestamp`. `normalize` keeps both timestamps.
- After each message, trim the book to the subscribed depth. Kraken doesn't send deletes
  for levels that fall out of range.
- L3 excludes hidden iceberg size, untriggered stops and in-flight orders.

## Config (`helix_config.yml`, kraken section)

| Key | Default | Notes |
|---|---|---|
| `instruments` | `[PF_XBTUSD, PF_ETHUSD]` | |
| `book_depth` | 100 | One of 10, 25, 100, 500, 1000 |
| `level3_depth` | 100 | One of 10, 100, 1000. Deeper means fewer synthetic adds but more data. Subscribe costs 5 / 25 / 100 rate points per symbol, against a limit of 200 per second. |
| `stale_timeout_secs` | 10 | |
| `reconnect_backoff` | 1 s doubling to 30 s, never gives up | Exchanges don't replay, so the daemon keeps trying. |

## Open items

1. ~~Verify that a level3 token works on `/v2/private`~~ **Verified 2026-12-01.**
2. **No trade snapshot was sent** even with `snapshot: true` (the docs say 50 trades).
   That's harmless, since we only need trades from connect onward, but worth knowing.
3. Choose `book_depth` / `level3_depth` after measuring one day's volume.
4. **Volume is far above the plan (measured 2026-12-01, 40 s live, depth 100 for both,
   BTC + ETH):**

   | Pipeline | msgs/s | GB/day of payload text |
   |---|---|---|
   | book | ~990 | ~15.6 |
   | level3 | ~990 | ~26.9 |
   | ticker + trade | ~7 | ~0.1 |

   On disk, a raw row costs about **381 bytes**, and the payload is **not compressed**:
   Postgres only compresses values over about 2 KB, and these average 249 bytes. That
   works out to about **66 GB/day** in Postgres, against the 3.5 GB/day that the disk plan
   in [../overview.md](../overview.md) assumed. Seven days of retention wouldn't fit on
   the internal disk. A 40 s sample at one hour of the day is only a first estimate.
   **Decided 2026-12-01:** raw retention drops to 1 day, and older data lives only as
   Parquet (overview.md, open decision 1). Depth stays at 100.
