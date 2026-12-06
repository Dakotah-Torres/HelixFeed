# HelixFeed v2 · Data reference

Keep this page open while you build anything that reads HelixFeed data. It covers how to
connect, how the tables relate, and what every field inside a payload is. For **why**
things are shaped this way, see [schema.md](schema.md).

> Status: describes what's **live on quant-node** since 2026-12-06 (raw layer, stages 1–4).
> The Parquet datasets (`normalize`, `derive`, `archive`) aren't built yet; their planned
> columns are in [schema.md](schema.md#parquet-external-disk-then-r2).

## Connecting

| Setting | Value |
|---|---|
| Host | `localhost` (on quant-node) |
| Port | `5434` (cluster `17/v2`, not v1's 5433) |
| Database | `helixfeed_v2` |
| User | `helixfeed` |
| Password | `HELIX_DB_PASSWORD` in `~/secrets/helixfeed-v2.env` |

```bash
psql -h localhost -p 5434 -U helixfeed helixfeed_v2
```

```python
# Python (psycopg 3). Read the password from the environment, never from code.
import os, psycopg
conn = psycopg.connect(host="localhost", port=5434, dbname="helixfeed_v2",
                       user="helixfeed", password=os.environ["HELIX_DB_PASSWORD"])
```

⚠️ **Postgres only holds about the last 1–2 days** (`raw_retention_days: 1`). Research
over longer periods reads the Parquet archive, not Postgres.

## How the tables relate

```mermaid
erDiagram
    instruments    ||--o{ raw_messages       : "venue + instrument"
    session_events }o--o{ raw_messages       : "session_id"
    raw_messages   }o--o{ day_status         : "day + venue"
    raw_messages   }o--o{ integrity_findings : "day + venue + instrument + channel"

    raw_messages {
        date   day        PK "UTC day of recv_ns, partition key"
        bigint seq        PK "insert order"
        bigint recv_ns       "our clock, ns since epoch"
        bigint session_id    "which connection"
        text   venue         "kraken | coinbase"
        text   source        "ws | rest"
        text   channel       "nullable"
        text   instrument    "nullable, BTC-PERP | ETH-PERP"
        text   payload       "exact JSON received"
    }
    session_events {
        bigint session_id    "one per connection attempt"
        bigint ts_ns         "our clock"
        text   venue
        text   source        "ws | rest"
        text   channel
        text   instrument
        text   event         "connecting ... poll_error"
        text   detail        "nullable"
    }
    instruments {
        text   venue          PK
        text   venue_symbol   PK "PF_XBTUSD, BIP-20DEC30-CDE"
        text   instrument        "canonical name"
        float8 contract_size     "base units per contract"
        float8 tick_size
    }
    day_status {
        date        day      PK
        text        venue    PK
        text        step     PK "normalize | derive | archive"
        text        status      "ok | failed"
        timestamptz finished_at
        bigint      rows_in
        bigint      rows_out
        text        detail
    }
    integrity_findings {
        date   day
        text   venue
        text   instrument
        text   channel
        text   kind       "trade_id_gap | checksum_mismatch | ..."
        bigint start_ns
        bigint end_ns
        jsonb  detail
    }
```

**These are join keys, not foreign keys.** Postgres enforces none of them: `raw_messages`
is partitioned, and a session has no table of its own, just a sequence. Join on the
columns shown above.

| Join | On | Use it for |
|---|---|---|
| `raw_messages` ↔ `session_events` | `session_id` | Which connection a message came from. A new session starts with a new snapshot, so **reset your book at every new `session_id`**. |
| `raw_messages` ↔ `instruments` | `venue`, `instrument` | `contract_size` to convert Coinbase sizes to coins. |
| `raw_messages` ↔ `day_status` | `day`, `venue` | Whether a day has been processed yet. Empty until the batch jobs exist. |
| `raw_messages` ↔ `integrity_findings` | `day`, `venue`, `instrument`, `channel`, `recv_ns` between `start_ns` and `end_ns` | Skip time windows with holes. Empty until `normalize` exists. |

## Types and conventions

| Thing | Type | Notes |
|---|---|---|
| Any `*_ns` column | `BIGINT` | Nanoseconds since 1970-01-01 UTC. To read it: `to_timestamp(recv_ns / 1e9)`. |
| `day` | `DATE` | UTC. Always filter on it: it picks the partition. |
| `payload` | `TEXT` | Valid JSON. Cast with `payload::jsonb` **to read**. Never store it re-encoded: Kraken's checksum needs the original text. |
| Times inside payloads | `TEXT` (RFC 3339) | Kraken: 9 decimal places (ns). Coinbase: `timestamp` has 9, `event_time` / `time` have 6 (µs). |
| `instrument` | `TEXT` | `BTC-PERP` / `ETH-PERP` on both venues. The exchange's own name is inside the payload. |

**Every query on `raw_messages` should filter on `day`.** It has no indexes except the
primary key `(day, seq)`, so anything else is a full scan of the day. The newest rows are
cheap through `ORDER BY seq DESC LIMIT n`.

## What's in `payload`

The `channel` column tells you which shape to expect. Each table below lists the fields
inside one message, as JSON paths.

### Gotchas that apply to everything

1. **Kraken sends numbers, Coinbase sends strings.** `46660` vs `"46670"`. Parse both
   as decimals, not floats, if you need exact values.
2. **Coinbase sizes are contracts.** Multiply by `instruments.contract_size`
   (BTC 0.01, ETH 0.1). Kraken sizes are already in coins.
3. **Coinbase trade `side` is the maker's side.** The aggressor is the **opposite**.
   Kraken's `side` is the aggressor.
4. **One row can hold several updates.** Explode `data[]`, `bids[]`, `asks[]`,
   `events[]`, `updates[]`, `trades[]`.
5. **Not every row in a data channel is data.** Kraken's subscribe ack is stored under
   the channel it confirms, and Coinbase errors too. Keep only rows whose `type` is
   `snapshot` or `update` (Kraken) or whose `events[].type` is (Coinbase).

### Kraken (`venue = 'kraken'`)

Every data message: `{"channel": …, "type": "snapshot" | "update", "data": [ … ]}`.

**`trade`**: one entry in `data[]` per fill.

| Path | JSON type | Meaning |
|---|---|---|
| `data[].symbol` | string | `PF_XBTUSD` / `PF_ETHUSD` |
| `data[].side` | string | `buy` / `sell`, **aggressor** |
| `data[].price` | number | USD |
| `data[].qty` | number | Coins |
| `data[].ord_type` | string | `limit` / `market` |
| `data[].trade_id` | integer | Increases by 1. A jump inside a session is a missed trade; across a reconnect it's expected. |
| `data[].timestamp` | string | Exchange time, ns |

**`book`**: aggregated price levels, depth 100.

| Path | JSON type | Meaning |
|---|---|---|
| `type` | string | `snapshot` (full book, first message of a session) / `update` |
| `data[].symbol` | string | |
| `data[].bids[]`, `data[].asks[]` | array | `{price: number, qty: number}`. `qty: 0` = level removed. |
| `data[].checksum` | integer | CRC32 of the top 10 levels **as text**. See [providers/kraken.md](providers/kraken.md). |
| `data[].timestamp` | string | Exchange time, ns |

**`level3`**: order by order, depth 100.

| Path | JSON type | Meaning |
|---|---|---|
| `type` | string | `snapshot` / `update` |
| `data[].bids[]`, `data[].asks[]` | array | One order event each, fields below |
| `…[].event` | string | `add` / `modify` / `delete`. Absent in snapshots: treat as `add`. |
| `…[].order_id` | string | UUID |
| `…[].limit_price` | number | USD |
| `…[].order_qty` | number | Coins |
| `…[].timestamp` | string | Exchange time, ns |
| `data[].checksum` | integer | Same idea as `book`, order by order |

**`ticker`**: about once a second.

| Path | JSON type | Meaning |
|---|---|---|
| `data[].bid`, `ask`, `last` | number | USD |
| `data[].mark`, `index` | number | Mark and index price |
| `data[].premium` | number | |
| `data[].open_interest` | number | Coins |
| `data[].relative_funding_rate` | number | **Use this one.** Fraction per funding period. |
| `data[].relative_funding_rate_prediction` | number | Predicted next rate, same unit |
| `data[].funding_rate` | number | ⚠️ USD per contract, not a fraction |
| `data[].next_funding_rate_time` | string | |
| `data[].volume`, `volume_quote` | number | 24 h, coins / USD |
| `data[].open`, `high`, `low` | number | 24 h |
| `data[].suspended` | boolean | |

**`heartbeat`**: `{"channel":"heartbeat"}`, no fields, `instrument` NULL.

**`status`**: first message on every connection. `data[].connection_id`,
`futures_exchange` (`online`…), `upcoming_maintenance[]`. `instrument` NULL.

### Coinbase (`venue = 'coinbase'`)

Every WebSocket message: `{"channel": …, "timestamp": string, "sequence_num": integer, "events": [ … ]}`.
`sequence_num` counts **per connection** and must go up by exactly 1. A jump is a hole.

**`l2_data`** (subscribed as `level2`): full-depth book.

| Path | JSON type | Meaning |
|---|---|---|
| `events[].type` | string | `snapshot` / `update` |
| `events[].product_id` | string | `BIP-20DEC30-CDE` / `ETP-20DEC30-CDE` |
| `events[].updates[].side` | string | `bid` / `offer` (= ask) |
| `events[].updates[].price_level` | string | USD |
| `events[].updates[].new_quantity` | string | **Contracts**, the new total at that level. `"0"` = removed. |
| `events[].updates[].event_time` | string | Exchange time, µs |

**`market_trades`**: batched every 250 ms. A new session starts with the last 100
trades, some already seen, so **dedupe on `trade_id`**.

| Path | JSON type | Meaning |
|---|---|---|
| `events[].type` | string | `snapshot` / `update` |
| `events[].trades[].trade_id` | string | Unique per product |
| `events[].trades[].price` | string | USD |
| `events[].trades[].size` | string | **Contracts** |
| `events[].trades[].side` | string | `BUY` / `SELL`, ⚠️ **maker** side |
| `events[].trades[].time` | string | Exchange time, µs |

**`heartbeats`**: `events[].heartbeat_counter` (integer), `instrument` NULL. Every
Coinbase connection has its own, so use `session_id` to tell them apart.

**`subscriptions`**: the subscribe replies. Not market data.

**`product`** (`source = 'rest'`, every 60 s): the REST product endpoint. Every value is a
**string**.

| Path | Meaning |
|---|---|
| `product_id` | |
| `price` | Last price, USD |
| `future_product_details.funding_rate` | Fraction per hour (to be confirmed, coinbase.md open item 2) |
| `future_product_details.funding_time` | Probably the **last** funding time (open item 1) |
| `future_product_details.open_interest` | **Contracts** |
| `future_product_details.index_price` | USD. There's no mark price. |
| `future_product_details.contract_size` | Same as `instruments.contract_size` |

## Recipes

Kraken trades for one instrument, as typed columns:

```sql
SELECT r.recv_ns,
       (t ->> 'timestamp')::timestamptz AS ts_exch,
       t ->> 'side'                     AS aggressor,
       (t ->> 'price')::numeric         AS price,
       (t ->> 'qty')::numeric           AS qty,
       (t ->> 'trade_id')::bigint       AS trade_id
FROM raw_messages r,
     jsonb_array_elements(r.payload::jsonb -> 'data') AS t
WHERE r.day = '2026-12-06'
  AND r.venue = 'kraken' AND r.channel = 'trade' AND r.instrument = 'BTC-PERP'
  AND r.payload::jsonb ->> 'type' IN ('snapshot', 'update');
```

Coinbase trades in coins, with the aggressor side flipped:

```sql
SELECT DISTINCT ON (t ->> 'trade_id')
       (t ->> 'time')::timestamptz                       AS ts_exch,
       CASE t ->> 'side' WHEN 'BUY' THEN 'sell' ELSE 'buy' END AS aggressor,
       (t ->> 'price')::numeric                          AS price,
       (t ->> 'size')::numeric * i.contract_size::numeric AS qty
FROM raw_messages r
JOIN instruments i ON i.venue = r.venue AND i.instrument = r.instrument,
     jsonb_array_elements(r.payload::jsonb -> 'events') AS e,
     jsonb_array_elements(e -> 'trades')                AS t
WHERE r.day = '2026-12-06'
  AND r.venue = 'coinbase' AND r.channel = 'market_trades' AND r.instrument = 'BTC-PERP'
ORDER BY t ->> 'trade_id';
```

Every connection a feed had today, and how long each lasted:

```sql
SELECT session_id, venue, channel, instrument,
       to_timestamp(min(ts_ns) / 1e9) AS started,
       to_timestamp(max(ts_ns) / 1e9) AS last_event,
       string_agg(event, ' → ' ORDER BY ts_ns) AS story
FROM session_events
WHERE ts_ns >= extract(epoch FROM date '2026-12-06') * 1e9
GROUP BY 1, 2, 3, 4
ORDER BY 2, 3, 4, 1;
```

⚠️ These scan the whole day's partition, and Kraken book and level3 alone are
over 100M rows a day each. A `recv_ns` window doesn't help (there's no index on it). For a
quick look at book data, start from `ORDER BY seq DESC LIMIT n`; for real work, use the
Parquet datasets once they exist.
