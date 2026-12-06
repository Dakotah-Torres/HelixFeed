# HelixFeed v2 · Schema

Every table and every Parquet column in v2, which program writes it, and why it's shaped
the way it is. Read [overview.md](overview.md) first for the programs and layers.

> Status: the Postgres tables are **live** (stages 1–4). The Parquet datasets are still a
> design. For connecting, join keys and payload fields, see [data-reference.md](data-reference.md).

## Conventions

| Rule | Why |
|---|---|
| **Times are `BIGINT` nanoseconds since the Unix epoch (UTC)**, named `*_ns`. | Kraken L3 uses nanoseconds, and Postgres `timestamptz` stops at microseconds. |
| **Days are UTC dates.** A "day" always means `00:00` to `24:00` UTC. | Partitions, Parquet folders and `day_status` all use the same boundary. |
| **`instrument` is the canonical name** (`BTC-PERP`). `venue_symbol` is the exchange's own name. | One name works across venues. |
| **Normalized quantities are in base units** (BTC, ETH). | Contract sizes differ by venue. |
| **Every derived row points back to its raw row** through `raw_seq`. | When a number looks wrong, you can find the exact message it came from. |

## Postgres (cluster `v2`, port 5434, internal disk)

```mermaid
erDiagram
    instruments ||--o{ raw_messages : "instrument"
    session_events ||--o{ raw_messages : "session_id"
    raw_messages ||--o{ integrity_findings : "found in day"
    day_status }o--|| raw_messages : "tracks each day"

    raw_messages {
        date day PK "partition key"
        bigint seq PK
        bigint recv_ns
        bigint session_id
        text venue
        text source
        text channel
        text instrument
        text payload
    }
    session_events {
        bigint session_id
        bigint ts_ns
        text venue
        text channel
        text instrument
        text event
        text detail
    }
    integrity_findings {
        date day
        text venue
        text instrument
        text channel
        text kind
        bigint start_ns
        bigint end_ns
        jsonb detail
    }
    day_status {
        date day PK
        text venue PK
        text step PK
        text status
        timestamptz finished_at
        bigint rows_in
        bigint rows_out
        text detail
    }
    instruments {
        text venue PK
        text venue_symbol PK
        text instrument
        float8 contract_size
        float8 tick_size
    }
```

### `raw_messages`: written by `helixfeed`

One row per message received, exactly as it arrived. It's split into **one partition
per UTC day**.

| Column | Type | Notes |
|---|---|---|
| `day` | `DATE` | UTC day of `recv_ns`. The **partition key**, set by the daemon. |
| `seq` | `BIGINT` identity | Insert order. `(day, seq)` is the primary key. |
| `recv_ns` | `BIGINT` | Our clock when the message was read off the socket. |
| `session_id` | `BIGINT` | Which connection it came in on (see `session_events`). |
| `venue` | `TEXT` | `kraken` / `coinbase` |
| `source` | `TEXT` | `ws` / `rest` |
| `channel` | `TEXT` | `trade`, `book`, `level3`, `ticker`, `status`, … `NULL` if the daemon can't tell. |
| `instrument` | `TEXT` | Canonical name. `NULL` for messages that aren't about one instrument (status, heartbeats). |
| `payload` | `TEXT`, lz4 | **The exact bytes received.** |

**Why `TEXT`, not `JSONB` like v1:** `JSONB` re-encodes the JSON. It drops whitespace and
duplicate keys, and it reorders keys. Kraken's L2 checksum is computed from prices and
quantities **as the exchange formatted them**, so we keep the original text.

⚠️ **Measured 2026-12-01: lz4 doesn't kick in for most rows.** Postgres only compresses
values larger than about 2 KB, and most messages are around 250 bytes. See open item 4
in [providers/kraken.md](providers/kraken.md).

**How partitions work:**

```sql
CREATE TABLE raw_messages (
    day        DATE   NOT NULL,
    seq        BIGINT GENERATED ALWAYS AS IDENTITY,
    recv_ns    BIGINT NOT NULL,
    session_id BIGINT NOT NULL,
    venue      TEXT   NOT NULL,
    source     TEXT   NOT NULL,
    channel    TEXT,
    instrument TEXT,
    payload    TEXT   NOT NULL COMPRESSION lz4,
    PRIMARY KEY (day, seq)
) PARTITION BY RANGE (day);

-- created ahead of time by `partitions`
CREATE TABLE raw_messages_20261201 PARTITION OF raw_messages
    FOR VALUES FROM ('2026-12-01') TO ('2026-12-02');

-- safety net: catches rows if a day's partition is missing, so inserts never fail
CREATE TABLE raw_messages_default PARTITION OF raw_messages DEFAULT;
```

- A query with `WHERE day = '2026-12-01'` reads **only that day's partition**. This is
  called *partition pruning*, and you'll see it in `EXPLAIN`.
- `partitions` creates the next 3 days ahead of time. If it ever falls behind, rows land
  in `raw_messages_default` instead of failing, and a Grafana alert fires if that partition is
  ever non-empty.
- When a day is finished, `partitions` runs `DROP TABLE raw_messages_20261201`. The space
  comes back immediately.
- **No extra indexes to start with.** `normalize` reads a whole day at a time. In the
  first week we'll check its queries with `EXPLAIN` and add an index only if a plan
  shows it's needed.

### `session_events`: written by `helixfeed`

One row per thing that happens to a connection. The daemon only appends. It never
updates.

| Column | Type | Notes |
|---|---|---|
| `session_id` | `BIGINT` | From the sequence `session_id_seq`. One id per connection attempt, also stamped on every raw row from that connection. |
| `ts_ns` | `BIGINT` | When it happened (our clock). |
| `venue`, `source`, `channel`, `instrument` | `TEXT` | What this connection is for. `source` is `ws` or `rest`. |
| `event` | `TEXT` | `connecting`, `connected`, `subscribed`, `subscribe_error`, `stale_timeout`, `disconnected`, `token_error`, `poll_error` (REST) |
| `detail` | `TEXT` | Error text, close code, URL, etc. |

**Why `session_id` is on raw rows:** a new connection starts with a new book snapshot.
`normalize` needs to know where one connection ends and the next begins, so it can reset
the book there instead of reporting a false gap.

### `integrity_findings`: written by `normalize`

Problems found in a closed day. When `normalize` re-runs a day, it replaces that day's
findings in the same transaction.

| Column | Type | Notes |
|---|---|---|
| `day`, `venue`, `instrument`, `channel` | | Where the problem is. |
| `kind` | `TEXT` | `trade_id_gap`, `checksum_mismatch`, `sequence_gap`, `disconnected`, `silent` (no messages for longer than expected) |
| `start_ns`, `end_ns` | `BIGINT` | The affected time window. |
| `detail` | `JSONB` | For example, expected vs. received trade id, or the `raw_seq` of the bad message. |

Research queries use this table to **skip or flag time windows** that have holes.

### `day_status`: written by every batch job

The hand-off table. One row per `(day, venue, step)`.

| Column | Type | Notes |
|---|---|---|
| `day`, `venue` | | Which day, which venue. |
| `step` | `TEXT` | `normalize`, `derive`, `archive` |
| `status` | `TEXT` | `ok` / `failed` |
| `finished_at` | `timestamptz` | When the step finished. |
| `rows_in`, `rows_out` | `BIGINT` | Raw messages read, rows written. A sudden drop is a clue. |
| `detail` | `TEXT` | Error text when `failed`. |

A day can be dropped when **every venue** has `ok` for all three steps **and** the day is
older than `raw_retention_days`. Raw partitions hold all venues together, so they're
dropped together.

### `instruments`: written by a migration (hand-edited)

Reference data that changes rarely.

| Column | Type | Notes |
|---|---|---|
| `venue`, `venue_symbol` | `TEXT` | e.g. `coinbase`, `BIP-20DEC30-CDE` |
| `instrument` | `TEXT` | `BTC-PERP` |
| `contract_size` | `float8` | Base units per contract: Kraken `PF_` = 1, `BIP` = 0.01, `ETP` = 0.1. To be checked in each provider's doc. |
| `tick_size` | `float8` | Smallest price step. |

The daemon's config says **what to subscribe to**. This table says **how to convert it**.
`normalize` reads it.

## Parquet (external disk, then R2)

**File settings for every dataset:** zstd compression, about 1M rows per row group,
column statistics on, and rows sorted by `ts_exch_ns`, then `raw_seq`. The statistics let
Polars and DuckDB skip row groups outside a query's time range.

**Folder layout:** `<layer>/<dataset>/venue=<v>/instrument=<i>/date=<YYYY-MM-DD>/part-0.parquet`

### Columns every dataset shares

| Column | Arrow type | Notes |
|---|---|---|
| `venue` | `Utf8` (dictionary) | Also in the folder path. |
| `instrument` | `Utf8` (dictionary) | Also in the folder path. |
| `ts_exch_ns` | `Int64` | The exchange's timestamp. **Use this one for research.** |
| `ts_recv_ns` | `Int64` | When we received it. Useful for latency studies. |
| `raw_seq` | `Int64` | Points to `raw_messages.seq` for this day. Rows from the same message share it. |

### Normalized: written by `normalize`

| Dataset | One row = | Extra columns |
|---|---|---|
| `trades` | one fill | `trade_id` Int64, `price` Float64, `qty` Float64, `side` Utf8 (aggressor: `buy` / `sell`) |
| `book_l2` | one price level changing | `update_type` Utf8 (`snapshot` / `update`), `side` Utf8 (`bid` / `ask`), `price` Float64, `qty` Float64 (0 = level removed), `checksum` UInt32 (Kraken, nullable) |
| `orders_l3` | one order event (Kraken) | `update_type` Utf8, `event` Utf8 (`add` / `modify` / `delete`), `order_id` Utf8, `side` Utf8, `price` Float64, `qty` Float64 |
| `funding` | one funding reading | `funding_rate` Float64, `funding_rate_predicted` Float64?, `mark` Float64? (Kraken only), `index` Float64, `open_interest` Float64 (base units), `next_funding_ns` Int64?, `source` Utf8 (`ws_ticker` / `rest`) |

`?` means nullable: the field doesn't exist on every venue.

**Why `Float64` for prices:** it's what Polars, NumPy and every stats library want. The
exact original strings are still in raw, if you ever need exact decimals.

### Research: written by `derive`

| Dataset | One row = | Columns (on top of the shared ones) |
|---|---|---|
| `bbo` | best bid or best ask changing | `bid_px`, `bid_qty`, `ask_px`, `ask_qty`, `in_gap` |
| `book_top10_1s` | one second | `bid_px_0`…`bid_px_9`, `bid_qty_0`…`bid_qty_9`, the same for `ask_*`, `in_gap` |
| `bars_1m` | one minute | `open`, `high`, `low`, `close`, `volume`, `buy_volume`, `sell_volume`, `vwap`, `trade_count`, `in_gap` |

- **`in_gap`** (Boolean) is `true` when the row overlaps an `integrity_findings` window.
  It brings the integrity check into the research data, so filtering out bad windows is
  just `filter(~in_gap)`.
- **Book snapshots use wide columns** (`bid_px_0` … `bid_px_9`) instead of lists, because
  wide columns are the easiest shape to work with in Polars and pandas.
- **What `ts_exch_ns` means here:** in `bars_1m` it's the **start** of the minute, the
  usual convention for bars. In `book_top10_1s` it's the **instant** the snapshot shows,
  meaning the book as it stood at that exact second. `raw_seq` is the last raw message
  that went into the row.
