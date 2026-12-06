# HelixFeed v2 · Overview

v2 is a breaking rewrite of HelixFeed. It collects **research-grade crypto perpetual
futures data** from two venues. This page covers the big picture: what we collect, which
program does which job, how data moves, and the storage layers. Later pages go into the
detailed schema, each provider, and the integrity checks.

> Status: the collector (`helixfeed`, `migrate`, `partitions`) is **live on quant-node since
> 2026-12-06**. `normalize`, `derive`, `archive` and monitoring are still designs.

## Why futures, why two venues

The research is a CME-futures analog. It needs liquidity that sits **in one place**, and
spot crypto liquidity is spread across chains and venues. Perpetual futures liquidity is
centralized on each exchange.

| Role | Venue | Feeds | Why |
|---|---|---|---|
| **Training / research set** | Kraken futures | trades, L2 book, **L3 order-by-order**, ticker (funding, mark, index, OI) | The only venue where we get order-level data |
| **Out-of-sample validation** | Coinbase US futures (CDE) | trades, L2 book, funding via REST | Did it behave the way the Kraken data predicted? |

**Instruments to start with:** BTC and ETH perpetuals.

| Canonical | Kraken | Coinbase | Coinbase contract size |
|---|---|---|---|
| `BTC-PERP` | `PF_XBTUSD` | `BIP-20DEC30-CDE` | 0.01 BTC |
| `ETH-PERP` | `PF_ETHUSD` | `ETP-20DEC30-CDE` | 0.1 ETH |

Contract sizes differ by venue, so every normalized quantity is stored in **base units**
(BTC, ETH), never in contracts.

## Sources

| Venue | Endpoint | Channels |
|---|---|---|
| Kraken | `wss://uws.kraken.com/v2/public` (Unified WS, `asset_class: derivatives`) | `trade`, `book`, `level3` (token required), `ticker`, `status` |
| Coinbase | `wss://advanced-trade-ws.coinbase.com` | `market_trades`, `level2`, `heartbeats` |
| Coinbase | `GET https://api.coinbase.com/api/v3/brokerage/market/products/{id}`, every 60 s | funding rate, funding time, open interest, index price |

## Separation of concerns

Same rule as v1: **one program per job.** Programs never call each other. Each one reads
its input from storage, writes its output to storage, and records that it finished. When
something breaks, the table below tells you which program to look at.

| Program | Runs | Only job | Reads | Writes |
|---|---|---|---|---|
| `helixfeed` | always on | Collect. Receive every message and store it verbatim. | exchanges | raw (Postgres), session events (Postgres) |
| `normalize` | daily | Turn one closed raw day into flat event tables. Detect gaps and checksum failures. | raw day | normalized Parquet, integrity findings |
| `derive` | daily, after `normalize` | Build research datasets from normalized events. | normalized Parquet | research Parquet |
| `archive` | daily | Export a closed raw day to zstd Parquet and upload all finished files to R2. | raw day, Parquet | R2 |
| `partitions` | daily | Create upcoming raw day partitions. Drop a day only after it's archived **and** normalized. | day status | Postgres partitions |
| `rebuild` | manual | Re-run `normalize` / `derive` for a past day from the R2 raw export. | R2 | normalized + research Parquet |
| `migrate` | manual, before a deploy | Apply new schema migrations. No other program changes the schema. | `migrations/` | Postgres schema |
| monitoring | always on | Show health and alert. Not our code: Prometheus, exporters and Grafana. See [monitoring.md](monitoring.md). | `helixfeed` `/metrics`, exporters, small Postgres tables | dashboards, alerts |

**Why `derive` is separate from `normalize`:** a bug in a bar or snapshot calculation can
never damage the event tables. You fix it and re-run `derive` alone.

**Why the daemon only collects:** it's the only program that loses data if it's down.
Exchanges don't replay. Anything that can be computed later from raw (parsing, gap
detection, checksum checks) happens in a batch job, so it can't crash collection.

Inside `helixfeed`, each `(venue, instrument, channel)` stays its own independent
pipeline, the same as v1. Each venue gets its own module folder, so Kraken code and
Coinbase code never mix.

## How data moves

```mermaid
flowchart LR
    KR(["Kraken UWS"]) --> D
    CB(["Coinbase WS"]) --> D
    CBR(["Coinbase REST<br/>every 60 s"]) --> D
    D["helixfeed"] --> RAW[("raw<br/>Postgres, one partition per day")]
    D --> SES[("session events<br/>Postgres")]
    RAW --> N["normalize"] --> NP[/"normalized Parquet"/]
    N --> INT[("integrity findings<br/>Postgres")]
    NP --> DV["derive"] --> RP[/"research Parquet"/]
    RAW --> A["archive"] --> R2(["Cloudflare R2"])
    NP --> A
    RP --> A
```

The daemon only ever **appends**. Every batch job works on **closed** days, which never
change again, so a batch job can't race the live feed.

### Hand-offs: the `day_status` table

Each batch job writes one row when it finishes a `(venue, day)`. The next job checks
that table before it starts. It's how the jobs coordinate without calling each other,
and it's the first thing to look at when a day seems to be missing.

```mermaid
stateDiagram-v2
    [*] --> collecting: day starts
    collecting --> closed: day ends
    closed --> normalized: normalize OK
    closed --> archived: archive OK
    normalized --> derived: derive OK
    derived --> droppable: archived too
    archived --> droppable: normalized + derived too
    droppable --> [*]: partitions drops it
```

## Storage layers

| Layer | Where | Holds | Rule |
|---|---|---|---|
| **Raw** | Postgres, one partition per day, then R2 | Every WS message and REST response exactly as received, including status, acks and errors, plus our receive time. | Never edited. Everything else can be rebuilt from it. |
| **Integrity** | Postgres | **Session events** written live (connect, disconnect, subscribe ack or error) and **findings** from `normalize` (sequence gaps, checksum failures). | Research queries use it to skip time windows with holes. |
| **Normalized** | Parquet, then R2 | Flat event tables, one row per change (below). | Derived from raw. Safe to delete and rebuild. |
| **Research** | Parquet, then R2 | Datasets built for analysis: BBO, book snapshots, bars. | Derived from normalized. Safe to delete and rebuild. |

**Why Parquet for research data:** one day of BTC L3 is tens of millions of rows. Parquet
stores data by column, so a query that only needs `price` reads only the price column.
It compresses 5 to 10 times. Postgres keeps the jobs it's good at: live intake,
integrity, and hand-off bookkeeping.

### Normalized tables: one row = one change

Every table shares `venue`, `instrument` (`BTC-PERP`), `ts_exch_ns` and `ts_recv_ns`
(nanoseconds since the Unix epoch), and base-unit quantities. No JSON columns.

| Table | One row = | Extra columns |
|---|---|---|
| `trades` | one fill | trade_id, price, qty, aggressor side |
| `book_l2` | one price level changing | is_snapshot, side, price, qty (0 = level removed) |
| `orders_l3` | one order event (Kraken only) | order_id, event (add / modify / delete), side, price, qty |
| `funding` | one funding reading | funding_rate, mark, index, open_interest, next_funding_ns |

### Research datasets: built once a day

| Dataset | One row = |
|---|---|
| `bbo` | best bid or best ask changing |
| `book_top10_1s` | top 10 levels each side, once per second |
| `bars_1m` | one minute of OHLCV + VWAP from trades |

### File layout

The folder names hold venue, instrument and date. A query only opens the files it
needs:

```
normalized/trades/venue=kraken/instrument=BTC-PERP/date=2026-12-01/part-0.parquet
research/bbo/venue=coinbase/instrument=ETH-PERP/date=2026-12-01/part-0.parquet
```

```python
pl.scan_parquet("normalized/trades/venue=*/instrument=BTC-PERP/date=2026-12-*/*.parquet")
```

## What v1 taught us

Each of these is a real v1 problem, and the v2 design fixes it on purpose.

| v1 problem | v2 design |
|---|---|
| The normalizer searched one 169 GB table for rare rows with no index, so each batch took an hour and the queue never emptied. | The **raw table is partitioned by day**. A batch job processes one whole closed partition, so there's no searching and no rare-row filter. |
| Deleting processed rows left dead space that never went back to disk. | Once a day is finished, **the whole partition is dropped**. That frees its space instantly; `DELETE` doesn't. |
| The normalizer ran against a live, growing queue, so it could chase new rows forever. | Batch jobs only touch **closed** days, which never change. |
| Book and L3 rows were JSON arrays, and lost their `snapshot` / `update` type. | **One flat row per change**, and the event type is kept. |
| Postgres `timestamptz` only goes down to microseconds, but Kraken L3 timestamps are in nanoseconds. | Timestamps are stored as **nanoseconds since the Unix epoch** (`BIGINT` / Int64). |
| Parquet files were uncompressed. | Parquet is written with **zstd** compression. |
| Subscribe errors and status messages were dropped silently. | They go to raw, and the daemon records them as session events. |
| The database lived on a USB 2.0 disk that dropped out twice. | The v2 database disk is chosen before go-live. See open decisions below. |

## Open decisions

These get settled one at a time, in this order:

1. ~~**Raw retention**~~ **Decided (changed 2026-12-01):** a raw day stays in Postgres for
   **1 day** after it's archived and normalized. Postgres only ever holds today plus
   yesterday. Everything older lives as zstd Parquet (the `archive` export, plus the
   normalized and research layers), and research reads the Parquet. It's a config value,
   `raw_retention_days`, read by `partitions`. Older days are re-run from the R2 export.
   *Why it changed:* the first live run measured about 66 GB/day in Postgres, not the
   3.5 GB/day from v1 (see open item 4 in [providers/kraken.md](providers/kraken.md)).
   At that rate, 7 days would need about 460 GB.
2. ~~**Disks**~~ **Decided:**
   - **v2 Postgres** runs as its own cluster (`v2`, port 5434) on the **internal SATA
     disk**. That disk carries the live path, so it gets the most reliable disk. With
     1-day retention it peaks at about **2 days of raw, around 130 GB**, just before
     `partitions` drops the older day. That's about 65% of the 204 GB free.
   - **Parquet** goes on the external P310 (`/mnt/helix_data`). Only batch jobs write
     there, and a failed batch is re-run.
   - **The one way the internal disk fills** is a stuck batch job blocking drops, so
     the disk alerts in [monitoring.md](monitoring.md) watch for it. At 66 GB/day, one stuck day takes the disk to about 97%,
     so that alert matters.
   - Sizes come from a single 40 s sample (Kraken only, depth 100). Re-check after
     v2's first full day, and again once Coinbase is added.
3. ~~**Provider dispatch**~~ **Carried over from v1:** dynamic dispatch with `async-trait`
   (`Vec<Box<dyn Provider>>`), because new venues get added whenever they're needed, with
   no fixed plan. See [../provider-pattern.md](../provider-pattern.md).

Next: the detailed schema (Postgres tables and Parquet columns) in `schema.md`.
