# HelixFeed v2 · Collector core (`helixfeed`)

The always-on daemon. Its only job is to receive every message and store it verbatim.
This page covers the venue-independent core in `src/collector/`. Each venue's specifics
are in [providers/](providers/).

> Status: **implemented** (stages 2–4). Kraken and Coinbase are plugged in. A venue is
> collected only if it has a section in `helix_config.yml`.

## Who owns what

| File | Only job |
|---|---|
| `collector/feed.rs` | The plug-in interface: `Provider` (one per venue), `WsFeed` and `RestFeed` (one per pipeline). |
| `collector/session.rs` | One WebSocket pipeline: connect, subscribe, read frames, reconnect. |
| `collector/poll.rs` | One REST pipeline: call an endpoint every `interval` and store the body. |
| `collector/writer.rs` | One per pipeline: batch rows into Postgres and never drop one. |
| `collector/mod.rs` | Start every pipeline and writer, and shut them down in the right order. |
| `bin/helixfeed.rs` | Config, logging, signals. |

**A venue only writes `feed.rs` implementations.** It says where to connect, what to send,
and how to label a frame. It never touches sessions, reconnects or storage.

## Pipelines are independent

```mermaid
flowchart LR
    subgraph P1["kraken / book / BTC-PERP"]
        S1["session loop"] -->|"bounded channel"| W1["writer"]
    end
    subgraph P2["kraken / level3 / BTC-PERP"]
        S2["session loop"] -->|"bounded channel"| W2["writer"]
    end
    subgraph P3["coinbase / level2 / ETH-PERP"]
        S3["session loop"] -->|"bounded channel"| W3["writer"]
    end
    W1 --> DB[("raw_messages<br/>session_events")]
    W2 --> DB
    W3 --> DB
```

Each `(venue, channel, instrument)` has its own connection, channel and writer, and no
shared queue. A slow or broken pipeline can't hold up another one.

## One session, start to finish

Every connection attempt gets a new `session_id` from `session_id_seq`.

```mermaid
stateDiagram-v2
    [*] --> connecting: nextval(session_id_seq)
    connecting --> token_error: subscribe_frames() failed
    connecting --> connected: handshake OK
    connecting --> disconnected: connect failed / 10 s timeout
    connected --> reading: send subscribe frames
    reading --> reading: frame → raw_messages
    reading --> subscribed: ack
    subscribed --> reading
    reading --> subscribe_error: rejected
    subscribe_error --> disconnected
    reading --> stale_timeout: no frame for stale_timeout
    stale_timeout --> disconnected
    reading --> disconnected: server close / read error / shutdown
    token_error --> backoff
    disconnected --> backoff
    backoff --> [*]: next session
```

Every state above is also a row in `session_events`, so the table tells the whole story:

| Rule | Why |
|---|---|
| **Every frame goes to raw**, including status, acks, rejections and heartbeats. | v1 silently dropped subscribe errors. |
| A session that got as far as `connecting` always ends with exactly one `disconnected`, unless it ended with `token_error`. Its `detail` says why. | `normalize` finds connection gaps from these. |
| Only text frames count against the stale timeout. tungstenite answers pings itself. | A ping-only connection isn't delivering data. |
| **Backoff:** 1 s, doubling to 30 s, forever. A session that lasted 60 s resets it. | Exchanges don't replay, so the daemon never gives up. |
| A rejected subscribe closes the session and retries with backoff. | Rejections are rare and usually transient, and it shows up in the log every 30 s until fixed. |

## Writing to Postgres

```mermaid
sequenceDiagram
    participant S as session loop
    participant C as channel (buffer_messages)
    participant W as writer
    participant DB as Postgres
    S->>C: Row::Raw / Row::Event
    W->>C: recv() one, then try_recv() up to 1000
    W->>DB: BEGIN, INSERT … UNNEST(arrays), COMMIT
    alt insert fails
        W->>W: keep the same batch, wait 1 s → 30 s, retry
        Note over S,C: channel keeps filling meanwhile
    end
```

- **Batching without timers:** the writer waits for one row, then takes whatever else is
  already queued, up to 1000. A quiet feed is written immediately. A busy feed gets full
  batches.
- **One transaction per batch**, so a retry can never duplicate rows.
- **`UNNEST … WITH ORDINALITY ORDER BY`** sends each column as one array and keeps arrival
  order, so `seq` matches the order frames were read off the socket.
- **`recv_ns` is taken right after the frame is read**, before anything else. `day` is
  computed from it, so the partition is the UTC day we received the message.
- **When the buffer is full** (Postgres down long enough), the pipeline stops reading its
  socket until the writer catches up. That's logged once. If it lasts long, the exchange
  or the stale timeout ends the session, and `session_events` records the gap. Nothing
  already received is ever dropped.
- **Session ids need Postgres.** If Postgres is down when a pipeline reconnects, the
  pipeline waits for it before connecting. A pipeline that's already connected keeps
  reading into its buffer.

## Shutdown (SIGTERM / Ctrl-C)

1. Every session loop closes its socket and writes `disconnected` with `detail = shutdown`.
2. Session loops exit, dropping their channel senders.
3. Each writer drains what's left in its channel and exits.
4. If the writers aren't done after 30 s (Postgres down), the daemon exits anyway and logs
   how many writers lost queued rows.

If a pipeline ever stops on its own (a bug, or a writer panic), the daemon shuts the rest
down cleanly and exits with an error, so systemd restarts it.

## Config (`helix_config.yml`)

| Key | Default | Notes |
|---|---|---|
| `helixfeed.buffer_messages` | 100000 | Per pipeline. At ~0.5 KB per L3 message, that's ~50 MB per pipeline when full. |

Stale timeouts and instruments are per venue, in each venue's section (stage 3 and 4).

## Verified (stage 2, against a fake local venue and a throwaway Postgres)

- Ack → `subscribed`, rejection → `subscribe_error` + `disconnected`, silence →
  `stale_timeout` + `disconnected`, server close → `disconnected`, token failure →
  `token_error`, then reconnects at 1 s / 2 s / 4 s.
- Payloads stored byte for byte (`60487.10` keeps its trailing zero).
- Postgres stopped for 5 s mid-stream: no rows lost, and no gap in a 2-per-second
  heartbeat stream.
- Shutdown flushes every writer.

## REST pollers

A `RestFeed` is a pipeline too: its own writer, and `source = rest` on every row.

- **One session per poller run**, since there's no connection to lose. It starts with
  `connected` (detail: URL and interval) and ends with `disconnected` (`shutdown`).
- **Every response body goes to raw**, HTTP errors included. A non-2xx status, or no
  response at all, also writes `poll_error`.
- The first poll runs at startup. If a poll is slow, the next one waits a full interval
  rather than firing twice to catch up.
