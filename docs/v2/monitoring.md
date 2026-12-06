# HelixFeed v2 · Monitoring

How to see, from anywhere on your tailnet, whether HelixFeed and quant-node are healthy,
and how to get told on your phone when they aren't. It replaces the planned `health`
program in [overview.md](overview.md): alerts come from Grafana instead.

> Status: `helixfeed`'s `/metrics` is **built** (checked live 2026-12-06). Prometheus, the
> exporters and Grafana aren't installed yet.

## The pieces

Standard tools, each with one job. Only Grafana is reachable from outside the machine.

```mermaid
flowchart LR
    subgraph QN["quant-node"]
        HF["helixfeed<br/>/metrics :9400"]
        NE["node_exporter<br/>:9100"]
        PE["postgres_exporter<br/>:9187"]
        PG[("Postgres v2<br/>:5434")]
        PR[("Prometheus<br/>:9090")]
        GR["Grafana<br/>:3000"]
        PE -->|"reads pg_stat_*"| PG
        PR -->|"scrapes every 15 s"| HF
        PR --> NE
        PR --> PE
        GR -->|"PromQL"| PR
        GR -->|"SQL, small tables only"| PG
    end
    TS["tailscale serve<br/>https://quant-node.&lt;tailnet&gt;.ts.net"] --> GR
    You["laptop / phone<br/>on the tailnet"] --> TS
    GR -->|"alerts"| Phone["phone"]
```

| Piece | Only job | Listens on |
|---|---|---|
| `helixfeed` `/metrics` | Count what each pipeline is doing, right now. Never stores or draws anything. | `127.0.0.1:9400` |
| `node_exporter` | The machine: CPU, RAM, disks, network, temperatures, systemd unit states. | `127.0.0.1:9100` |
| `postgres_exporter` | Postgres: sizes, connections, insert rates, vacuum, cache hits. | `127.0.0.1:9187` |
| Prometheus | Scrape all three every 15 s and keep the history. | `127.0.0.1:9090` |
| Grafana | Dashboards and alerts. | `127.0.0.1:3000`, published by `tailscale serve` |

**Why everything listens on `127.0.0.1`:** none of it has a login except Grafana.
`tailscale serve` puts Grafana on your tailnet over HTTPS, and nothing else is reachable,
not even on your LAN.

**Why a metrics endpoint and not SQL:** the `count(*)` you ran on `raw_messages` took
minutes. The daemon already sees every message, so counting there costs nothing.
**Grafana never queries `raw_messages`.** It may query the small tables (`session_events`,
`day_status`, `integrity_findings`) directly.

## What `helixfeed` reports

Every metric has the labels `venue`, `channel` and `instrument`, so there's one series
per pipeline (14 today). Names follow Prometheus conventions: `_total` for counters,
`_seconds` and `_bytes` for units.

| Metric | Type | Updated by | What it tells you |
|---|---|---|---|
| `helixfeed_messages_total` | counter | `session.rs`, `poll.rs` | Messages received. `rate()` gives messages/s. |
| `helixfeed_bytes_total` | counter | `session.rs`, `poll.rs` | Payload bytes. `rate()` gives the disk growth rate. |
| `helixfeed_last_message_timestamp_seconds` | gauge | `session.rs`, `poll.rs` | When the last message arrived (heartbeats count). `time() - x` = silence. |
| `helixfeed_connected` | gauge | `session.rs`, `poll.rs` | 1 while subscribed (REST: while the poller runs), 0 otherwise. |
| `helixfeed_session_events_total` (+ `event`) | counter | `session.rs`, `poll.rs` | Same events as the table, as counts: reconnects, stale timeouts, poll errors. |
| `helixfeed_buffer_used` | gauge | `session.rs` | Rows waiting in the channel for the writer. |
| `helixfeed_buffer_capacity` | gauge | startup | `buffer_messages`, so the dashboard can show %. |
| `helixfeed_rows_written_total` | counter | `writer.rs` | Raw and session-event rows committed. Tracks `messages_total` plus a few events. |
| `helixfeed_write_batch_seconds` | histogram | `writer.rs` | Time per INSERT transaction. Slow = Postgres struggling. |
| `helixfeed_write_batch_rows` | histogram | `writer.rs` | Rows per batch. Near 1000 = the writer is barely keeping up. |
| `helixfeed_write_retries_total` | counter | `writer.rs` | Failed batch inserts (retried, never dropped). |
| `helixfeed_build_info` (+ `version`, `git_sha`) | gauge = 1 | startup | Which build is running. `git_sha` is stamped by `build.rs`. Pairs with CI deploys. |

**Where the code goes:** one new module, `collector/metrics.rs`, owns every metric name
and the HTTP listener. `session.rs`, `poll.rs` and `writer.rs` only call its functions,
so no metric name is spelled anywhere else. If the listener can't start, the daemon logs
it and keeps collecting: monitoring must never stop collection.

**Crates:** `metrics` (the counters) and `metrics-exporter-prometheus` (serves them).
Updating a counter is an atomic add, so it costs nothing at 5,000 msg/s.

New config key:

| Key | Default | Notes |
|---|---|---|
| `helixfeed.metrics_listen` | `127.0.0.1:9400` | Set to `""` to turn the endpoint off. |

## What Postgres and the machine report

These come from the exporters with no code from us.

| Area | Signals |
|---|---|
| Disk | Free bytes per mount, and **hours until full** at the last 6 h's growth rate (`predict_linear`). |
| Machine | CPU, load, RAM, swap, disk I/O wait, network, CPU and NVMe temperatures. |
| systemd | State of `helixfeed-v2`, `postgresql@17-v2`, the partitions timer (`node_exporter --collector.systemd`). |
| Postgres | Up/down, connections, size of each table and partition, rows inserted per second, WAL rate, cache hit ratio, autovacuum activity. |

`postgres_exporter` logs in as its own role, `monitor`, which only has the built-in
`pg_monitor` privileges. It can read statistics but no data.

## Dashboards

Three Grafana dashboards, stored as JSON in `deploy/v2/grafana/` so they're versioned
with the code.

| Dashboard | Shows |
|---|---|
| **Overview** | One row of traffic lights: daemon up, all feeds live, disk hours left, Postgres up, last deploy version. Open this first. |
| **Pipelines** | Per pipeline: msg/s, bytes/s, seconds since last message, reconnects, buffer %, batch time. |
| **Machine & Postgres** | Disk and growth, CPU, RAM, temperatures, partition sizes, insert rate, connections. |

## Alerts

Grafana alerting sends these to your phone. Each one says what to check first.

| Alert | Condition | First check |
|---|---|---|
| Disk filling | Full in < 24 h at the current rate | `df -h`, then whether a day is stuck waiting to be dropped |
| Disk low | < 15% free | Same |
| Daemon down | `up{job="helixfeed"} == 0` for 1 min | `systemctl status helixfeed-v2` |
| Feed silent | No message for 30 s on any pipeline | `journalctl -u helixfeed-v2` for that pipeline |
| REST poll stale | No successful poll for 3 min | Same |
| Reconnect storm | > 5 disconnects in 10 min on a pipeline | `session_events` `detail` for that pipeline |
| Buffer filling | > 50% for 1 min | Postgres: batch time, I/O wait |
| Postgres down | `pg_up == 0` | `systemctl status postgresql@17-v2` |
| Unit failed | Any `helixfeed-v2*` unit in `failed` | `journalctl -u <unit>` |
| Missing partition | `raw_messages_default` has any rows (Grafana SQL, the table is empty so it's instant) | `partitions` timer: `systemctl list-timers` |

## Disk cost

Prometheus stores about 1–2 bytes per sample. Roughly 2,000 series scraped every 15 s
come to about **20 MB/day**, so **90 days of history ≈ 2 GB**. It lives on the external
disk (`/mnt/helix_data/prometheus`), away from Postgres on the internal one. Losing it
loses history, never market data.

## Build order

Each step works on its own, so the disk warning comes first, before any code.

1. **Machine first, no code:** install `node_exporter`, Prometheus and Grafana, then
   `tailscale serve`, the Machine dashboard, and the two disk alerts.
2. **Postgres:** `postgres_exporter`, the `monitor` role, the Postgres panels and alert.
3. **HelixFeed:** `collector/metrics.rs`, a release, the Pipelines and Overview
   dashboards, and the remaining alerts.
4. **Later:** panels from `day_status` and `integrity_findings` once `normalize` and
   `archive` exist.

## Open items

1. **Where alerts go.** Grafana can send to ntfy, Telegram, Discord, Slack or email.
   Pick one before step 1's alerts.
2. **Install method.** Debian packages (`prometheus`, `prometheus-node-exporter`,
   `prometheus-postgres-exporter`, Grafana's own apt repo) vs. Docker. Packages are the
   simpler choice for one machine, and they're managed by systemd like everything else.
3. **Which mount holds `/var/lib/postgresql`.** The disk alerts need the exact
   `mountpoint`. `df -h /var/lib/postgresql` answers it.
