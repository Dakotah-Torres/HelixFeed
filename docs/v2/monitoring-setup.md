# HelixFeed v2 · Monitoring setup on quant-node

The steps to build what [monitoring.md](monitoring.md) describes: a Grafana dashboard you
open on your phone over Tailscale, and alerts by email. Do them in order and check each
one before moving on. Nothing here touches `helixfeed-v2` until step 8.

| What | Where |
|---|---|
| Dashboard | `https://quant-node.<your-tailnet>.ts.net`, only reachable on your tailnet |
| Prometheus data | `/mnt/helix_data/prometheus`, 90 days |
| Grafana's SMTP password | `/etc/default/grafana-server`, readable by root and grafana only |

## 1. Tailscale on quant-node (and your phone)

```bash
curl -fsSL https://tailscale.com/install.sh | sh
sudo tailscale up
```

`tailscale up` prints a login link. Open it and sign in with your Tailscale account.
Install the Tailscale app on your phone and sign in to the **same** account.

**Check:** `tailscale status` lists quant-node and your phone.

## 2. Turn on HTTPS for the tailnet (Tailscale admin console)

In the admin console, under **DNS**: make sure **MagicDNS** is on, then enable **HTTPS
Certificates**. This is what lets step 7 give Grafana a real `https://` address.

## 3. node_exporter (machine stats)

```bash
sudo apt-get update
sudo apt-get install -y prometheus-node-exporter
```

Then make it listen on localhost only and report systemd units. In
`/etc/default/prometheus-node-exporter`, set:

```
ARGS="--web.listen-address=127.0.0.1:9100 --collector.systemd --collector.systemd.unit-include=(helixfeed-v2.*|postgresql@17-v2)\.(service|timer)"
```

```bash
sudo systemctl restart prometheus-node-exporter
```

**Check:** `curl -s 127.0.0.1:9100/metrics | grep node_filesystem_avail_bytes` prints lines.

## 4. Prometheus (stores the history)

```bash
sudo apt-get install -y prometheus
sudo mkdir -p /mnt/helix_data/prometheus
sudo chown prometheus:prometheus /mnt/helix_data/prometheus
```

In `/etc/default/prometheus`, set:

```
ARGS="--web.listen-address=127.0.0.1:9090 --storage.tsdb.path=/mnt/helix_data/prometheus --storage.tsdb.retention.time=90d"
```

Replace `/etc/prometheus/prometheus.yml` with:

```yaml
global:
  scrape_interval: 15s

scrape_configs:
  - job_name: node
    static_configs:
      - targets: ["127.0.0.1:9100"]
  - job_name: helixfeed
    static_configs:
      - targets: ["127.0.0.1:9400"]
  - job_name: postgres
    static_configs:
      - targets: ["127.0.0.1:9187"]
```

```bash
sudo systemctl restart prometheus
```

**Check:** `curl -s 127.0.0.1:9090/api/v1/targets | grep -o '"health":"[a-z]*"'` shows
`up` for `node`. `helixfeed` and `postgres` stay `down` until steps 8 and 9.

## 5. Grafana

From Grafana's own apt repository:

```bash
sudo mkdir -p /etc/apt/keyrings
wget -q -O - https://apt.grafana.com/gpg.key | gpg --dearmor | sudo tee /etc/apt/keyrings/grafana.gpg > /dev/null
echo "deb [signed-by=/etc/apt/keyrings/grafana.gpg] https://apt.grafana.com stable main" | sudo tee /etc/apt/sources.list.d/grafana.list
sudo apt-get update
sudo apt-get install -y grafana
```

In `/etc/grafana/grafana.ini`, under `[server]`, set:

```ini
http_addr = 127.0.0.1
http_port = 3000
root_url = https://quant-node.<your-tailnet>.ts.net/
```

```bash
sudo systemctl enable --now grafana-server
```

**Check:** `curl -s 127.0.0.1:3000/api/health` prints `"database": "ok"`.

## 6. Email for alerts

Grafana sends mail through an SMTP server. With Gmail you need a Gmail **app password**
(Google account → Security → 2-Step Verification → App passwords). It's a separate
password only Grafana uses, and you can revoke it at any time.

In `/etc/grafana/grafana.ini`, under `[smtp]`:

```ini
enabled = true
host = smtp.gmail.com:587
user = <your gmail address>
from_address = <your gmail address>
from_name = HelixFeed
```

The password goes in the env file, not `grafana.ini`. Type it yourself, never paste it
anywhere else:

```bash
sudo nano /etc/default/grafana-server     # add: GF_SMTP_PASSWORD=<app password>
sudo chmod 640 /etc/default/grafana-server
sudo chown root:grafana /etc/default/grafana-server
sudo systemctl restart grafana-server
```

## 7. Publish Grafana on the tailnet

```bash
sudo tailscale serve --bg 3000
tailscale serve status
```

`serve status` prints the `https://quant-node.<your-tailnet>.ts.net` address. Open it on
your phone with Tailscale on. The first login is `admin` / `admin`, and Grafana makes you
pick a new password straight away.

Then load the data source and the HelixFeed dashboard from the repo. They're files, so
there's nothing to click together, and a `git pull` plus the copy below updates them:

```bash
sudo cp ~/helixfeed-v2/deploy/v2/grafana/datasource.yml /etc/grafana/provisioning/datasources/helixfeed.yml
sudo cp ~/helixfeed-v2/deploy/v2/grafana/dashboards.yml /etc/grafana/provisioning/dashboards/helixfeed.yml
sudo mkdir -p /var/lib/grafana/dashboards/helixfeed
sudo cp ~/helixfeed-v2/deploy/v2/grafana/*.json /var/lib/grafana/dashboards/helixfeed/
sudo systemctl restart grafana-server
```

In Grafana: **Dashboards → HelixFeed → HelixFeed**. The top row is the health check: daemon
up, feeds down, longest silence, disk free and hours until full, and the running build.

Optional, for every machine stat there is: **Dashboards → New → Import**, ID `1860` (Node
Exporter Full), with the Prometheus data source.

Email alerts come in step 10, after step 6's SMTP setup: **Alerting → Contact points**,
set the default one to **Email** with your address, and press **Test**. The test email
must arrive before you rely on alerts.

## 8. HelixFeed's `/metrics` (needs a deploy)

The daemon on quant-node is still the build from go-live, which has no `/metrics`.

```bash
cd ~/helixfeed-v2 && git pull && cargo build --release
sudo systemctl restart helixfeed-v2
curl -s 127.0.0.1:9400/metrics | grep helixfeed_build_info
```

The restart is a few seconds' gap in collection, recorded in `session_events`.

## 9. postgres_exporter

```bash
sudo apt-get install -y prometheus-postgres-exporter
sudo -u postgres psql -p 5434 -c "CREATE ROLE prometheus LOGIN IN ROLE pg_monitor;"
```

In `/etc/default/prometheus-postgres-exporter`, set:

```
DATA_SOURCE_NAME="host=/var/run/postgresql port=5434 user=prometheus dbname=helixfeed_v2 sslmode=disable"
ARGS="--web.listen-address=127.0.0.1:9187"
```

```bash
sudo systemctl restart prometheus-postgres-exporter
```

**No password anywhere:** the exporter runs as the system user `prometheus` and connects
over the local socket, where Postgres's default `peer` rule lets a system user log in as
the role with the same name. `pg_monitor` lets it read statistics, never data.

**Check:** `curl -s 127.0.0.1:9187/metrics | grep '^pg_up'` prints `pg_up 1`.

## 10. Dashboards and alerts

Create the alerts in [monitoring.md](monitoring.md#alerts), disk alerts first. The
dashboard is already in place from step 7.
