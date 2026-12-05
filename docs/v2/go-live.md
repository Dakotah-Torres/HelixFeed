# HelixFeed v2 · Go-live on quant-node

Steps to start collecting with v2. Do them in order and check each one before moving on.
v1 stays installed but disabled, and nothing here touches it.

> ⚠️ **Disk deadline.** v2 writes about **76 GB/day** of raw data (measured 2026-12-01,
> both venues). The `partitions` job only drops a day after `normalize`, `derive` and
> `archive` have finished it, and none of those exist yet. **From go-live, the internal
> disk (204 GB free) fills in about 2.5 days** unless days are exported and dropped.

| What | Where |
|---|---|
| Code + build | `/home/dakotah/helixfeed-v2` (a clone of branch `v2`) |
| Config | `/home/dakotah/helixfeed-v2/helix_config.yml` (no secrets) |
| Secrets | `/home/dakotah/secrets/helixfeed-v2.env` |
| Postgres | cluster `17/v2`, port **5434**, data on the internal disk |
| Units | `helixfeed-v2.service`, `helixfeed-v2-partitions.timer` |

## 1. Push the `v2` branch (laptop)

`v2` only exists on the laptop so far.

```bash
git push -u origin v2
```

## 2. Create the Postgres cluster (quant-node)

```bash
sudo pg_createcluster 17 v2 --port 5434 --start
pg_lsclusters
```

`pg_lsclusters` should list `17 v2 5434 online`, with its data directory under
`/var/lib/postgresql`. That path is on the internal disk.

## 3. Create the user and database

`--pwprompt` asks for a new password for the `helixfeed` role, so it never lands in your
shell history. You'll put the same one in the env file in step 4.

```bash
sudo -u postgres createuser -p 5434 --pwprompt helixfeed
sudo -u postgres createdb -p 5434 -O helixfeed helixfeed_v2
```

## 4. Write the secrets file

`~/secrets/helixfeed-v2.env`, readable only by you. Copy the two Kraken values from
v1's `~/secrets/helixfeed.env`:

```
HELIX_DB_PASSWORD=the password from step 3
KRAKEN_API_KEY=...
KRAKEN_API_PRIVATE_KEY=...
```

```bash
chmod 600 ~/secrets/helixfeed-v2.env
```

## 5. Clone, configure and build

```bash
git clone -b v2 https://github.com/Dakotah-Torres/HelixFeed.git ~/helixfeed-v2
cd ~/helixfeed-v2
cp helix_config.example.yml helix_config.yml
cargo build --release
```

The example config's defaults are the go-live values: port 5434, `helixfeed_v2`, both
venues, and depth 100.

## 6. Create the schema and the first partitions

```bash
cd ~/helixfeed-v2
set -a; source ~/secrets/helixfeed-v2.env; set +a
./target/release/migrate
./target/release/partitions
```

Expect `migrate: schema is up to date`, then one `created raw_messages_YYYYMMDD` line for
today and each of the next 3 days.

## 7. Install and start the units

```bash
sudo cp ~/helixfeed-v2/deploy/v2/helixfeed-v2* /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now helixfeed-v2.service helixfeed-v2-partitions.timer
```

## 8. Check it

```bash
journalctl -u helixfeed-v2 -f
```

Within a few seconds you should see 14 `started` lines, then `subscribed` for all 12
WebSocket pipelines and two `polling …` lines. Then, in Postgres:

```sql
-- psql -h localhost -p 5434 -U helixfeed helixfeed_v2
SELECT venue, channel, count(*) FROM raw_messages
WHERE day = current_date GROUP BY 1, 2 ORDER BY 1, 2;

SELECT event, count(*) FROM session_events GROUP BY 1;   -- no subscribe_error, token_error
SELECT count(*) FROM raw_messages_default;                -- must be 0
```

## Stopping and updating

- `sudo systemctl stop helixfeed-v2`: closes every socket and flushes what's buffered.
  It's safe at any time.
- To update: `git pull` in `~/helixfeed-v2`, run `cargo build --release`, run `migrate`
  if there's a new migration, then `sudo systemctl restart helixfeed-v2`.
- **Moving a disk:** stop Postgres first (`sudo systemctl stop postgresql@17-v2`), then
  unmount, move it, mount it, and start Postgres again.
