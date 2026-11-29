# FarmGrid Control Center

A web dashboard for watching and operating the FarmGrid cluster. It talks to
the database only through the three regional gateways (HAProxy), so it works
the same on one machine or across several laptops.

## Run it

With the rest of the stack (Docker):

```bash
docker compose up -d --build dashboard
open http://localhost:8090
```

Without Docker (any machine with Python 3.12 that can reach the gateways):

```bash
pip install -r requirements.txt
export FARM_DSN_US_WEST="postgresql://root@<host>:26001/farm?sslmode=disable"
export FARM_DSN_US_EAST="postgresql://root@<host>:26002/farm?sslmode=disable"
export FARM_DSN_EU_WEST="postgresql://root@<host>:26003/farm?sslmode=disable"
uvicorn dashboard.server:app --host 0.0.0.0 --port 8090
```

Quick local test without CockroachDB: set `FARM_DIALECT=postgres` and one
`FARM_DSN` for a PostgreSQL database loaded with `python -m farmgrid.load`.
CockroachDB-only panels (replica placement, partitions, cluster settings) then
say so instead of showing data.

## What each tab does

| Tab | What you see and do |
| --- | --- |
| **Overview** | Live nodes per region, gateway health, throughput, p99 latency, success rate, cluster commits/restarts, last audit. Start/stop the simulated players. Live charts of strong vs follower read latency and data age per region. Activity log of every change made from the dashboard. |
| **Cluster & data** | Each table's locality and row split by home region. Replica placement for every range (voters, read-only replicas, leaseholders per node and per table). Partitions of `players`. EXPLAIN ANALYZE of a local, a cross-region and a follower-read query. |
| **Play** | Load a random player from any region, plant, skip growth time, harvest, sell an item to a player in another region (cross-region transaction), resend the same trade to show idempotency, buy a Golden Seed with any strategy, read the leaderboard strongly or with a follower read. Every action shows its latency, retries and gateway. |
| **Experiments** | Organised by the Phase 1 methodology: pick 3.1–3.4 and an experiment; controls are on the left, output on the right. **3.1** where the data lives (row split by region, partitions of `players`); *Harvest festival* (hot partition): 4–64 players harvest one field until it is empty, as one row, as N sub-plots split into their own ranges across the regions (key splitting), or with per-region batching (request coalescing), comparing harvests per second, p50/p99, timeouts, retries and which nodes hold the leases. **3.2** replica placement. **3.3** *Dupe attack*: the same trade from 2–6 regions at once against a player's last item or last coins, with five strategies (naive read-then-write, stale local read, serializable + retry, `SELECT … FOR UPDATE`, production `trade()`), and a per-attacker SQL trace, before/after rows and the audit; Golden Seed Drop with a p99 comparison against the 1,000 ms budget; strong vs follower reads; EXPLAIN ANALYZE of local, cross-region and follower-read queries. **3.4** failures & distance: kill/start local nodes, add delay between regions, live read latency and the audit. |
| **SQL console** | Run any SQL on any region's gateway. Read-only by default; tick *allow writes* to change data or settings. Example queries, Ctrl/⌘+Enter, history. |
| **Admin** | Run the invariant audit, reset its baseline, restock a field, refresh the leaderboard, change the follower-read lag (closed timestamp), switch the leaderboard between REGIONAL and GLOBAL, switch the survival goal between ZONE and REGION, turn the dashboard's heartbeat probe on/off. |
| **Results** | Browse `results/` and `results_milestone2/`: JSON tables and figures. |

## Notes

- The dashboard writes its own heartbeat row (`heartbeat.id = 2`) every 200 ms to
  measure follower-read staleness. E4 uses `id = 1`, so they don't collide, but
  turn the probe off in Admin if you want a perfectly quiet cluster during E4.
- **Unsafe** mode in the Golden Seed Drop oversells on purpose (a lost update).
  Afterwards the dashboard resets that field and the audit baseline automatically.
- The **naive** and **stale** Dupe attack strategies duplicate items or coins on
  purpose. The result keeps the failed audit, then stores a new audit baseline so
  the next run starts clean. Only one experiment runs at a time.
- The **Harvest festival** keeps its field in `festival_plots` (`sql/02_festival.sql`). The
  dashboard creates the table on first use, and the audit counts its crops as items. The
  very first sub-plot run after the ranges are split can be slow while they settle; run
  it again for a representative number.
- Restocking a field, the Golden Seed Drop and *Reset baseline* all store a new
  audit baseline, the same way the command-line experiments do.
- **Local Docker controls** (kill/start a node, add delay) only appear when the
  dashboard can reach Docker on the same machine as the nodes. On several
  laptops, run `docker kill <container>` on the laptop that hosts the node and
  watch the Overview tab, or run a second dashboard on that laptop with
  `LOCAL_REGION=<its region>` set so delay can be added there.
