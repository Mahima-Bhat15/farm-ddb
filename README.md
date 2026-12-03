# FarmGrid — reproducible setup and experiments

CSE 512, Group 11. FarmGrid is a distributed database prototype for multiplayer farming: players plant and harvest crops, trade items, and compete for limited Golden Seeds.

This guide matches the source in this archive. Commands are run from the project root (the folder containing `docker-compose.yml`) in a **Bash terminal**. On Windows, use WSL2 with Docker Desktop integration. No host Python installation is needed for the Docker workflow.

## 1. What this version includes

- Nine CockroachDB nodes, each in its own Docker container: `roach1–3` represent US-West, `roach4–6` US-East, and `roach7–9` EU-West.
- **One HAProxy container** with three regional SQL ports, three FastAPI containers, and one tools container.
- A Control Center dashboard, with setup instructions below because the supplied Compose file does **not** include its service.
- Synthetic-data generation, loading, correctness audits, E1–E4 experiment scripts, cluster inspection and plots.

All database nodes run on **one host**. Region labels and injected delay simulate geography. Other laptops can access the host over Tailscale; this does not distribute the database across those laptops.

| Data category | Mechanism |
| --- | --- |
| Purchases, wallets, inventory and trades | Transactional updates; retry, locking or version-check strategies; idempotent request IDs |
| Player and farm reads | Strong reads |
| Delay-tolerant reads | Historical follower reads; presence expiration uses TTL |

### Branches and scope

This README documents setup and reproduction for the **main branch**: the nine-node cluster, game API, Control Center, Golden Seed Drop, node-failure and read-delay demonstrations, and command-line experiments E1–E4.

Two additional experiments are maintained on **separate feature branches**:

| Branch | Experiment |
| --- | --- |
| Dupe Attack feature branch (`feature-experiments-dupe-attack` archive) | Dupe Attack: concurrent trading and duplicate-item demonstration |
| Hot Partition feature branch (`feature-experiments-hot-partition` archive) | Harvest Festival: hot-partition and harvesting-strategy comparison |

Their separately supplied archives are `farm-ddb-feature-experiments-dupe-attack.zip` and `farm-ddb-feature-experiments-hot-partition.zip`. These features are not part of the main-branch archive. This README intentionally does not provide instructions for running those two experiments. Follow the main-branch instructions below to reproduce the experiments included here.

PostgreSQL mode is only a logic-testing option and cannot reproduce CockroachDB replication, placement or failover.

## 2. Prerequisites and working folder

Install and start Docker Desktop (or Docker Engine with the Compose plugin on Linux). Use Linux containers. Plan for roughly **6 GB or more of Docker memory**, extra host memory, and disk space for images/data; actual needs depend on load. The first build requires internet access.

Extract this ZIP, open a terminal in its root, then check:

```bash
pwd
ls
docker --version
docker compose version
docker info
```

`docker info` must show a working **Server**, not a missing socket/daemon error. Git is optional when using the ZIP.

This stack uses insecure database connections and provides administrative dashboard controls, including access to the Docker socket. Run it on a trusted development host/private network, not an internet-facing server. Keep only one FarmGrid cluster on that Docker host: dashboard node controls identify services by names such as `roach2`.

### Choose a stable project name and database image

For a **new installation**, run in the same terminal used for subsequent commands:

```bash
export COMPOSE_PROJECT_NAME=farmgrid
export CRDB_VERSION=v25.2.27
mkdir -p results
```

`v25.2.27` is the version used in the recorded experiments. The Compose default is a moving `latest-v25.2` tag. Keep these exports in future terminal sessions. If continuing an existing installation called `farm-ddb`, use `export COMPOSE_PROJECT_NAME=farm-ddb` instead. Changing the project name creates different containers/volumes; it does not migrate existing data.

Published host ports must be free: `8001–8003`, `8080–8082`, `8090` (dashboard), `8404`, `26001–26003` and `26257`.

## 3. Start and initialize the database

```bash
docker compose up -d --build
docker compose --profile setup run --rm init
```

Initialization is required **once per fresh cluster**. If it reports that the cluster is already initialized, continue. A connection/readiness error is different: inspect logs and retry after the nodes start.

Check SQL readiness and cluster membership:

```bash
docker compose exec -T roach1 ./cockroach sql --insecure --host=roach1:26257 -e 'SELECT 1;'
docker compose exec -T roach1 ./cockroach node status --insecure --host=roach1:26257
```

Continue when SQL works and all **nine** nodes show `is_available=true` and `is_live=true`. Numeric node IDs are assigned at startup: node ID 2 is not necessarily container `roach2`.

## 4. Generate, load and verify data

The default configuration uses seed **512**, **20,000 players**, **100,000 individually owned items**, and **1,000 shared fields**. Other table counts depend on generation. The catalog has 500 ordinary item types plus the Golden Seed type.

Generate the full dataset with a fixed timestamp anchor for repeatable generated times:

```bash
docker compose exec -T tools python -m farmgrid.generate --scale 1.0 --anchor 2026-11-05T18:20:45+00:00
```

Check `results/generation_report.json` and its `all_checks_passed` field before proceeding. CSV files are written under `data/`. For a smaller learning dataset, use `--scale 0.05` instead; this generates 1,000 players. Do not mix performance results from different scales. The old anchor makes generated events historical; omit `--anchor` for a current-time game demo and record the resulting anchor in the generation report. Expiring presence rows may disappear after loading historical data.

**The next command deletes and recreates the `farm` database. Use it for a fresh/repeatable experiment setup, not to resume existing play.**

```bash
docker compose exec -T tools python -m farmgrid.load --reset --presplit 4
docker compose exec -T tools python -m farmgrid.audit
```

The loader creates the schema, loads CSVs, refreshes the leaderboard and records the audit baseline. The audit should return `"passed": true`, with conserved coins/items and no negative quantities or duplicate trades.

Check a data-backed API response:

```bash
curl --fail http://localhost:8001/health
curl --fail 'http://localhost:8001/leaderboard?limit=10&fresh=true'
```

If CockroachDB reports a license requirement, provide a valid license for your installation. The loader supports `CRDB_LICENSE`; a host variable must be passed into the container explicitly. For example, after setting that variable privately, use `docker compose exec -T -e CRDB_LICENSE tools python -m farmgrid.load --reset --presplit 4`. This also resets the database. Never commit a license key.

## 5. Add and start the Control Center dashboard

The dashboard source is already in `dashboard/`, and its imports use the existing `farmgrid/` package. Do not rename either folder or run the dashboard from inside its own folder.

Create **`docker-compose.override.yml`** beside `docker-compose.yml` with this content. If an override already exists, merge this service under its existing `services:` key instead of overwriting it.

```yaml
services:
  dashboard:
    build:
      context: .
      dockerfile: Dockerfile.tools
    working_dir: /app
    command: uvicorn dashboard.server:app --host 0.0.0.0 --port 8090
    ports:
      - "8090:8090"
    volumes:
      - .:/app
      - /var/run/docker.sock:/var/run/docker.sock
    environment:
      FARM_DSN_US_WEST: postgresql://root@haproxy:26001/farm?sslmode=disable
      FARM_DSN_US_EAST: postgresql://root@haproxy:26002/farm?sslmode=disable
      FARM_DSN_EU_WEST: postgresql://root@haproxy:26003/farm?sslmode=disable
      FARM_DSN_ADMIN: postgresql://root@roach1:26257/defaultdb?sslmode=disable
      COMPOSE_PROJECT_NAME: ${COMPOSE_PROJECT_NAME:-farmgrid}
    depends_on:
      - haproxy
```

Compose automatically merges this override when commands are run from the project root.

```bash
docker compose config --services
docker compose up -d --build --no-deps dashboard
docker compose ps -a dashboard
docker compose logs --tail=60 dashboard
```

The service list must include `dashboard`, and its status should remain `Up`. Open **http://localhost:8090**. Confirm nine live nodes and three reachable regional gateways.

| Interface | Address on the host |
| --- | --- |
| Control Center | http://localhost:8090 |
| US-West / US-East / EU-West API documentation | http://localhost:8001/docs / http://localhost:8002/docs / http://localhost:8003/docs |
| CockroachDB Console | http://localhost:8080 (also 8081 and 8082) |
| HAProxy statistics | http://localhost:8404 |

### Share the dashboard with teammates

The database host keeps Docker and the stack running. Teammates need a browser and access to the same private network; they do not need their own copy of the database.

With Tailscale, join the same tailnet, ensure the **devices** (not just invited users) appear there, and allow access to the host's dashboard port. Use the host's current Tailscale IP:

```text
http://HOST_TAILSCALE_IP:8090
```

For example, verify from a teammate's terminal with `curl --connect-timeout 5 http://HOST_TAILSCALE_IP:8001/health`. Replace the placeholder with the actual IP. `localhost` on a teammate's machine means that teammate's machine. A timeout requires checking tailnet membership, access policy and host firewall before changing database code.

Everyone sees one shared backend. Assign one person to start/stop workloads and failure experiments to avoid overlapping changes. Opening multiple browser tabs does not create separate clusters or move database regions onto client laptops.

## 6. Reproduce the command-line experiments

Stop dashboard simulated players and manual gameplay first. For cleaner measurements, stop the dashboard itself (`docker compose stop dashboard`) to remove its background probes; restart it afterward with `docker compose start dashboard`. Keep other settings and dataset size fixed. Save existing `results/` before rerunning: result filenames are reused.

All commands below run **inside the tools container** through Compose. Use `farmgrid`, not the older package name `farmdb`.

### E1 — limited-stock contention

```bash
docker compose exec -T tools python -m experiments.e1_contention --workers 4,16,48 --stock 100 --runs 3
```

Compares serializable, pessimistic and optimistic strategies: 27 configurations/runs in total. Record purchases, stock sold, overselling, retries, throughput, p50/p99 latency and audit outcomes. E1 resets the selected field and records a new audit baseline. Output: `results/e1_contention.json`.

### E2 — trades and duplicate-request protection

```bash
docker compose exec -T tools python -m experiments.e2_trades --workers 12 --seconds 30 --cross 0.2 --replays 50
```

Runs same-/cross-region trades and resends completed requests with the same IDs. Inspect committed trades, business-rule rejections, latency, throughput, idempotency results and audit. A rejected purchase for insufficient items is not the same as a connection failure. Output: `results/e2_trades.json`.

### E3 — stop one database node under load

```bash
docker compose exec -T tools python -m experiments.e3_failover --seconds 75 --kill-at 25 --restart-at 50 --node roach2
```

Stops `roach2` at approximately 25 seconds and restarts it at approximately 50 seconds. Record success rate, failures, recovery time and missing acknowledged writes. The dedicated acknowledged-write check supports durability claims; the general audit alone does not. Output: `results/e3_failover.json`.

Afterward, verify all nine nodes are back:

```bash
docker compose start roach2
docker compose exec -T roach1 ./cockroach node status --insecure --host=roach1:26257
docker compose exec -T tools python -m farmgrid.audit
```

If the test is interrupted, explicitly restart the node before continuing.

### E4 — strong versus follower reads under delay

Run from Bash on the Docker host. The network script starts temporary `netshoot` containers with `NET_ADMIN`; the first execution may download the image.

```bash
bash scripts/netem.sh 0
docker compose exec -T tools python -m experiments.e4_follower --seconds 20 --reader eu-west --label rtt0
bash scripts/netem.sh 25
docker compose exec -T tools python -m experiments.e4_follower --seconds 20 --reader eu-west --label rtt50
bash scripts/netem.sh 0
```

**25 ms is added one-way**, giving approximately **50 ms additional round-trip delay** between simulated database regions. The label does not inject delay; `netem.sh` does. This is not a measurement of the browser's Tailscale latency. Always remove delay, including after a failed/interrupted experiment.

Compare like-for-like heartbeat or leaderboard p50/p99 values and follower heartbeat age. Outputs: `results/e4_follower_rtt0.json` and `results/e4_follower_rtt50.json`. For an optional 100 ms added RTT condition, use `netem.sh 50`, label `rtt100`, then remove delay.

### Inspect placement, audit and draw figures

```bash
docker compose exec -T tools python -m experiments.inspect_cluster
docker compose exec -T tools python -m farmgrid.audit
docker compose exec -T tools python -m experiments.plots
ls results
```

Inspection produces cluster/range evidence; plotting reads the experiment JSON files. Complete E1–E4 before expecting every experiment figure. `/app/results` inside containers is the same folder as `results/` on the host because the project root is mounted at `/app`.

## 7. Interactive demonstration through the dashboard

These demonstrations are separate runs from saved E1–E4 benchmarks. Save screenshots with their workload settings and do not substitute their numbers for a different run.

1. **Baseline:** Overview should show 9/9 nodes. In Admin, run the audit and save its result.
2. **Trade:** Play → choose a region → Random player. In Inventory choose an owned item, destination region and affordable price → Sell 1. This version chooses a buyer in that region; it does not target another teammate's selected player. Save the result/request ID, then use **Send the same request again** to demonstrate idempotency. Check actual buyer details from the trade record if needed.
3. **Load:** Overview → Simulated players. Run 4, 12, then 24 players separately with 100 ms think time for 30 seconds each. Stop between runs and wait for in-flight work. Capture throughput, p99, successes, rejections and failures. These are rolling dashboard values unless otherwise labeled; this varies client load, not database node count.
4. **Contention:** Experiments → Golden Seed Drop. Compare the three safe strategies with the same buyers and stock, saving each result. Check correctness before comparing performance. The deliberately unsafe option can violate invariants but is not guaranteed to fail in every run.
5. **Failure:** With 12 simulated players active, use Experiments → Failures & distance to stop `roach2`. Observe Overview while requests continue, restart the same service, wait for 9/9, stop players and audit. Suspect/dead status may lag the container stop. A fresh passing audit and continued service do not by themselves establish zero missing acknowledged writes.
6. **Read delay:** Stop load, select EU-West in the read comparison, compare at zero delay, apply 25 ms one-way delay, compare again, save latency and data age, then remove delay.

The SQL console defaults to read-only. To inspect a completed trade, use the actual result ID and **single quotes**:

```sql
SHOW COLUMNS FROM trades;
SELECT * FROM trades WHERE trade_id = 'PASTE-ACTUAL-TRADE-UUID-HERE';
```

Run these separately. The column is `trade_id`, not `id`. Querying a trade reveals `buyer_id`, which another teammate can load in Play.

Admin **Run audit** checks correctness; throughput/p99 charts are on Overview or experiment result panels. **Reset baseline** accepts current totals as the new reference; it does not repair a duplicate item or prove earlier correctness. Save audit evidence before restocking, resetting, or running baseline-changing experiments. Restore a clean generated dataset with the destructive loader when needed.

## 8. Evidence and reproducibility

Before testing, copy any supplied results so old evidence is not mistaken for new output:

```bash
cp -R results results_before_rerun
```

Use a new backup name if that destination already exists. After completing the suite, save JSON, figures, logs and metadata together:

```bash
docker compose exec -T tools python -m farmgrid.audit > results/final_audit.json
docker compose exec -T roach1 ./cockroach node status --insecure --host=roach1:26257 > results/node_status.txt
docker compose logs --no-color --tail=200 > results/container_logs.txt
docker version > results/docker_version.txt
docker compose version > results/compose_version.txt
docker compose images > results/container_images.txt
```

Record the source revision/archive, host hardware, Docker resource allocation, seed, scale, anchor, experiment arguments, node count and added delay. E1 above repeats each configuration three times; E2/E3/E4 commands each run once. Repeat them under matched starting conditions for stronger comparisons, archiving each output before it is overwritten. Fixed data inputs do not guarantee identical timing, runtime-generated identifiers or node IDs.

## 9. Stop, resume or start over

Stop without deleting data:

```bash
bash scripts/netem.sh 0
docker compose stop
```

Resume existing containers with `docker compose start`. Do not regenerate/reload merely to resume. Use the same project name as before.

`docker compose down` removes containers/network but retains named database volumes. **`docker compose down -v` permanently deletes this project's database volumes.** Use it only when intentionally rebuilding an empty cluster; then repeat initialization, generation and loading.

The convenience script `bash scripts/run_all.sh` resets/reloads the database and executes the full suite. It hard-codes project name `farmgrid`, calls the network script directly, and does not guarantee delay cleanup after an early failure. Prefer the explicit steps above. If using it, ensure `scripts/netem.sh` is executable (`chmod +x scripts/netem.sh`), preserve earlier results, and restore zero delay/restart nodes afterward if interrupted.

## 10. Troubleshooting

| Symptom | Check / action |
| --- | --- |
| Docker command missing or daemon/socket unavailable | Install/start Docker Desktop; wait until its engine is running; recheck `docker info`. |
| API/dashboard container is `Exited (1)` | Run `docker compose ps -a` and `docker compose logs --tail=100 SERVICE`; use the first application error to diagnose. |
| `no such service: dashboard` | Create the override in section 5; verify `docker compose config --services`. |
| `additional properties 'dashboard' not allowed` | Place `dashboard:` under `services:` with YAML spaces, not at the document root. |
| `No module named farmdb` | This archive uses `farmgrid`. Check for a mismatched older dashboard or edited imports. Preserve the root `.:/app` mount and `/app` working directory. |
| HAProxy hostname cannot resolve / connection refused | Check `docker compose ps -a haproxy` and its logs. The supplied config uses `option tcplog`; `clitcplog` is invalid. |
| Database not initialized / table missing | Complete sections 3–4 before running gameplay or experiments. |
| Containers exist but node-stop/network scripts cannot find them | Use the actual `COMPOSE_PROJECT_NAME` consistently; do not mix `farmgrid` and `farm-ddb`. |
| Docker controls absent or permission error | Check the dashboard Docker socket mount and Docker Desktop's socket access. Run controls on the database host. |
| Port already allocated | Stop the conflicting application or change only the relevant host-side port mapping, then use that new browser port. |
| Tailscale URL times out | Confirm host service locally, current host IP, shared tailnet/device approval, permitted incoming traffic and host firewall. |
| Audit fails | Save the failure and inspect the operation history. Do not hide it with Reset baseline; intentionally unsafe demonstrations can cause real invariant violations. |
| Stale/missing figures | Ensure fresh experiment JSON exists in `results/`, then rerun `experiments.plots`. |

## 11. Source map

| Path | Purpose |
| --- | --- |
| `docker-compose.yml`, `Dockerfile.tools` | Container definitions and Python runtime |
| `haproxy/haproxy.cfg` | Three regional gateway ports and failover routing |
| `config/default.yaml` | Seed, distributions, dataset sizes and workload mix |
| `sql/` | Cluster settings and multi-region schema |
| `farmgrid/generate.py`, `load.py` | CSV generation, validation and database loading |
| `farmgrid/ops.py`, `db.py`, `audit.py` | Game transactions, retries and invariants |
| `api/main.py` | Regional HTTP game API |
| `dashboard/server.py`, `dashboard/static/` | Control Center backend and frontend |
| `experiments/` | E1–E4, cluster inspection and charts |
| `scripts/netem.sh`, `scripts/run_all.sh` | Delay injection and convenience suite |
| `data/`, `results/` | Generated inputs and experiment evidence |

Documentation commands and options were checked against the supplied source. A fresh nine-node Docker run was not executed while preparing this README; follow the readiness/audit checks above to verify your own environment.
