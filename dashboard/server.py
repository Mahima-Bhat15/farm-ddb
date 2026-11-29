"""FarmGrid Control Center: a web dashboard for watching and operating the cluster.

    uvicorn dashboard.server:app --host 0.0.0.0 --port 8090
    open http://localhost:8090

Environment (the same variables the tools container already has):
    FARM_DSN_US_WEST / FARM_DSN_US_EAST / FARM_DSN_EU_WEST   regional gateways (HAProxy ports)
    FARM_DIALECT=postgres                                    local testing without CockroachDB

Everything goes through the regional gateways with SQL, so the dashboard works
the same whether the nine nodes run on one machine or on several laptops.
The only exception is "Local Docker controls" (kill/start a node, add network
delay), which act on CockroachDB containers running on the machine where the
dashboard runs and are hidden when Docker is not reachable.
"""
import collections
import json
import os
import random
import re
import socket
import threading
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path

import psycopg
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool
from pydantic import BaseModel, Field

from dashboard.trace import TracedConn
from farmgrid import audit, dupe, festival, ops
from farmgrid.config import REGIONS, ROOT, dialect, load_config, region_dsn
from farmgrid.db import RetryLimit, run_txn
from farmgrid.load import run_sql_file

HERE = Path(__file__).resolve().parent
CRDB = dialect() == "crdb"
HEARTBEAT_ID = 2            # E4 uses id 1; the dashboard writes its own row
SAMPLE_EVERY_S = 2.0
HISTORY = 300               # samples kept (10 minutes at 2 s)

pools: dict[str, ConnectionPool] = {}
activity = collections.deque(maxlen=300)
history = collections.deque(maxlen=HISTORY)
cache: dict[str, tuple[float, object]] = {}
cache_lock = threading.Lock()
state = {"last_audit": None, "heartbeat_writer": True, "started": time.time()}


# --------------------------------------------------------------------------- helpers

def log(kind: str, detail: str, ok: bool = True):
    activity.appendleft({"t": time.time(), "kind": kind, "detail": detail, "ok": ok})


def _configure(conn):
    conn.autocommit = True
    conn.row_factory = dict_row
    conn.execute("SET statement_timeout = '15s'")


def pool(region: str) -> ConnectionPool:
    return pools[region if region in pools else REGIONS[0]]


def q(sql: str, params=(), region: str = "us-west", one: bool = False, timeout_ms: int | None = None):
    with pool(region).connection() as c:
        if timeout_ms:
            c.execute(f"SET statement_timeout = '{int(timeout_ms)}ms'")
        try:
            cur = c.execute(sql, params)
            if cur.description is None:
                return None
            return cur.fetchone() if one else cur.fetchall()
        finally:
            if timeout_ms and not c.closed:
                try:
                    c.execute("SET statement_timeout = '15s'")
                except Exception:
                    pass


def try_q(sql: str, params=(), region: str = "us-west", one: bool = False, default=None, timeout_ms=None):
    try:
        return q(sql, params, region, one, timeout_ms)
    except Exception:
        return default


def cached(key: str, ttl: float, fn):
    now = time.time()
    with cache_lock:
        hit = cache.get(key)
        if hit and now - hit[0] < ttl:
            return hit[1]
    val = fn()
    with cache_lock:
        cache[key] = (time.time(), val)
    return val


def drop_cache(*keys):
    with cache_lock:
        for k in keys or list(cache):
            cache.pop(k, None)


def jsonable(v):
    if v is None or isinstance(v, (bool, int, float, str)):
        return v
    if isinstance(v, (list, tuple)):
        return [jsonable(x) for x in v]
    if isinstance(v, dict):
        return {str(k): jsonable(x) for k, x in v.items()}
    return str(v)


def timed(fn):
    t0 = time.perf_counter()
    out = fn()
    return out, round((time.perf_counter() - t0) * 1000, 2)


def parse_locality(loc: str | None) -> dict:
    out = {}
    for part in (loc or "").split(","):
        if "=" in part:
            k, v = part.split("=", 1)
            out[k.strip()] = v.strip()
    return out


def game_call(region: str, fn, isolation="SERIALIZABLE"):
    """Run one game operation through a region's gateway and time it."""
    t0 = time.perf_counter()
    try:
        with pool(region).connection() as c:
            gw = gateway_node(c)
            result, retries = run_txn(c, fn, isolation=isolation)
        return {"ok": True, "result": jsonable(result), "retries": retries, "gateway_region": region,
                "gateway_node": gw, "ms": round((time.perf_counter() - t0) * 1000, 2)}
    except ops.GameError as e:
        return {"ok": False, "code": e.code, "detail": str(e), "gateway_region": region,
                "ms": round((time.perf_counter() - t0) * 1000, 2)}
    except RetryLimit as e:
        return {"ok": False, "code": "contention", "detail": str(e), "gateway_region": region,
                "ms": round((time.perf_counter() - t0) * 1000, 2)}


def gateway_node(conn):
    if not CRDB:
        return None
    try:
        return conn.execute("SELECT crdb_internal.node_id() AS n").fetchone()["n"]
    except Exception:
        return None


# --------------------------------------------------------------------------- cluster views

def node_list():
    """Nodes with region, liveness and lease/replica counts."""
    if not CRDB:
        return [{"node_id": 1, "address": "local PostgreSQL", "region": r, "zone": "-", "is_live": True,
                 "leases": None, "ranges": None} for r in REGIONS[:1]]
    rows = q("SELECT * FROM crdb_internal.gossip_nodes ORDER BY node_id", timeout_ms=4000)
    nodes = []
    for r in rows:
        loc = parse_locality(r.get("locality"))
        nodes.append({"node_id": r["node_id"], "address": r.get("address"), "region": loc.get("region", "?"),
                      "zone": loc.get("zone", ""), "is_live": bool(r.get("is_live")),
                      "started_at": str(r.get("started_at") or ""), "leases": r.get("leases"),
                      "ranges": r.get("ranges")})
    stats = {}
    for r in try_q("SELECT node_id, metrics FROM crdb_internal.kv_node_status", default=[], timeout_ms=3000) or []:
        m = r["metrics"] if isinstance(r["metrics"], dict) else json.loads(r["metrics"] or "{}")
        stats[r["node_id"]] = m
    stores = {}
    for r in try_q("SELECT node_id, metrics FROM crdb_internal.kv_store_status", default=[], timeout_ms=3000) or []:
        m = r["metrics"] if isinstance(r["metrics"], dict) else json.loads(r["metrics"] or "{}")
        agg = stores.setdefault(r["node_id"], collections.Counter())
        for k in ("replicas", "replicas.leaseholders", "capacity.used", "livebytes"):
            if k in m:
                agg[k] += m[k]
    for n in nodes:
        m, s = stats.get(n["node_id"], {}), stores.get(n["node_id"], {})
        n["cpu_pct"] = round(100 * m["sys.cpu.combined.percent-normalized"], 1) if "sys.cpu.combined.percent-normalized" in m else None
        n["sql_conns"] = m.get("sql.conns")
        n["replicas"] = s.get("replicas")
        if s.get("replicas.leaseholders") is not None:
            n["leases"] = s.get("replicas.leaseholders")
        n["live_mb"] = round(s["livebytes"] / 1e6, 1) if s.get("livebytes") else None
    return nodes


def cluster_counters():
    """Cumulative SQL counters summed over all nodes (rates are taken by the sampler)."""
    if not CRDB:
        r = try_q("SELECT xact_commit, xact_rollback FROM pg_stat_database WHERE datname = current_database()", one=True)
        return {"txn_commits": r["xact_commit"], "txn_aborts": r["xact_rollback"], "restarts": 0} if r else {}
    keys = {"txn_commits": "sql.txn.commit.count", "txn_aborts": "sql.txn.abort.count",
            "restarts": "txn.restarts", "queries": "sql.query.count"}
    out = collections.Counter()
    for r in try_q("SELECT metrics FROM crdb_internal.kv_node_status", default=[], timeout_ms=3000) or []:
        m = r["metrics"] if isinstance(r["metrics"], dict) else json.loads(r["metrics"] or "{}")
        for k, metric in keys.items():
            if metric in m:            # only report counters this version actually has
                out[k] += m[metric]
    return dict(out)


TABLE_REGION_COL = {"players": "home_region"}
RBR_TABLES = ["players", "farm_plots", "wallets", "inventory", "items", "shared_fields", "field_purchases",
              "trades", "requests", "harvest_log", "presence", "durability_probe", "festival_plots"]


def table_overview():
    if CRDB:
        loc = {r["table_name"]: r["locality"] for r in q(
            "SELECT name AS table_name, locality FROM crdb_internal.tables "
            "WHERE database_name = current_database() AND drop_time IS NULL ORDER BY 1")}
    else:
        loc = {r["table_name"]: "PostgreSQL (no locality)" for r in q(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' ORDER BY 1")}
    out = []
    for t, locality in loc.items():
        row = {"table": t, "locality": locality, "by_region": {}, "rows": None}
        if t in RBR_TABLES:
            col = TABLE_REGION_COL.get(t, "region")
            res = try_q(f"SELECT {col}::TEXT AS r, count(*) AS n FROM {t} GROUP BY 1", default=[]) or []
            row["by_region"] = {x["r"]: x["n"] for x in res}
            row["rows"] = sum(row["by_region"].values())
        else:
            res = try_q(f"SELECT count(*) AS n FROM {t}", one=True)
            row["rows"] = res["n"] if res else None
        out.append(row)
    return out


def replica_placement():
    """For every table: ranges, and where voters / non-voters / leaseholders sit, by region."""
    if not CRDB:
        return {"nodes": {}, "tables": [], "note": "Replica placement needs CockroachDB."}
    node_region = {n["node_id"]: n["region"] for n in node_list()}
    tables = [r["t"] for r in q("SELECT name AS t FROM crdb_internal.tables WHERE database_name = current_database() "
                                "AND drop_time IS NULL ORDER BY 1")]
    out, per_node = [], collections.defaultdict(lambda: collections.Counter())
    for t in tables:
        try:
            rows = q(f"SELECT range_id, lease_holder, replicas, voting_replicas, non_voting_replicas "
                     f"FROM [SHOW RANGES FROM TABLE {t} WITH DETAILS]")
        except Exception as e:
            out.append({"table": t, "error": str(e).splitlines()[0]})
            continue
        ranges = []
        for r in rows:
            voters = list(r["voting_replicas"] or r["replicas"] or [])
            nonv = list(r["non_voting_replicas"] or [])
            vreg = collections.Counter(node_region.get(n, "?") for n in voters)
            home = vreg.most_common(1)[0][0] if vreg else "?"
            ranges.append({"range_id": r["range_id"], "lease_holder": r["lease_holder"],
                           "lease_region": node_region.get(r["lease_holder"], "?"), "home": home,
                           "voters": voters, "non_voters": nonv,
                           "voter_regions": dict(vreg),
                           "non_voter_regions": dict(collections.Counter(node_region.get(n, "?") for n in nonv))})
            for n in voters:
                per_node[n]["voters"] += 1
            for n in nonv:
                per_node[n]["non_voters"] += 1
            per_node[r["lease_holder"]]["leases"] += 1
        layout = collections.Counter(
            f"{sum(x['voter_regions'].values())} voters in {x['home']}"
            + (f" + {len(x['non_voters'])} read-only" if x["non_voters"] else "") for x in ranges)
        matches = sum(1 for x in ranges if len(x["voter_regions"]) == 1)
        out.append({"table": t, "ranges": len(ranges), "layouts": dict(layout),
                    "single_region_voters": matches, "detail": ranges[:200]})
    return {"nodes": {str(k): dict(v) for k, v in per_node.items()},
            "node_region": {str(k): v for k, v in node_region.items()}, "tables": out}


# --------------------------------------------------------------------------- sampler

def heartbeat_writer(stop: threading.Event):
    while not stop.wait(0.2):
        if not state["heartbeat_writer"]:
            continue
        try:
            q("INSERT INTO heartbeat (id, client_ts) VALUES (%s, %s) ON CONFLICT (id) "
              "DO UPDATE SET client_ts = excluded.client_ts", (HEARTBEAT_ID, time.time()), region=REGIONS[0])
        except Exception:
            time.sleep(1)


def probe_region(region: str) -> dict:
    out = {}
    try:
        with pool(region).connection(timeout=3) as c:
            _, out["ping_ms"] = timed(lambda: c.execute("SELECT 1").fetchone())
            for kind in ("strong", "follower"):
                row, ms = timed(lambda: c.execute(
                    "SELECT client_ts FROM heartbeat" + ops.follower_clause(kind == "follower") + " WHERE id = %s",
                    (HEARTBEAT_ID,)).fetchone())
                out[f"{kind}_ms"] = ms
                out[f"{kind}_stale_s"] = round(time.time() - row["client_ts"], 3) if row else None
        out["up"] = True
    except Exception as e:
        out["up"] = False
        out["error"] = str(e).splitlines()[0][:160]
    return out


def sampler(stop: threading.Event):
    prev = None
    while not stop.is_set():
        t = time.time()
        sample = {"t": t, "regions": {}, "cluster": {}, "load": load.window(SAMPLE_EVERY_S)}
        threads = []
        for r in REGIONS:
            def run(r=r):
                sample["regions"][r] = probe_region(r)
            th = threading.Thread(target=run, daemon=True)
            th.start()
            threads.append(th)
        for th in threads:
            th.join(timeout=6)
        try:
            nodes = cached("nodes", 4, node_list)
            sample["cluster"]["live_nodes"] = sum(1 for n in nodes if n["is_live"])
            sample["cluster"]["nodes"] = len(nodes)
        except Exception:
            pass
        try:
            cnt = cluster_counters()
            if prev and cnt:
                dt = t - prev[0]
                for k, v in cnt.items():
                    sample["cluster"][k + "_per_s"] = round(max(0, v - prev[1].get(k, 0)) / dt, 1)
            prev = (t, cnt)
        except Exception:
            pass
        history.append(sample)
        stop.wait(max(0.1, SAMPLE_EVERY_S - (time.time() - t)))


# --------------------------------------------------------------------------- load generator

class LoadGen:
    """The "players": worker threads that play the game through the regional gateways."""

    def __init__(self):
        self.lock = threading.Lock()
        self.stop_ev = threading.Event()
        self.threads = []
        self.cfg = {}
        self.reset()

    def reset(self):
        self.buckets = collections.OrderedDict()
        self.totals = collections.Counter()
        self.by_op = collections.defaultdict(collections.Counter)
        self.errors = collections.Counter()
        self.lat = collections.deque(maxlen=20000)
        self.started = None

    @property
    def running(self):
        return any(t.is_alive() for t in self.threads)

    def record(self, op, region, outcome, latency_s, retries=0, err=None):
        now = time.time()
        sec = int(now)
        with self.lock:
            b = self.buckets.get(sec)
            if b is None:
                b = self.buckets[sec] = {"ok": 0, "fail": 0, "rejected": 0, "retries": 0, "lat": [],
                                         "by_region": collections.Counter()}
                while len(self.buckets) > 900:
                    self.buckets.popitem(last=False)
            b[outcome] += 1
            b["retries"] += retries
            b["by_region"][region] += 1
            if outcome == "ok":
                b["lat"].append(latency_s * 1000)
                self.lat.append(latency_s * 1000)
            self.totals[outcome] += 1
            self.totals["retries"] += retries
            self.by_op[op][outcome] += 1
            if err:
                self.errors[err] += 1

    def window(self, seconds):
        now = time.time()
        with self.lock:
            bs = [b for s, b in self.buckets.items() if now - seconds - 1 <= s < int(now)]
        ok = sum(b["ok"] for b in bs)
        fail = sum(b["fail"] for b in bs)
        lat = sorted(x for b in bs for x in b["lat"])
        span = max(1, len(bs))
        return {"running": self.running, "ok_per_s": round(ok / span, 1), "fail_per_s": round(fail / span, 1),
                "rejected_per_s": round(sum(b["rejected"] for b in bs) / span, 1),
                "success_pct": round(100 * ok / (ok + fail), 2) if ok + fail else None,
                "p50_ms": round(lat[len(lat) // 2], 1) if lat else None,
                "p99_ms": round(lat[min(len(lat) - 1, int(len(lat) * 0.99))], 1) if lat else None,
                "retries_per_s": round(sum(b["retries"] for b in bs) / span, 1)}

    def timeline(self, seconds=120):
        now = int(time.time())
        with self.lock:
            out = []
            for s in range(now - seconds, now):
                b = self.buckets.get(s)
                if b:
                    lat = sorted(b["lat"])
                    out.append({"t": s, "ok": b["ok"], "fail": b["fail"], "rejected": b["rejected"],
                                "p99_ms": round(lat[min(len(lat) - 1, int(len(lat) * 0.99))], 1) if lat else None})
                else:
                    out.append({"t": s, "ok": 0, "fail": 0, "rejected": 0, "p99_ms": None})
        return out

    def summary(self):
        lat = sorted(self.lat)

        def p(x):
            return round(lat[min(len(lat) - 1, int(len(lat) * x))], 1) if lat else None
        return {"running": self.running, "config": self.cfg, "started": self.started,
                "totals": dict(self.totals), "by_op": {k: dict(v) for k, v in self.by_op.items()},
                "errors": dict(self.errors.most_common(8)), "p50_ms": p(0.5), "p95_ms": p(0.95), "p99_ms": p(0.99),
                "timeline": self.timeline(120)}

    # --- workload
    def _pools(self):
        players = {}
        for r in REGIONS:
            players[r] = [x["pid"] for x in q(
                "SELECT player_id::TEXT AS pid FROM players WHERE home_region = %s ORDER BY player_id LIMIT 400",
                (r,))]
        sellers = q("SELECT i.player_id::TEXT AS pid, p.home_region::TEXT AS region, i.item_type_id "
                    "FROM inventory i JOIN players p ON p.player_id = i.player_id "
                    "WHERE i.quantity >= 3 ORDER BY i.player_id LIMIT 1500")
        fields = [r["field_id"] for r in q("SELECT field_id FROM shared_fields ORDER BY field_id LIMIT 200")]
        return players, sellers, fields

    def start(self, workers: int, think_ms: int, mix: dict):
        if self.running:
            raise HTTPException(409, "load is already running")
        self.reset()
        self.stop_ev = threading.Event()
        players, sellers, fields = self._pools()
        if not any(players.values()):
            raise HTTPException(400, "no players loaded; load the data first")
        self.cfg = {"workers": workers, "think_ms": think_ms, "mix": mix}
        self.started = time.time()
        ops_list = list(mix.keys())
        weights = [mix[k] for k in ops_list]
        cross_share = load_config().get("workload", {}).get("cross_region_trade_share", 0.2)

        def worker(i):
            region = REGIONS[i % len(REGIONS)]
            rnd = random.Random(i)
            conn = None
            while not self.stop_ev.is_set():
                op = rnd.choices(ops_list, weights)[0]
                pid = rnd.choice(players[region]) if players[region] else rnd.choice(players[REGIONS[0]])
                t0 = time.perf_counter()
                try:
                    if conn is None or conn.closed:
                        conn = psycopg.connect(region_dsn(region), autocommit=True, row_factory=dict_row,
                                               connect_timeout=3, application_name="dashboard-load")
                        conn.execute("SET statement_timeout = '10s'")
                    retries = self._one(conn, rnd, op, pid, region, players, sellers, fields, cross_share)
                    self.record(op, region, "ok", time.perf_counter() - t0, retries)
                except (ops.GameError, RetryLimit):
                    self.record(op, region, "rejected", time.perf_counter() - t0)
                except Exception as e:
                    self.record(op, region, "fail", time.perf_counter() - t0, err=type(e).__name__)
                    try:
                        if conn is not None:
                            conn.close()
                    except Exception:
                        pass
                    conn = None
                    self.stop_ev.wait(0.2)
                if think_ms:
                    self.stop_ev.wait(rnd.expovariate(1000 / think_ms))
            if conn is not None:
                conn.close()

        self.threads = [threading.Thread(target=worker, args=(i,), daemon=True) for i in range(workers)]
        for t in self.threads:
            t.start()
        log("load", f"started {workers} players, think time {think_ms} ms")

    def _one(self, c, rnd, op, pid, region, players, sellers, fields, cross_share):
        if op == "view_farm":
            _, r = run_txn(c, lambda cn: (ops.get_player(cn, pid), ops.get_farm(cn, pid)))
            return r
        if op == "plant_or_harvest":
            def fn(cn):
                plot = cn.execute("SELECT plot_id, crop_type_id, ready_at <= now() AS ready FROM farm_plots "
                                  "WHERE owner_id = %s LIMIT 1", (pid,)).fetchone()
                if not plot:
                    raise ops.NotFound("no plot")
                if plot["crop_type_id"] is None:
                    return ops.plant(cn, pid, plot["plot_id"], rnd.randint(1, 8))
                if plot["ready"]:
                    return ops.harvest(cn, pid, region, plot["plot_id"], rnd.randint(1, 5))
                raise ops.NotReady("growing")
            return run_txn(c, fn)[1]
        if op == "leaderboard_or_presence":
            if rnd.random() < 0.5:
                ops.leaderboard(c, 10, follower=True)
            else:
                run_txn(c, lambda cn: ops.touch_presence(cn, pid, region))
            return 0
        if op == "trade":
            s = rnd.choice(sellers)
            breg = s["region"] if rnd.random() > cross_share else rnd.choice([r for r in REGIONS if r != s["region"]])
            buyer = rnd.choice(players[breg] or players[REGIONS[0]])
            if buyer == s["pid"]:
                raise ops.GameError("same player")
            return run_txn(c, lambda cn: ops.trade(cn, str(uuid.uuid4()), s["pid"], s["region"], buyer, breg,
                                                   s["item_type_id"], 1, rnd.randint(1, 20)))[1]
        if op == "buy_from_field":
            f = rnd.choice(fields)
            return run_txn(c, lambda cn: ops.buy_from_field(cn, pid, region, f, "pessimistic"))[1]
        raise ValueError(op)

    def stop(self):
        self.stop_ev.set()
        for t in self.threads:
            t.join(timeout=12)
        log("load", f"stopped; {self.totals.get('ok', 0):,} ok, {self.totals.get('fail', 0):,} failed")


load = LoadGen()


# --------------------------------------------------------------------------- Golden Seed Drop job

jobs: dict[str, dict] = {}
ISOLATION = {"serializable": "SERIALIZABLE", "pessimistic": "SERIALIZABLE", "optimistic": "READ COMMITTED",
             "unsafe": "READ COMMITTED"}


def seed_drop_job(job: dict, mode: str, buyers: int, stock: int, field_id: int):
    try:
        job["phase"] = "preparing"
        chosen = []
        per = buyers // len(REGIONS) + 1
        by_region = {r: [x["pid"] for x in q(
            "SELECT player_id::TEXT AS pid FROM players WHERE home_region = %s ORDER BY player_id LIMIT %s",
            (r, per))] for r in REGIONS}
        for i in range(per):
            for r in REGIONS:
                if i < len(by_region[r]):
                    chosen.append((by_region[r][i], r))
        chosen = chosen[:buyers]
        q("UPDATE wallets SET coins = coins + 1000000 WHERE player_id = ANY(%s)",
          ([uuid.UUID(p) for p, _ in chosen],))
        q("UPDATE shared_fields SET quantity_remaining = %s, initial_quantity = %s, epoch = epoch + 1 "
          "WHERE field_id = %s", (stock, stock, field_id))
        with pool(REGIONS[0]).connection() as c:
            audit.rebaseline(c)
        conns = [psycopg.connect(region_dsn(r), autocommit=True, row_factory=dict_row, connect_timeout=5,
                                 application_name=f"dashboard-seed-{mode}") for _, r in chosen]
        barrier = threading.Barrier(len(chosen) + 1)
        recs = []
        lock = threading.Lock()

        def worker(i):
            pid, r = chosen[i]
            c = conns[i]
            c.execute("SET statement_timeout = '20s'")
            barrier.wait()
            while True:
                t0 = time.perf_counter()
                try:
                    _, retries = run_txn(c, lambda cn: ops.buy_from_field(cn, pid, r, field_id, mode),
                                         isolation=ISOLATION[mode])
                    with lock:
                        recs.append(("ok", time.perf_counter() - t0, retries, r))
                        job["bought"] += 1
                        job["retries"] += retries
                except ops.SoldOut:
                    return
                except RetryLimit:
                    with lock:
                        recs.append(("gave_up", time.perf_counter() - t0, 50, r))
                except Exception as e:
                    with lock:
                        recs.append(("error", time.perf_counter() - t0, 0, r))
                        job["errors"].append(type(e).__name__)
                    return

        threads = [threading.Thread(target=worker, args=(i,), daemon=True) for i in range(len(chosen))]
        for t in threads:
            t.start()
        job["phase"] = "buying"
        barrier.wait()
        start = time.perf_counter()
        for t in threads:
            t.join()
        wall = time.perf_counter() - start
        for c in conns:
            c.close()
        job["phase"] = "checking"
        f = q("SELECT quantity_remaining, epoch FROM shared_fields WHERE field_id = %s", (field_id,), one=True)
        sold = q("SELECT count(*) AS n FROM field_purchases WHERE field_id = %s AND epoch = %s",
                 (field_id, f["epoch"]), one=True)["n"]
        with pool(REGIONS[0]).connection() as c:
            aud = audit.run_audit(c)
        state["last_audit"] = {"t": time.time(), "result": jsonable(aud)}
        cleaned = False
        if mode == "unsafe":
            # The demo broke the invariants on purpose. Start the field over in a new epoch and
            # store a new baseline, so the next audit (and the next experiment) starts clean.
            q("UPDATE shared_fields SET quantity_remaining = %s, initial_quantity = %s, epoch = epoch + 1 "
              "WHERE field_id = %s", (stock, stock, field_id))
            with pool(REGIONS[0]).connection() as c:
                audit.rebaseline(c)
            cleaned = True
        ok = sorted(x[1] * 1000 for x in recs if x[0] == "ok")

        def p(v):
            return round(ok[min(len(ok) - 1, int(len(ok) * v))], 1) if ok else None
        job["result"] = {
            "mode": mode, "buyers": len(chosen), "stock": stock, "purchases_acknowledged": len(ok),
            "seeds_sold_in_db": sold, "stock_left": f["quantity_remaining"],
            "oversold": max(0, sold - stock), "lost_update": len(ok) - (stock - f["quantity_remaining"]),
            "p50_ms": p(0.5), "p99_ms": p(0.99), "max_ms": round(ok[-1], 1) if ok else None,
            "retries_per_buy": round(sum(x[2] for x in recs if x[0] == "ok") / len(ok), 2) if ok else None,
            "throughput_per_s": round(len(ok) / wall, 1) if wall else None, "seconds": round(wall, 2),
            "by_region": dict(collections.Counter(x[3] for x in recs if x[0] == "ok")),
            "audit_passed": aud["passed"], "cleaned_up": cleaned,
            "latencies_ms": [round(x, 1) for x in ok][:2000],
        }
        job["phase"] = "done"
        log("seed drop", f"{mode}, {len(chosen)} buyers, {stock} seeds: sold {sold}, oversold "
                         f"{job['result']['oversold']}, p99 {job['result']['p99_ms']} ms, audit "
                         f"{'passed' if aud['passed'] else 'FAILED'}", aud["passed"])
    except Exception as e:
        job["phase"] = "failed"
        job["error"] = str(e).splitlines()[0]
        log("seed drop", f"failed: {job['error']}", False)


# --------------------------------------------------------------------------- Dupe Attack job

DUPE_PRICE = 25
VICTIM_REGION = "us-west"   # the player whose last item (or last coins) is attacked


def _row_state(pids, item_type_id):
    """Strong read of each player's coins and stock of the test item."""
    rows = q("SELECT p.player_id::TEXT AS pid, p.home_region::TEXT AS region, w.coins, "
             "coalesce(i.quantity, 0) AS qty FROM players p JOIN wallets w ON w.player_id = p.player_id "
             "LEFT JOIN inventory i ON i.player_id = p.player_id AND i.item_type_id = %s "
             "WHERE p.player_id = ANY(%s)", (item_type_id, [uuid.UUID(p) for p in pids]))
    return {r["pid"]: {"region": r["region"], "coins": r["coins"], "qty": r["qty"]} for r in rows}


def dupe_job(job: dict, scenario: str, mode: str, n_att: int, window_ms: int, rounds: int):
    """Send the same trade from n_att attackers in different regions at once, `rounds` times.

    item scenario:  victim = seller in us-west with exactly 1 item; attackers are buyers.
    coins scenario: victim = buyer in us-west with coins for exactly 1 purchase; attackers are sellers.
    Each round uses its own victim, so rounds don't interfere (and stale mode needs one wait only).
    """
    conns = []
    try:
        job["phase"] = "preparing"
        item = q("SELECT item_type_id, name FROM item_catalog WHERE item_type_id <> 0 AND kind <> 'seed' "
                 "ORDER BY item_type_id LIMIT 1", one=True)
        item_type_id = item["item_type_id"]
        att_regions = [r for r in REGIONS if r != VICTIM_REGION] + [VICTIM_REGION]
        att_regions = [att_regions[k % len(att_regions)] for k in range(n_att)]
        by_region = {r: [x["pid"] for x in q(
            "SELECT player_id::TEXT AS pid FROM players WHERE home_region = %s ORDER BY player_id DESC LIMIT %s",
            (r, n_att))] for r in set(att_regions)}
        attackers = []
        used = collections.Counter()
        for k, r in enumerate(att_regions):
            attackers.append({"actor": f"A{k + 1}", "region": r, "pid": by_region[r][used[r]]})
            used[r] += 1
        victims = [x["pid"] for x in q(
            "SELECT player_id::TEXT AS pid FROM players WHERE home_region = %s ORDER BY player_id "
            "LIMIT %s OFFSET 100", (VICTIM_REGION, rounds))]
        if len(victims) < rounds or any(len(v) < used[r] for r, v in by_region.items()):
            raise RuntimeError("not enough players loaded for this many attackers/rounds")
        victim_ids = [uuid.UUID(p) for p in victims]
        att_ids = [uuid.UUID(a["pid"]) for a in attackers]

        # Setup: the victim gets exactly one unit of the scarce resource, attackers get plenty.
        if scenario == "item":
            q("INSERT INTO inventory (player_id, item_type_id, region, quantity) "
              "SELECT player_id, %s, home_region, 1 FROM players WHERE player_id = ANY(%s) "
              "ON CONFLICT (player_id, item_type_id) DO UPDATE SET quantity = 1", (item_type_id, victim_ids))
            q("UPDATE wallets SET coins = greatest(coins, 100000) WHERE player_id = ANY(%s)", (att_ids,))
        else:
            q("UPDATE wallets SET coins = %s WHERE player_id = ANY(%s)", (DUPE_PRICE, victim_ids))
            q("INSERT INTO inventory (player_id, item_type_id, region, quantity) "
              "SELECT player_id, %s, home_region, 1000 FROM players WHERE player_id = ANY(%s) "
              "ON CONFLICT (player_id, item_type_id) DO UPDATE SET quantity = greatest(inventory.quantity, 1000)",
              (item_type_id, att_ids))
        with pool(REGIONS[0]).connection() as c:
            audit.rebaseline(c)
        job["setup"] = {"item_type_id": item_type_id, "item": item["name"], "price": DUPE_PRICE,
                        "victims": len(victims)}
        job["attackers"] = [{"actor": a["actor"], "region": a["region"], "player": a["pid"]} for a in attackers]

        if mode == "stale":
            # Wait until the local replicas have caught up with the setup, otherwise a follower
            # read would still see the values from before it.
            # Wait on time, not on values: the same players are reused across runs, so a value
            # check can pass on an older identical value (25 -> 50 -> 25) while the follower
            # read a moment later still returns the in-between one. Once follower_read_timestamp()
            # is past the setup's commit time, every follower read includes the whole setup.
            job["phase"] = "waiting_replicas"
            setup_done = q("SELECT now() AS t", one=True)["t"]
            deadline = time.time() + 20
            while any(q("SELECT follower_read_timestamp() <= %s AS behind", (setup_done,), region=r,
                        one=True)["behind"] for r in REGIONS):
                if time.time() > deadline:
                    raise RuntimeError("follower reads did not catch up within 20 s")
                time.sleep(0.5)

        for a in attackers:
            c = psycopg.connect(region_dsn(a["region"]), autocommit=True, row_factory=dict_row, connect_timeout=5,
                                application_name=f"dashboard-dupe-{mode}")
            c.execute("SET statement_timeout = '20s'")
            conns.append(c)
            gw = gateway_node(c)
            a["gateway_node"] = gw
            job["attackers"][len(conns) - 1]["gateway_node"] = gw

        def players_for(victim, a):
            """(seller, seller_region, buyer, buyer_region) for attacker a in this round."""
            if scenario == "item":
                return victim, VICTIM_REGION, a["pid"], a["region"]
            return a["pid"], a["region"], victim, VICTIM_REGION

        job["phase"] = "attacking"
        per_round = []
        lats = []
        for rnd in range(rounds):
            job["round"] = rnd + 1
            victim = victims[rnd]
            involved = [victim] + [a["pid"] for a in attackers]
            if rnd == 0:
                job["snapshot_before"] = _row_state(involved, item_type_id)
            reqs = [str(uuid.uuid4()) for _ in attackers]   # double spend: a different trade per attacker
            t0 = [None]
            barrier = threading.Barrier(len(attackers), action=lambda: t0.__setitem__(0, time.perf_counter()))
            outcomes = [None] * len(attackers)
            sink = job["trace"] if rnd == 0 else None

            def worker(k):
                a = attackers[k]
                seller, s_reg, buyer, b_reg = players_for(victim, a)
                tc = TracedConn(conns[k], sink, a["actor"], t0)
                attempts = [0]      # counted here so rejected attackers report their retries too

                def attempt(cn):
                    attempts[0] += 1
                    return dupe.attack_trade(cn, mode, reqs[k], seller, s_reg, buyer, b_reg, item_type_id,
                                             DUPE_PRICE, window_ms / 1000, stale)
                barrier.wait()
                start = time.perf_counter()
                try:
                    stale = dupe.stale_read(tc, seller, buyer, item_type_id) if mode == "stale" else None
                    res, _ = run_txn(tc, attempt, isolation=dupe.ISOLATION[mode])
                    outcomes[k] = {"actor": a["actor"], "outcome": "replayed" if res.get("replayed") else "committed"}
                except ops.GameError as e:
                    outcomes[k] = {"actor": a["actor"], "outcome": "rejected", "detail": e.code}
                except psycopg.errors.UniqueViolation:
                    outcomes[k] = {"actor": a["actor"], "outcome": "rejected", "detail": "duplicate request_id"}
                except RetryLimit:
                    outcomes[k] = {"actor": a["actor"], "outcome": "gave_up"}
                except Exception as e:
                    outcomes[k] = {"actor": a["actor"], "outcome": "error", "detail": type(e).__name__}
                    job["errors"].append(f"{a['actor']}: {str(e).splitlines()[0][:160]}")
                outcomes[k]["ms"] = round((time.perf_counter() - start) * 1000, 1)
                outcomes[k]["retries"] = max(0, attempts[0] - 1)

            threads = [threading.Thread(target=worker, args=(k,), daemon=True) for k in range(len(attackers))]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            committed = sum(1 for o in outcomes if o["outcome"] == "committed")
            db_trades = q("SELECT count(*) AS n FROM trades WHERE request_id = ANY(%s)",
                          ([uuid.UUID(r) for r in set(reqs)],), one=True)["n"]
            per_round.append({"round": rnd + 1, "committed": committed, "db_trades": db_trades,
                              "duplicates": max(0, db_trades - 1), "outcomes": outcomes})
            lats += [o["ms"] for o in outcomes if o["outcome"] == "committed"]
            if rnd == 0:
                job["snapshot_after"] = _row_state(involved, item_type_id)
                job["first_round"] = per_round[0]
            job["progress"] = {"rounds_done": rnd + 1, "duplicates": sum(r["duplicates"] for r in per_round)}

        job["phase"] = "checking"
        with pool(REGIONS[0]).connection() as c:
            aud = jsonable(audit.run_audit(c))
        state["last_audit"] = {"t": time.time(), "result": aud}
        cleaned = False
        if not aud["passed"]:
            # The unsafe modes broke conservation on purpose; store a new baseline so the
            # next audit and experiment start clean (the failed audit is kept in the result).
            with pool(REGIONS[0]).connection() as c:
                audit.rebaseline(c)
            cleaned = True
        all_out = [o for r in per_round for o in r["outcomes"]]
        dupes = sum(r["duplicates"] for r in per_round)
        lats.sort()
        job["result"] = {
            "scenario": scenario, "mode": mode, "attackers": len(attackers),
            "window_ms": window_ms, "rounds": rounds,
            "duplicates": dupes, "rounds_with_duplicates": sum(1 for r in per_round if r["duplicates"]),
            "committed": sum(1 for o in all_out if o["outcome"] == "committed"),
            "replayed": sum(1 for o in all_out if o["outcome"] == "replayed"),
            "rejected": sum(1 for o in all_out if o["outcome"] == "rejected"),
            "gave_up": sum(1 for o in all_out if o["outcome"] == "gave_up"),
            "errors": sum(1 for o in all_out if o["outcome"] == "error"),
            "retries": sum(o["retries"] for o in all_out),
            "p50_ms": lats[len(lats) // 2] if lats else None,
            "items_created": dupes if scenario == "item" else 0,
            "coins_created": dupes * DUPE_PRICE if scenario == "coins" else 0,
            "audit": aud, "audit_passed": aud["passed"], "cleaned_up": cleaned,
            "per_round": [{k: v for k, v in r.items() if k != "outcomes"} for r in per_round],
        }
        job["phase"] = "done"
        log("dupe attack", f"{mode}, {scenario}, {len(attackers)} attackers × {rounds} rounds: "
                           f"{dupes} duplicates, audit {'passed' if aud['passed'] else 'FAILED (baseline reset)'}",
            dupes == 0)
    except Exception as e:
        job["phase"] = "failed"
        job["error"] = str(e).splitlines()[0]
        log("dupe attack", f"failed: {job['error']}", False)
    finally:
        for c in conns:
            try:
                c.close()
            except Exception:
                pass


# --------------------------------------------------------------------------- Harvest festival job (hot partition)

FESTIVAL_FIELD = 1
FESTIVAL_BUCKET_S = 0.25      # throughput timeline resolution


def _festival_rows():
    return q("SELECT shard, region::TEXT AS region, crop_remaining, initial_crop FROM festival_plots "
             "WHERE field_id = %s ORDER BY shard", (FESTIVAL_FIELD,))


def _festival_leases(rows) -> dict:
    """Which node holds the lease (serves the writes) for each sub-plot's range."""
    out = {}
    if not CRDB:
        return out
    for r in rows:
        x = try_q("SHOW RANGE FROM TABLE festival_plots FOR ROW (%s::crdb_internal_region, %s::INT, %s::INT)",
                  (r["region"], FESTIVAL_FIELD, r["shard"]), one=True)
        if x:
            out[r["shard"]] = {"node": x["lease_holder"], "range_id": x["range_id"],
                               "region": parse_locality(x.get("lease_holder_locality")).get("region")}
    return out


def festival_job(job: dict, mode: str, workers: int, stock: int, shards: int, window_ms: int):
    """`workers` players harvest the festival field until it is empty, using one mode."""
    conns = []
    coalescers = {}
    try:
        job["phase"] = "preparing"
        with pool(REGIONS[0]).connection() as c:
            run_sql_file(c, ROOT / "sql" / "02_festival.sql")      # idempotent: CREATE TABLE IF NOT EXISTS
        crop = q("SELECT item_type_id, name FROM item_catalog WHERE kind = 'crop' ORDER BY item_type_id LIMIT 1",
                 one=True)
        n = shards if mode == "sharded" else 1
        regions = festival.shard_regions(n, REGIONS)
        per = [stock // n + (1 if i < stock % n else 0) for i in range(n)]
        q("DELETE FROM festival_plots WHERE field_id = %s", (FESTIVAL_FIELD,))
        for i in range(n):
            q("INSERT INTO festival_plots (field_id, shard, region, item_type_id, crop_remaining, initial_crop) "
              "VALUES (%s, %s, %s, %s, %s, %s)", (FESTIVAL_FIELD, i, regions[i], crop["item_type_id"], per[i], per[i]))
        if CRDB:
            # Give every sub-plot its own range (its region's nodes hold it, as REGIONAL BY ROW
            # requires), then let the new ranges settle so no replica moves during the run.
            for i in range(n):
                try_q("ALTER TABLE festival_plots SPLIT AT VALUES (%s::crdb_internal_region, %s::INT, %s::INT)",
                      (regions[i], FESTIVAL_FIELD, i))
            job["phase"] = "settling"
            time.sleep(3)
        with pool(REGIONS[0]).connection() as c:
            audit.rebaseline(c)
        players = {r: [x["pid"] for x in q(
            "SELECT player_id::TEXT AS pid FROM players WHERE home_region = %s ORDER BY player_id LIMIT 400", (r,))]
            for r in REGIONS}
        if not all(players.values()):
            raise RuntimeError("no players loaded in some region")
        job["setup"] = {"crop": crop["name"], "item_type_id": crop["item_type_id"], "shards": n,
                        "leases_before": _festival_leases(_festival_rows())}

        shard_list = list(enumerate(regions))
        if mode == "batched":
            for r in REGIONS:
                c = psycopg.connect(region_dsn(r), autocommit=True, row_factory=dict_row, connect_timeout=5,
                                    application_name="dashboard-festival")
                c.execute("SET statement_timeout = '20s'")
                conns.append(c)
                coalescers[r] = festival.Coalescer(c, run_txn, FESTIVAL_FIELD, 0, regions[0], crop["item_type_id"],
                                                   window_ms / 1000)
                coalescers[r].start()
        else:
            for k in range(workers):
                c = psycopg.connect(region_dsn(REGIONS[k % len(REGIONS)]), autocommit=True, row_factory=dict_row,
                                    connect_timeout=5, application_name="dashboard-festival")
                c.execute("SET statement_timeout = '20s'")
                conns.append(c)

        lat, done_at = [], []
        stats = collections.Counter()
        lock = threading.Lock()
        t0 = [None]
        barrier = threading.Barrier(workers, action=lambda: t0.__setitem__(0, time.perf_counter()))

        def worker(k):
            region = REGIONS[k % len(REGIONS)]
            rnd = random.Random(k)
            barrier.wait()
            while True:
                pid = rnd.choice(players[region])
                attempts = [0]
                start = time.perf_counter()
                try:
                    if mode == "batched":
                        coalescers[region].submit(pid, region)
                    else:
                        def attempt(cn):
                            attempts[0] += 1
                            return festival.harvest_one(cn, FESTIVAL_FIELD, shard_list, pid, region,
                                                        crop["item_type_id"], rnd)
                        run_txn(conns[k], attempt)
                except ops.SoldOut:
                    return
                except RetryLimit:
                    with lock:
                        stats["gave_up"] += 1
                    continue
                except Exception as e:
                    with lock:
                        stats["errors"] += 1
                        job["errors"].append(type(e).__name__)
                        too_many = stats["errors"] > 50
                    if too_many:
                        return
                    time.sleep(0.05)
                    continue
                end = time.perf_counter()
                with lock:
                    lat.append((end - start) * 1000)
                    done_at.append(end - t0[0])
                    stats["retries"] += max(0, attempts[0] - 1)
                    job["harvested"] += 1

        job["phase"] = "harvesting"
        threads = [threading.Thread(target=worker, args=(k,), daemon=True) for k in range(workers)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        for co in coalescers.values():
            co.stop_ev.set()

        job["phase"] = "checking"
        rows = _festival_rows()
        leases = _festival_leases(rows)
        consumed = sum(r["initial_crop"] - r["crop_remaining"] for r in rows)
        with pool(REGIONS[0]).connection() as c:
            aud = jsonable(audit.run_audit(c))
        state["last_audit"] = {"t": time.time(), "result": aud}
        seconds = max(done_at) if done_at else 0
        buckets = collections.Counter(int(t / FESTIVAL_BUCKET_S) for t in done_at)
        nb = int(seconds / FESTIVAL_BUCKET_S) + 1 if done_at else 0
        lat.sort()

        def p(v):
            return round(lat[min(len(lat) - 1, int(len(lat) * v))], 1) if lat else None
        batches = [b for co in coalescers.values() for b in co.batches]
        retries = stats["retries"] + sum(co.retries for co in coalescers.values())
        job["result"] = {
            "mode": mode, "workers": workers, "stock": stock, "shards": n, "window_ms": window_ms,
            "crop": crop["name"], "harvested": len(lat), "consumed": consumed, "correct": consumed == len(lat),
            "seconds": round(seconds, 2), "throughput_per_s": round(len(lat) / seconds, 1) if seconds else None,
            "p50_ms": p(0.5), "p99_ms": p(0.99), "max_ms": round(lat[-1], 1) if lat else None,
            "retries": retries, "retries_per_harvest": round(retries / len(lat), 3) if lat else None,
            "gave_up": stats["gave_up"], "errors": stats["errors"],
            "batches": len(batches), "avg_batch": round(sum(batches) / len(batches), 1) if batches else None,
            "lease_nodes": sorted({v["node"] for v in leases.values()}),
            "per_shard": [{"shard": r["shard"], "region": r["region"], "harvested": r["initial_crop"] - r["crop_remaining"],
                           "initial": r["initial_crop"], "lease_node": leases.get(r["shard"], {}).get("node"),
                           "lease_region": leases.get(r["shard"], {}).get("region")} for r in rows],
            "timeline": [[round(i * FESTIVAL_BUCKET_S, 2), round(buckets.get(i, 0) / FESTIVAL_BUCKET_S, 1)]
                         for i in range(nb)],
            "audit": aud, "audit_passed": aud["passed"],
        }
        job["phase"] = "done"
        r = job["result"]
        log("festival", f"{mode}{f' ({n} sub-plots)' if mode == 'sharded' else ''}, {workers} players, "
                        f"{stock} crops: {r['throughput_per_s']} harvests/s, p99 {r['p99_ms']} ms, "
                        f"{retries} retries, audit {'passed' if aud['passed'] else 'FAILED'}", aud["passed"])
    except Exception as e:
        job["phase"] = "failed"
        job["error"] = str(e).splitlines()[0]
        log("festival", f"failed: {job['error']}", False)
    finally:
        for co in coalescers.values():
            co.stop_ev.set()
        for c in conns:
            try:
                c.close()
            except Exception:
                pass


# --------------------------------------------------------------------------- local docker controls

class LocalDocker:
    IMG = "nicolaka/netshoot:v0.13"

    def client(self):
        import docker
        return docker.from_env(timeout=10)

    def available(self) -> bool:
        try:
            self.client().ping()
            return True
        except Exception:
            return False

    def nodes(self):
        out = []
        for c in self.client().containers.list(all=True):
            svc = c.labels.get("com.docker.compose.service", "")
            if re.fullmatch(r"roach\d+", svc):
                out.append({"service": svc, "container": c.name, "status": c.status,
                            "project": c.labels.get("com.docker.compose.project")})
        return sorted(out, key=lambda x: int(x["service"][5:]))

    def _container(self, service):
        for c in self.client().containers.list(all=True):
            if c.labels.get("com.docker.compose.service") == service:
                return c
        raise HTTPException(404, f"no local container for {service}")

    def kill(self, service):
        self._container(service).kill()

    def start(self, service):
        self._container(service).start()

    def netem(self, delay_ms: int):
        """Add delay_ms one-way between nodes of different regions, for the nodes on this machine."""
        nodes = node_list()
        region_of_host = {}
        for n in nodes:
            host = (n["address"] or "").rsplit(":", 1)[0]
            try:
                region_of_host[socket.gethostbyname(host)] = n["region"]
            except Exception:
                pass
            region_of_host[host] = n["region"]
        cli = self.client()
        done = []
        for info in self.nodes():
            if info["status"] != "running":
                continue
            c = self._container(info["service"])
            my_region = next((n["region"] for n in nodes if (n["address"] or "").startswith(info["service"] + ":")),
                             None)
            if my_region is None:   # several laptops: say which region this laptop runs
                my_region = os.environ.get("LOCAL_REGION")
            if my_region is None:
                raise HTTPException(400, "Set LOCAL_REGION (e.g. us-east) for the dashboard on this laptop")
            others = sorted({ip for ip, reg in region_of_host.items()
                             if reg != my_region and re.fullmatch(r"[\d.]+", ip)})
            script = "tc qdisc del dev eth0 root 2>/dev/null || true"
            if delay_ms > 0 and others:
                script += "; tc qdisc add dev eth0 root handle 1: prio bands 4"
                script += f"; tc qdisc add dev eth0 parent 1:4 handle 40: netem delay {int(delay_ms)}ms"
                for ip in others:
                    script += f"; tc filter add dev eth0 parent 1:0 protocol ip prio 1 u32 match ip dst {ip}/32 flowid 1:4"
            cli.containers.run(self.IMG, ["sh", "-c", script], remove=True, network_mode=f"container:{c.id}",
                               cap_add=["NET_ADMIN"])
            done.append(f"{info['service']} ({my_region}): {delay_ms} ms to {len(others)} other-region nodes")
        return done


docker_ctl = LocalDocker()


# --------------------------------------------------------------------------- app

@asynccontextmanager
async def lifespan(_app):
    for r in REGIONS:
        pools[r] = ConnectionPool(region_dsn(r), min_size=1, max_size=10, configure=_configure, open=False,
                                  timeout=5)
        pools[r].open(wait=False)
    stop = threading.Event()
    threading.Thread(target=heartbeat_writer, args=(stop,), daemon=True).start()
    threading.Thread(target=sampler, args=(stop,), daemon=True).start()
    log("dashboard", f"started ({'CockroachDB' if CRDB else 'PostgreSQL test mode'})")
    yield
    stop.set()
    load.stop_ev.set()
    for p in pools.values():
        p.close()


app = FastAPI(title="FarmGrid Control Center", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=HERE / "static"), name="static")
RESULT_DIRS = [d for d in (ROOT / "results", ROOT / "results_milestone2", ROOT / "results_milestone3") if d.exists()]


@app.get("/")
def index():
    return FileResponse(HERE / "static" / "index.html")


@app.get("/api/overview")
def overview():
    nodes = cached("nodes", 3, node_list)
    version = cached("version", 600, lambda: try_q("SELECT version() AS v", one=True, default={"v": "?"})["v"])
    info = cached("dbinfo", 60, lambda: {
        "regions": [jsonable(r) for r in try_q("SHOW REGIONS FROM DATABASE farm", default=[]) or []] if CRDB else [],
        "survival": (try_q("SHOW SURVIVAL GOAL FROM DATABASE farm", one=True) or {}).get("survival_goal") if CRDB else None,
    })
    last = history[-1] if history else None
    return {"dialect": "CockroachDB" if CRDB else "PostgreSQL (test mode)", "version": version,
            "nodes": nodes, "regions": REGIONS, "db": info, "latest": last,
            "last_audit": state["last_audit"], "load": load.window(5), "uptime_s": round(time.time() - state["started"]),
            "docker": cached("docker", 15, docker_ctl.available)}


@app.get("/api/metrics")
def metrics(since: float = 0):
    return {"samples": [s for s in history if s["t"] > since]}


@app.get("/api/tables")
def tables():
    return cached("tables", 20, table_overview)


@app.get("/api/placement")
def placement(refresh: bool = False):
    if refresh:
        drop_cache("placement")
    return cached("placement", 60, replica_placement)


@app.get("/api/partitions")
def partitions(table: str = "players"):
    if not CRDB:
        return {"rows": []}
    if not re.fullmatch(r"[a-z_]+", table):
        raise HTTPException(400, "bad table name")
    return {"rows": jsonable(try_q(f"SHOW PARTITIONS FROM TABLE {table}", default=[]))}


@app.get("/api/activity")
def get_activity():
    return list(activity)


# --- play -------------------------------------------------------------------------

@app.get("/api/play/random-player")
def random_player(region: str = "us-west"):
    row = try_q("SELECT player_id::TEXT AS pid FROM players WHERE home_region = %s AND player_id >= %s "
                "ORDER BY player_id LIMIT 1", (region, uuid.uuid4()), one=True)
    row = row or q("SELECT player_id::TEXT AS pid FROM players WHERE home_region = %s LIMIT 1", (region,), one=True)
    if not row:
        raise HTTPException(404, "no players in that region")
    return {"player_id": row["pid"]}


@app.get("/api/play/player/{player_id}")
def view_player(player_id: uuid.UUID, region: str | None = None):
    home = try_q("SELECT home_region::TEXT AS r FROM players WHERE player_id = %s", (player_id,), one=True)
    if not home:
        raise HTTPException(404, "player not found")
    via = region or home["r"]
    res = game_call(via, lambda c: {"player": ops.get_player(c, player_id), "farm": ops.get_farm(c, player_id)})
    if res["ok"]:
        names = {r["item_type_id"]: r["name"] for r in cached("catalog", 600, lambda: q(
            "SELECT item_type_id, name FROM item_catalog"))}
        for row in res["result"]["farm"]["inventory"]:
            row["name"] = names.get(row["item_type_id"])
        for row in res["result"]["farm"]["plots"]:
            row["crop_name"] = names.get(row["crop_type_id"]) if row["crop_type_id"] else None
    return res


class PlantBody(BaseModel):
    player_id: uuid.UUID
    plot_id: uuid.UUID
    crop_type_id: int = Field(1, ge=1, le=8)


class PlotBody(BaseModel):
    player_id: uuid.UUID
    plot_id: uuid.UUID | None = None


class BuyBody(BaseModel):
    player_id: uuid.UUID
    field_id: int = 1
    mode: str = Field("pessimistic", pattern="^(serializable|pessimistic|optimistic)$")


class TradeBody(BaseModel):
    seller_id: uuid.UUID
    buyer_id: uuid.UUID
    item_type_id: int
    quantity: int = Field(1, gt=0)
    price: int = Field(10, ge=0)
    request_id: uuid.UUID | None = None


def home_region(pid) -> str:
    r = q("SELECT home_region::TEXT AS r FROM players WHERE player_id = %s", (pid,), one=True)
    if not r:
        raise HTTPException(404, "player not found")
    return r["r"]


@app.post("/api/play/plant")
def play_plant(b: PlantBody):
    reg = home_region(b.player_id)
    res = game_call(reg, lambda c: ops.plant(c, b.player_id, b.plot_id, b.crop_type_id))
    log("play", f"plant crop {b.crop_type_id} for {str(b.player_id)[:8]}: {'ok' if res['ok'] else res['code']}", res["ok"])
    return res


@app.post("/api/play/harvest")
def play_harvest(b: PlotBody):
    reg = home_region(b.player_id)
    res = game_call(reg, lambda c: ops.harvest(c, b.player_id, reg, b.plot_id, random.randint(1, 5)))
    log("play", f"harvest for {str(b.player_id)[:8]}: {'ok' if res['ok'] else res['code']}", res["ok"])
    return res


@app.post("/api/play/skip-growth")
def play_skip(b: PlotBody):
    """Demo shortcut: make this player's growing crops ready now."""
    reg = home_region(b.player_id)
    res = game_call(reg, lambda c: c.execute(
        "UPDATE farm_plots SET ready_at = now() - INTERVAL '1 second' WHERE owner_id = %s "
        "AND crop_type_id IS NOT NULL AND ready_at > now()", (b.player_id,)).rowcount)
    log("play", f"skipped growth time for {str(b.player_id)[:8]} ({res.get('result')} plots)")
    return res


@app.post("/api/play/buy")
def play_buy(b: BuyBody):
    reg = home_region(b.player_id)
    res = game_call(reg, lambda c: ops.buy_from_field(c, b.player_id, reg, b.field_id, b.mode),
                    isolation=ISOLATION[b.mode])
    log("play", f"buy golden seed from field {b.field_id} ({b.mode}): {'ok' if res['ok'] else res['code']}", res["ok"])
    return res


@app.post("/api/play/trade")
def play_trade(b: TradeBody):
    sreg, breg = home_region(b.seller_id), home_region(b.buyer_id)
    rid = str(b.request_id or uuid.uuid4())
    res = game_call(sreg, lambda c: ops.trade(c, rid, b.seller_id, sreg, b.buyer_id, breg, b.item_type_id,
                                              b.quantity, b.price))
    res["request_id"] = rid
    res["cross_region"] = sreg != breg
    res["seller_region"], res["buyer_region"] = sreg, breg
    replay = res["ok"] and res["result"].get("replayed")
    log("play", f"trade {sreg}->{breg} item {b.item_type_id} x{b.quantity} for {b.price}: "
                f"{'replayed (no double charge)' if replay else 'ok' if res['ok'] else res['code']}", res["ok"])
    return res


@app.get("/api/play/fields")
def play_fields(region: str | None = None):
    sql = ("SELECT field_id, region::TEXT AS region, item_type_id, quantity_remaining, initial_quantity, epoch "
           "FROM shared_fields")
    params = ()
    if region:
        sql += " WHERE region = %s"
        params = (region,)
    return q(sql + " ORDER BY field_id LIMIT 40", params)


@app.get("/api/play/leaderboard")
def play_leaderboard(region: str = "eu-west", fresh: bool = False, limit: int = 10):
    with pool(region).connection() as c:
        rows, ms = timed(lambda: ops.leaderboard(c, limit, follower=not fresh))
    return {"region": region, "follower_read": not fresh and CRDB, "ms": ms, "rows": jsonable(rows)}


# --- load ---------------------------------------------------------------------------

class LoadBody(BaseModel):
    workers: int = Field(12, ge=1, le=96)
    think_ms: int = Field(0, ge=0, le=5000)
    mix: dict[str, float] | None = None


@app.post("/api/load/start")
def load_start(b: LoadBody):
    mix = b.mix or {k: v for k, v in load_config().get("workload", {}).items()
                    if k in ("view_farm", "plant_or_harvest", "leaderboard_or_presence", "trade", "buy_from_field")}
    load.start(b.workers, b.think_ms, mix)
    return load.summary()


@app.post("/api/load/stop")
def load_stop():
    load.stop()
    return load.summary()


@app.get("/api/load")
def load_status():
    return load.summary()


# --- experiments ----------------------------------------------------------------------

class SeedBody(BaseModel):
    mode: str = Field("pessimistic", pattern="^(serializable|pessimistic|optimistic|unsafe)$")
    buyers: int = Field(16, ge=1, le=64)
    stock: int = Field(100, ge=1, le=2000)
    field_id: int = 1


def experiment_running():
    """Experiments rebaseline the audit, so only one runs at a time."""
    busy = next((j for j in jobs.values() if j["phase"] not in ("done", "failed")), None)
    if busy:
        raise HTTPException(409, f"another experiment is still running ({busy.get('kind', 'experiment')})")


@app.post("/api/exp/seed-drop")
def seed_drop(b: SeedBody):
    experiment_running()
    jid = uuid.uuid4().hex[:8]
    jobs[jid] = {"id": jid, "kind": "seed-drop", "phase": "queued", "bought": 0, "retries": 0, "errors": [],
                 "params": b.model_dump(), "t": time.time()}
    threading.Thread(target=seed_drop_job, args=(jobs[jid], b.mode, b.buyers, b.stock, b.field_id),
                     daemon=True).start()
    log("seed drop", f"started: {b.mode}, {b.buyers} buyers, {b.stock} seeds, field {b.field_id}")
    return jobs[jid]


class DupeBody(BaseModel):
    scenario: str = Field("item", pattern="^(item|coins)$")
    mode: str = Field("naive", pattern="^(naive|stale|serializable|for_update|reference)$")
    attackers: int = Field(2, ge=2, le=6)
    window_ms: int = Field(100, ge=0, le=500)
    rounds: int = Field(1, ge=1, le=50)


@app.post("/api/exp/dupe")
def dupe_attack(b: DupeBody):
    if b.mode == "stale" and not CRDB:
        raise HTTPException(400, "Stale mode needs follower reads (CockroachDB).")
    experiment_running()
    jid = uuid.uuid4().hex[:8]
    jobs[jid] = {"id": jid, "kind": "dupe", "phase": "queued", "params": b.model_dump(), "t": time.time(),
                 "trace": [], "errors": [], "round": 0}
    threading.Thread(target=dupe_job, args=(jobs[jid], b.scenario, b.mode, b.attackers, b.window_ms,
                                            b.rounds), daemon=True).start()
    log("dupe attack", f"started: {b.mode}, {b.scenario}, {b.attackers} attackers, "
                       f"{b.window_ms} ms window, {b.rounds} rounds")
    return {k: v for k, v in jobs[jid].items() if k != "trace"}


class FestivalBody(BaseModel):
    mode: str = Field("single", pattern="^(single|sharded|batched)$")
    workers: int = Field(32, ge=4, le=64)
    stock: int = Field(300, ge=100, le=5000)
    shards: int = Field(12, ge=2, le=16)
    window_ms: int = Field(10, ge=2, le=100)


@app.post("/api/exp/festival")
def harvest_festival(b: FestivalBody):
    experiment_running()
    jid = uuid.uuid4().hex[:8]
    jobs[jid] = {"id": jid, "kind": "festival", "phase": "queued", "params": b.model_dump(), "t": time.time(),
                 "harvested": 0, "errors": []}
    threading.Thread(target=festival_job, args=(jobs[jid], b.mode, b.workers, b.stock, b.shards, b.window_ms),
                     daemon=True).start()
    log("festival", f"started: {b.mode}, {b.workers} players, {b.stock} crops"
                    f"{f', {b.shards} sub-plots' if b.mode == 'sharded' else ''}"
                    f"{f', {b.window_ms} ms batches' if b.mode == 'batched' else ''}")
    return jobs[jid]


@app.get("/api/exp/jobs")
def list_jobs(kind: str | None = None):
    js = [j for j in jobs.values() if kind is None or j.get("kind") == kind]
    # the list view leaves out the (large) SQL traces; fetch one job for its trace
    return [{k: v for k, v in j.items() if k != "trace"} for j in sorted(js, key=lambda j: -j["t"])[:20]]


@app.get("/api/exp/jobs/{jid}")
def get_job(jid: str):
    if jid not in jobs:
        raise HTTPException(404, "no such job")
    return jobs[jid]


@app.get("/api/exp/read-compare")
def read_compare(region: str = "eu-west", n: int = 20):
    """Strong vs follower reads of the leaderboard and the heartbeat row from one region."""
    out = {"region": region, "strong": [], "follower": [], "strong_stale": [], "follower_stale": []}
    with pool(region).connection() as c:
        for _ in range(max(1, min(n, 100))):
            for kind in ("strong", "follower"):
                _, ms = timed(lambda: ops.leaderboard(c, 10, follower=kind == "follower"))
                out[kind].append(ms)
                row = c.execute("SELECT client_ts FROM heartbeat" + ops.follower_clause(kind == "follower") +
                                " WHERE id = %s", (HEARTBEAT_ID,)).fetchone()
                if row:
                    out[kind + "_stale"].append(time.time() - row["client_ts"])

    def summ(v):
        v = sorted(v)
        return {"p50": round(v[len(v) // 2], 2), "p99": round(v[min(len(v) - 1, int(len(v) * 0.99))], 2)} if v else {}

    def mean(v):
        return round(sum(v) / len(v), 2) if v else None
    res = {"region": region, "n": n, "strong_ms": summ(out["strong"]), "follower_ms": summ(out["follower"]),
           "strong_stale_s": mean(out["strong_stale"]), "follower_stale_s": mean(out["follower_stale"])}
    log("tiers", f"read compare from {region}: strong p50 {res['strong_ms'].get('p50')} ms, follower p50 "
                 f"{res['follower_ms'].get('p50')} ms, follower {res['follower_stale_s']} s old")
    return res


@app.get("/api/explain")
def explain(kind: str = "local"):
    """EXPLAIN ANALYZE of a local, a cross-region and a follower-read query."""
    queries = {
        "local": "SELECT * FROM farm_plots WHERE owner_id = (SELECT player_id FROM players "
                 "WHERE home_region = 'us-west' LIMIT 1)",
        "cross": "SELECT p.home_region, max(w.coins) FROM players p JOIN wallets w ON w.player_id = p.player_id GROUP BY 1",
        "follower": "SELECT player_id, score FROM leaderboard" + ops.follower_clause(True) +
                    " ORDER BY score DESC LIMIT 10",
    }
    if kind not in queries:
        raise HTTPException(400, "kind must be local, cross or follower")
    rows = q(("EXPLAIN ANALYZE " if CRDB else "EXPLAIN ANALYZE ") + queries[kind])
    return {"sql": queries[kind], "plan": [str(next(iter(r.values()))) for r in rows]}


# --- SQL console -----------------------------------------------------------------------

class SqlBody(BaseModel):
    sql: str
    region: str = "us-west"
    allow_write: bool = False
    max_rows: int = Field(500, ge=1, le=5000)


@app.post("/api/sql")
def run_sql(b: SqlBody):
    if b.region not in REGIONS:
        raise HTTPException(400, "unknown region")
    t0 = time.perf_counter()
    results = []
    try:
        with psycopg.connect(region_dsn(b.region), autocommit=True, connect_timeout=5,
                             application_name="dashboard-sql") as c:
            c.execute("SET statement_timeout = '30s'")
            if not b.allow_write:
                c.execute("SET default_transaction_read_only = on")
            gw = gateway_node(c)
            cur = c.cursor()
            cur.execute(b.sql)
            while True:
                if cur.description:
                    cols = [d.name for d in cur.description]
                    rows = cur.fetchmany(b.max_rows)
                    more = cur.fetchone() is not None
                    results.append({"columns": cols, "rows": [[jsonable(v) for v in r] for r in rows],
                                    "truncated": more, "status": cur.statusmessage})
                else:
                    results.append({"columns": [], "rows": [], "status": cur.statusmessage, "rowcount": cur.rowcount})
                if not cur.nextset():
                    break
    except psycopg.Error as e:
        msg = str(e).strip()
        log("sql", f"[{b.region}] error: {msg.splitlines()[0][:120]}", False)
        return {"ok": False, "error": msg, "ms": round((time.perf_counter() - t0) * 1000, 2)}
    ms = round((time.perf_counter() - t0) * 1000, 2)
    first = b.sql.strip().split()[0].upper() if b.sql.strip() else ""
    if b.allow_write or first not in ("SELECT", "SHOW", "EXPLAIN", "WITH"):
        log("sql", f"[{b.region}{', write' if b.allow_write else ''}] {b.sql.strip()[:120]}")
    return {"ok": True, "results": results, "ms": ms, "gateway_node": gw, "region": b.region}


# --- admin ----------------------------------------------------------------------------------

SETTINGS = ["kv.closed_timestamp.target_duration", "sql.txn.read_committed_isolation.enabled",
            "server.time_until_store_dead", "kv.rangefeed.enabled"]


@app.get("/api/admin/state")
def admin_state():
    out = {"settings": {}, "survival": None, "localities": {}, "docker": None,
           "heartbeat_writer": state["heartbeat_writer"]}
    if CRDB:
        for s in SETTINGS:
            r = try_q(f"SHOW CLUSTER SETTING {s}", one=True)
            out["settings"][s] = str(next(iter(r.values()))) if r else None
        r = try_q("SHOW SURVIVAL GOAL FROM DATABASE farm", one=True)
        out["survival"] = r.get("survival_goal") if r else None
        for r in try_q("SELECT name AS t, locality FROM crdb_internal.tables WHERE database_name = current_database() "
                       "AND drop_time IS NULL AND name IN ('leaderboard', 'item_catalog', 'heartbeat')",
                       default=[]) or []:
            out["localities"][r["t"]] = r["locality"]
    if docker_ctl.available():
        try:
            out["docker"] = docker_ctl.nodes()
        except Exception as e:
            out["docker_error"] = str(e)
    return out


class AdminBody(BaseModel):
    field_id: int | None = None
    quantity: int | None = None
    seconds: float | None = None
    goal: str | None = None
    table: str | None = None
    locality: str | None = None
    service: str | None = None
    delay_ms: int | None = None
    enabled: bool | None = None


def need_crdb():
    if not CRDB:
        raise HTTPException(400, "This action needs CockroachDB (the dashboard is in PostgreSQL test mode).")


@app.post("/api/admin/{action}")
def admin(action: str, b: AdminBody):
    try:
        if action == "audit":
            with pool(REGIONS[0]).connection() as c:
                res = jsonable(audit.run_audit(c))
            state["last_audit"] = {"t": time.time(), "result": res}
            log("admin", f"audit {'passed' if res['passed'] else 'FAILED'}", res["passed"])
            return res
        if action == "rebaseline":
            with pool(REGIONS[0]).connection() as c:
                s = audit.rebaseline(c)
            log("admin", f"audit baseline reset (total coins {s['total_coins']:,})")
            return {"total_coins": s["total_coins"]}
        if action == "refresh-leaderboard":
            with pool(REGIONS[0]).connection() as c:
                n = ops.refresh_leaderboard(c)
            log("admin", f"leaderboard refreshed ({n} rows)")
            return {"rows": n}
        if action == "restock":
            if b.field_id is None or not b.quantity or b.quantity < 0:
                raise HTTPException(400, "field_id and quantity are required")
            q("UPDATE shared_fields SET quantity_remaining = %s, initial_quantity = %s, epoch = epoch + 1 "
              "WHERE field_id = %s", (b.quantity, b.quantity, b.field_id))
            with pool(REGIONS[0]).connection() as c:
                audit.rebaseline(c)
            log("admin", f"field {b.field_id} restocked with {b.quantity} seeds (audit baseline reset)")
            return {"ok": True}
        if action == "heartbeat":
            state["heartbeat_writer"] = bool(b.enabled)
            log("admin", f"heartbeat writer {'on' if b.enabled else 'off'}")
            return {"heartbeat_writer": state["heartbeat_writer"]}
        if action == "closed-timestamp":
            need_crdb()
            if not b.seconds or not 0.2 <= b.seconds <= 30:
                raise HTTPException(400, "seconds must be between 0.2 and 30")
            q(f"SET CLUSTER SETTING kv.closed_timestamp.target_duration = '{float(b.seconds)}s'")
            log("admin", f"closed timestamp target set to {b.seconds}s (follower reads lag about this much)")
            return {"ok": True}
        if action == "survival":
            need_crdb()
            if b.goal not in ("zone", "region"):
                raise HTTPException(400, "goal must be zone or region")
            q(f"ALTER DATABASE farm SURVIVE {b.goal.upper()} FAILURE")
            drop_cache()
            log("admin", f"survival goal set to SURVIVE {b.goal.upper()} FAILURE (replicas rebalance over minutes)")
            return {"ok": True}
        if action == "locality":
            need_crdb()
            if b.table not in ("leaderboard", "heartbeat") or b.locality not in ("global", "primary"):
                raise HTTPException(400, "table must be leaderboard or heartbeat; locality global or primary")
            clause = "GLOBAL" if b.locality == "global" else "REGIONAL BY TABLE IN PRIMARY REGION"
            q(f"ALTER TABLE {b.table} SET LOCALITY {clause}")
            drop_cache()
            log("admin", f"{b.table} locality set to {clause}")
            return {"ok": True}
        if action in ("kill-node", "start-node"):
            if not b.service or not re.fullmatch(r"roach\d+", b.service):
                raise HTTPException(400, "service must look like roach2")
            (docker_ctl.kill if action == "kill-node" else docker_ctl.start)(b.service)
            drop_cache("nodes")
            log("admin", f"{'killed' if action == 'kill-node' else 'started'} {b.service} (local Docker)",
                action == "start-node")
            return {"ok": True}
        if action == "netem":
            if b.delay_ms is None or not 0 <= b.delay_ms <= 500:
                raise HTTPException(400, "delay_ms must be 0..500")
            done = docker_ctl.netem(int(b.delay_ms))
            log("admin", f"network delay {b.delay_ms} ms one-way between regions on {len(done)} local nodes")
            return {"ok": True, "applied": done}
    except HTTPException:
        raise
    except psycopg.Error as e:
        msg = str(e).strip().splitlines()[0]
        log("admin", f"{action} failed: {msg}", False)
        raise HTTPException(400, msg)
    except Exception as e:
        log("admin", f"{action} failed: {e}", False)
        raise HTTPException(500, str(e))
    raise HTTPException(404, f"unknown action {action}")


# --- results ------------------------------------------------------------------------------

@app.get("/api/results")
def results():
    out = []
    for d in RESULT_DIRS:
        for p in sorted(d.iterdir()):
            if p.suffix in (".json", ".png", ".txt", ".log"):
                out.append({"dir": d.name, "name": p.name, "kind": p.suffix[1:], "bytes": p.stat().st_size,
                            "mtime": p.stat().st_mtime})
    return out


@app.get("/api/results/{dirname}/{name}")
def result_file(dirname: str, name: str):
    d = next((x for x in RESULT_DIRS if x.name == dirname), None)
    if d is None or "/" in name or name.startswith("."):
        raise HTTPException(404, "not found")
    p = d / name
    if not p.is_file():
        raise HTTPException(404, "not found")
    if p.suffix == ".png":
        return FileResponse(p)
    text = p.read_text(errors="replace")
    if p.suffix == ".json":
        try:
            return json.loads(text)
        except Exception:
            pass
    return {"text": text[:200000]}
