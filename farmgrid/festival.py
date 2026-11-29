"""Harvest festival: many players harvest one shared field at once (hot partition).

Partitioning spreads *different* keys over nodes, but one hot key lives in one
range with one leaseholder, so every harvest of the famous field queues on the
same row however many nodes the cluster has. Three ways to harvest it:

  single   One row for the whole field. Each harvest is one conditional
           decrement (UPDATE ... WHERE crop_remaining > 0), so it is correct,
           but every harvest waits for the previous one's row lock.
  sharded  Key splitting: the field is N sub-plots (rows), spread over the
           regions and split into their own ranges. A player harvests a random
           sub-plot in their home region, falling back to the others when it
           is empty, so writers rarely meet on the same row.
  batched  Request coalescing: a per-region coalescer collects the harvests
           that arrive within a short window and applies them as ONE
           transaction (one decrement of k, one multi-row inventory upsert).

All three are correct (CHECK crop_remaining >= 0, and the audit counts the
field's crop as items); they differ in how much they queue on the hot row.
"""
import collections
import queue
import random
import threading
import time

from farmgrid import ops

MODES = ("single", "sharded", "batched")


def shard_regions(n_shards: int, regions: list[str]) -> list[str]:
    """Region of each sub-plot: round-robin over the regions (shard 0 in the first)."""
    return [regions[i % len(regions)] for i in range(n_shards)]


def harvest_one(conn, field_id, shards, player_id, player_region, item_type_id, rnd=random):
    """Harvest one crop for one player (single and sharded modes). Runs inside run_txn().

    shards: list of (shard, region) to try. With one entry this is the single-row field;
    with several, the player's home-region sub-plots are tried first, in random order.
    """
    local = [s for s in shards if s[1] == player_region]
    other = [s for s in shards if s[1] != player_region]
    rnd.shuffle(local)
    rnd.shuffle(other)
    for shard, region in local + other:
        r = conn.execute(
            "UPDATE festival_plots SET crop_remaining = crop_remaining - 1 "
            "WHERE region = %s AND field_id = %s AND shard = %s AND crop_remaining > 0 RETURNING crop_remaining",
            (region, field_id, shard)).fetchone()
        if r:
            ops.add_inventory(conn, player_id, player_region, item_type_id, 1)
            return {"shard": shard, "remaining": r["crop_remaining"]}
    raise ops.SoldOut("the field has been harvested out")


def harvest_batch(conn, field_id, shard, shard_region, item_type_id, requests):
    """Apply a batch of harvests as one transaction (batched mode). Runs inside run_txn().

    requests: list of (player_id, player_region), in arrival order.
    Returns how many were granted (the first k; the rest found the field empty).
    """
    row = conn.execute("SELECT crop_remaining FROM festival_plots WHERE region = %s AND field_id = %s AND shard = %s "
                       "FOR UPDATE", (shard_region, field_id, shard)).fetchone()
    granted = min(len(requests), row["crop_remaining"] if row else 0)
    if granted == 0:
        return 0
    conn.execute("UPDATE festival_plots SET crop_remaining = crop_remaining - %s "
                 "WHERE region = %s AND field_id = %s AND shard = %s", (granted, shard_region, field_id, shard))
    # One upsert for all players in the batch (a player may appear twice, so add up first).
    per_player = collections.Counter(requests[:granted])
    one = "(%s, %s, %s, %s)"
    params = []
    for (pid, reg), n in per_player.items():
        params += [pid, item_type_id, reg, n]
    conn.execute("INSERT INTO inventory (player_id, item_type_id, region, quantity) VALUES " +
                 ", ".join([one] * len(per_player)) +
                 " ON CONFLICT (player_id, item_type_id) DO UPDATE SET quantity = inventory.quantity + excluded.quantity",
                 params)
    return granted


class Coalescer(threading.Thread):
    """Collects harvest requests for `window_s` and applies each batch as one transaction.

    One coalescer per region gateway, as each regional API instance would run its own.
    Holds no game state: requests wait in memory only until their batch commits.
    """

    def __init__(self, conn, run_txn, field_id, shard, shard_region, item_type_id, window_s, max_batch=200):
        super().__init__(daemon=True)
        self.conn, self.run_txn = conn, run_txn
        self.args = (field_id, shard, shard_region, item_type_id)
        self.window_s, self.max_batch = window_s, max_batch
        self.q = queue.Queue()
        self.stop_ev = threading.Event()
        self.batches = []        # sizes of committed batches
        self.retries = 0

    def submit(self, player_id, player_region, timeout=30):
        req = {"key": (player_id, player_region), "done": threading.Event(), "granted": False, "error": None}
        self.q.put(req)
        if not req["done"].wait(timeout):
            raise TimeoutError("batch did not complete")
        if req["error"]:
            raise RuntimeError(req["error"])
        if not req["granted"]:
            raise ops.SoldOut("the field has been harvested out")
        return req

    def run(self):
        while not self.stop_ev.is_set():
            try:
                batch = [self.q.get(timeout=0.1)]
            except queue.Empty:
                continue
            deadline = time.perf_counter() + self.window_s
            while len(batch) < self.max_batch:
                left = deadline - time.perf_counter()
                if left <= 0:
                    break
                try:
                    batch.append(self.q.get(timeout=left))
                except queue.Empty:
                    break
            try:
                granted, retries = self.run_txn(
                    self.conn, lambda c: harvest_batch(c, *self.args, [r["key"] for r in batch]))
                self.retries += retries
                self.batches.append(len(batch))
                for i, r in enumerate(batch):
                    r["granted"] = i < granted
            except Exception as e:
                for r in batch:
                    r["error"] = f"{type(e).__name__}: {str(e).splitlines()[0][:120] if str(e) else ''}"
            for r in batch:
                r["done"].set()
