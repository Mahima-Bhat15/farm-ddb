"""Dupe attack: the same trade sent from several regions at once.

Teaching variants of ops.trade() used by the dashboard's Dupe Attack
experiment. They differ only in how they read the scarce resource (the
seller's last item, or the buyer's last coins) and how they write it back:

  naive         READ COMMITTED; read, pause, write back an absolute value.
                The second writer overwrites the first: a duplicate.
  stale         Read from the local replica (follower read) *before* the
                transaction, as a per-region cache or multi-primary store
                would, then write absolute values. The writes are blind, so
                even SERIALIZABLE finds nothing to conflict on: a duplicate.
  serializable  Same read-then-write at SERIALIZABLE. The loser is aborted
                with 40001, run_txn retries it, it reads 0 and is rejected.
  for_update    SELECT ... FOR UPDATE at READ COMMITTED. The loser waits for
                the lock at the leaseholder, then reads 0 and is rejected.
  reference     ops.trade() unchanged: conditional decrement + idempotency key.

naive and stale are deliberately unsafe (like the 'unsafe' Golden Seed mode)
and exist only to show what the safe modes prevent.
"""
import json
import time

from farmgrid import ops

ISOLATION = {
    "naive": "READ COMMITTED",
    "stale": "SERIALIZABLE",
    "serializable": "SERIALIZABLE",
    "for_update": "READ COMMITTED",
    "reference": "SERIALIZABLE",
}


def _note(conn, kind, text):
    note = getattr(conn, "note", None)
    if note:
        note(kind, text)


def stale_read(conn, seller_id, buyer_id, item_type_id) -> dict:
    """Read the seller's stock and the buyer's coins from the nearest replica.

    Runs outside any transaction (a follower read is read-only and slightly
    in the past), the way a regional cache would answer "is the item there?".
    """
    fr = ops.follower_clause(True)
    inv = conn.execute("SELECT quantity FROM inventory" + fr + " WHERE player_id = %s AND item_type_id = %s",
                       (seller_id, item_type_id)).fetchone()
    w = conn.execute("SELECT coins FROM wallets" + fr + " WHERE player_id = %s", (buyer_id,)).fetchone()
    return {"quantity": inv["quantity"] if inv else 0, "coins": w["coins"] if w else 0}


def attack_trade(conn, mode, request_id, seller_id, seller_region, buyer_id, buyer_region,
                 item_type_id, price, pause_s=0.0, stale=None):
    """Seller sells 1 item to buyer for price coins, using the given mode.

    Runs inside run_txn(). Returns the stored response, with replayed=True when
    the request_id was already committed.
    """
    from psycopg.types.json import Jsonb

    if mode == "reference":
        return ops.trade(conn, request_id, seller_id, seller_region, buyer_id, buyer_region, item_type_id, 1, price)

    # Idempotency check by reading only. Two copies of the same request can both
    # pass it; the PRIMARY KEY on requests is what stops the second one.
    prev = conn.execute("SELECT response FROM requests WHERE request_id = %s", (request_id,)).fetchone()
    if prev:
        r = prev["response"]
        return (json.loads(r) if isinstance(r, str) else r) | {"replayed": True}

    if mode == "stale":
        qty, coins = stale["quantity"], stale["coins"]
    else:
        lock = " FOR UPDATE" if mode == "for_update" else ""
        inv = conn.execute("SELECT quantity FROM inventory WHERE player_id = %s AND item_type_id = %s" + lock,
                           (seller_id, item_type_id)).fetchone()
        w = conn.execute("SELECT coins FROM wallets WHERE player_id = %s" + lock, (buyer_id,)).fetchone()
        qty, coins = (inv["quantity"] if inv else 0), (w["coins"] if w else 0)
    if qty < 1:
        raise ops.InsufficientItems("seller does not have the item")
    if coins < price:
        raise ops.InsufficientFunds("buyer does not have enough coins")

    if pause_s > 0:     # the race window: time between the check and the write
        _note(conn, "pause", f"race window: wait {round(pause_s * 1000)} ms before writing")
        time.sleep(pause_s)

    # Absolute writes computed from the value read above (the unsafe pattern).
    conn.execute("UPDATE inventory SET quantity = %s WHERE player_id = %s AND item_type_id = %s",
                 (qty - 1, seller_id, item_type_id))
    conn.execute("UPDATE wallets SET coins = %s, updated_at = now() WHERE player_id = %s", (coins - price, buyer_id))
    conn.execute("UPDATE wallets SET coins = coins + %s, updated_at = now() WHERE player_id = %s", (price, seller_id))
    ops.add_inventory(conn, buyer_id, buyer_region, item_type_id, 1)
    t = conn.execute(
        "INSERT INTO trades (request_id, seller_id, buyer_id, item_type_id, quantity, price, region) "
        "VALUES (%s, %s, %s, %s, 1, %s, %s) RETURNING trade_id::TEXT AS trade_id",
        (request_id, seller_id, buyer_id, item_type_id, price, seller_region)).fetchone()
    resp = {"trade_id": t["trade_id"], "status": "committed"}
    conn.execute("INSERT INTO requests (request_id, region, endpoint, response) VALUES (%s, %s, 'trade', %s)",
                 (request_id, seller_region, Jsonb(resp)))
    return resp
