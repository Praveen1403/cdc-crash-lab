"""Seeded inserts, updates and deletes. The same seed always gives the same statements."""
import random
import time

import psycopg

SEED_ROWS = 200
TRANSACTIONS = 200  # about 45 s, so a killed writer comes back while changes still arrive
OPS_PER_TRANSACTION = 10
PAUSE_SECONDS = 0.2
RECONNECT_LIMIT = 60


def insert(rng, table, row_id):
    if table == "accounts":
        return ("INSERT INTO accounts VALUES (%s, %s, %s, 'open')",
                (row_id, f"owner-{rng.randrange(10**6)}", rng.randrange(10**7)))
    return ("INSERT INTO transfers VALUES (%s, %s, %s, %s, %s)",
            (row_id, rng.randint(1, SEED_ROWS), rng.randint(1, SEED_ROWS),
             rng.randrange(1, 10**5), rng.choice([None, "", "rent", "café ☕"])))


def update(rng, table, row_id):
    if table == "accounts":
        return ("UPDATE accounts SET balance = %s, status = %s WHERE id = %s",
                (rng.randrange(10**7), rng.choice(["open", "frozen"]), row_id))
    return ("UPDATE transfers SET amount = %s, note = %s WHERE id = %s",
            (rng.randrange(1, 10**5), rng.choice([None, "", "fixed"]), row_id))


def transactions(seed, count=TRANSACTIONS):
    """Return (seed transaction, list of change transactions). A longer list starts with the shorter one."""
    rng = random.Random(seed)
    live = {table: list(range(1, SEED_ROWS + 1)) for table in ("accounts", "transfers")}
    next_id = {table: SEED_ROWS + 1 for table in live}
    initial = [insert(rng, table, i) for table in live for i in live[table]]

    changes = []
    for _ in range(count):
        ops = []
        for _ in range(OPS_PER_TRANSACTION):
            table = rng.choice(list(live))
            kind = rng.choices(["insert", "update", "delete"], [3, 5, 2])[0]
            if kind == "insert":
                ops.append(insert(rng, table, next_id[table]))
                live[table].append(next_id[table])
                next_id[table] += 1
            elif kind == "update":
                ops.append(update(rng, table, rng.choice(live[table])))
            else:
                row_id = live[table].pop(rng.randrange(len(live[table])))
                ops.append((f"DELETE FROM {table} WHERE id = %s", (row_id,)))
        changes.append(ops)
    return initial, changes


def apply(connection, ops):
    with connection.transaction(), connection.cursor() as cursor:
        for sql, params in ops:
            cursor.execute(sql, params)


def apply_once(connect, connection, ops):
    """Commit ops exactly once, also when Postgres restarts under us. Returns the open connection."""
    xid, deadline = None, time.monotonic() + RECONNECT_LIMIT
    while True:
        try:
            if connection is None:
                connection = connect()
            if xid:  # the connection broke: only Postgres knows whether that commit counted
                status = connection.execute("SELECT pg_xact_status(%s::text::xid8)", (xid,))
                if status.fetchone()[0] == "committed":
                    return connection
                xid = None
            with connection.transaction(), connection.cursor() as cursor:
                xid = cursor.execute("SELECT pg_current_xact_id()::text").fetchone()[0]
                for sql, params in ops:
                    cursor.execute(sql, params)
            return connection
        except psycopg.OperationalError:
            if time.monotonic() > deadline:
                raise
            connection = None
            time.sleep(0.2)


def run(connect, connection, changes, commits):
    """Apply all changes. commits gets one entry per commit, for a fault that runs alongside."""
    for ops in changes:
        connection = apply_once(connect, connection, ops)
        commits.append(time.monotonic())
        time.sleep(PAUSE_SECONDS)
