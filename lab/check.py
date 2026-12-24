"""Compare Iceberg with Postgres row by row. Reads only the two sets of tables."""
COLUMNS = {
    "accounts": ["owner", "balance", "status"],
    "transfers": ["from_account", "to_account", "amount", "note"],
}

# How to read the current state from a tool's Iceberg table. {} is the table.
AS_IS = "{}"

# debezium-server's default keeps a deleted row and sets __deleted to 'true' on it.
# A row without that exact mark counts as live, so a deleted row that lost its mark shows up as extra.
UNMARKED = "(SELECT * FROM {} WHERE __deleted IS DISTINCT FROM 'true')"

# A change log: the newest event of each id is its state, unless that event is a delete.
# __lsn is the position of the change in Postgres' log, so a replay keeps its place however late it arrives.
# Two events of one id tie only if they are copies of the same event, where either will do, or if a
# change starts exactly at a snapshot's position. The change is newer, so the snapshot row ('r') loses.
LATEST_EVENT = """(SELECT * FROM (
    SELECT *, row_number() OVER (PARTITION BY id
      ORDER BY __lsn DESC NULLS LAST, CASE WHEN __op = 'r' THEN 1 ELSE 0 END) AS newest
    FROM {}) WHERE newest = 1 AND __op IS DISTINCT FROM 'd')"""


def diff_sql(source, target, columns):
    """One row: missing, extra, wrong. A second copy of an id in the target counts as extra."""
    cols = ", ".join(["id", *columns])
    differs = " OR ".join(f"s.{c} IS DISTINCT FROM t.{c}" for c in columns)
    return f"""
    SELECT
      coalesce(sum(CASE WHEN t.present IS NULL THEN 1 ELSE 0 END), 0),
      coalesce(sum(CASE WHEN s.present IS NULL THEN 1 ELSE 0 END), 0)
        + (SELECT count(*) - count(DISTINCT id) FROM {target}),
      count(DISTINCT CASE WHEN s.present = 1 AND t.present = 1 AND ({differs}) THEN s.id END)
    FROM (SELECT {cols}, 1 AS present FROM {source}) s
    FULL OUTER JOIN (SELECT {cols}, 1 AS present FROM {target}) t ON s.id = t.id
    """


def compare(cursor, target_name):
    """Totals over all tables. target_name maps a source table to the tool's Iceberg table."""
    totals = [0, 0, 0]
    for table, columns in COLUMNS.items():
        cursor.execute(diff_sql(f"postgres.public.{table}", target_name.format(table), columns))
        totals = [a + b for a, b in zip(totals, cursor.fetchall()[0])]
    return dict(zip(("missing_rows", "extra_rows", "wrong_rows"), totals))


def rows_sql(source, target, columns):
    """The rows behind the counts of diff_sql, as (id, kind)."""
    cols = ", ".join(["id", *columns])
    differs = " OR ".join(f"s.{c} IS DISTINCT FROM t.{c}" for c in columns)
    return f"""
    SELECT DISTINCT coalesce(s.id, t.id),
      CASE WHEN t.present IS NULL THEN 'missing' WHEN s.present IS NULL THEN 'extra' ELSE 'wrong' END
    FROM (SELECT {cols}, 1 AS present FROM {source}) s
    FULL OUTER JOIN (SELECT {cols}, 1 AS present FROM {target}) t ON s.id = t.id
    WHERE s.present IS NULL OR t.present IS NULL OR {differs}
    UNION ALL
    SELECT id, 'duplicate' FROM {target} GROUP BY id HAVING count(*) > 1
    """


def differences(cursor, target_name):
    """Every row that differs, as [table, id, kind]."""
    found = []
    for table, columns in COLUMNS.items():
        cursor.execute(rows_sql(f"postgres.public.{table}", target_name.format(table), columns))
        found += [[table, *row] for row in cursor.fetchall()]
    return found


def events_sql(table):
    """One row: events, duplicate events, those with a repeated Kafka offset, snapshot rows.

    A repeated offset means that the sink wrote one Kafka message twice. Other duplicates were
    already in Kafka twice, so the source sent them again.
    """
    return f"""
    SELECT
      (SELECT count(*) FROM {table}),
      (SELECT coalesce(sum(n - 1), 0) FROM
        (SELECT count(*) AS n FROM {table} GROUP BY id, __lsn, __op)),
      (SELECT count(*) - count(DISTINCT __kafka_offset) FROM {table}),
      (SELECT count(*) FROM {table} WHERE __op = 'r')
    """


def count_events(cursor, target_name):
    """Totals over all tables of a change log."""
    totals = [0, 0, 0, 0]
    for table in COLUMNS:
        cursor.execute(events_sql(target_name.format(table)))
        totals = [a + b for a, b in zip(totals, cursor.fetchall()[0])]
    return dict(zip(("events", "duplicates", "same_offset_duplicates", "snapshot_rows"), totals))
