"""Plant one missing, one extra and one wrong row in Iceberg; the checker must count each one.

Uses a fresh stack and removes it afterwards. Never writes a result.
"""
import argparse
import sys

from lab import check, run, workload

EXTRA_ID = 10**9


def plant(cursor, table, missing_id, wrong_id):
    """Yield (what was planted, expected counts) after each planted row."""
    cursor.execute(f"SELECT * FROM {table} LIMIT 0")
    cursor.fetchall()
    columns = ", ".join(column[0] for column in cursor.description if column[0] != "id")
    for name, sql, expected in (
        ("missing", f"DELETE FROM {table} WHERE id = {missing_id}", (1, 0, 0)),
        ("extra", f"INSERT INTO {table} (id, {columns}) "
                  f"SELECT {EXTRA_ID}, {columns} FROM {table} WHERE id = {wrong_id}", (1, 1, 0)),
        ("wrong", f"UPDATE {table} SET balance = balance + 1 WHERE id = {wrong_id}", (1, 1, 1)),
    ):
        cursor.execute(sql)
        cursor.fetchall()
        yield name, expected


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--tool", choices=run.TOOLS, required=True)
    parser.add_argument("--seed", type=int, default=1)
    args = parser.parse_args()
    tool = run.TOOLS[args.tool]
    try:
        with run.loaded_stack(args.tool, args.seed) as (source, cursor, changes):
            for ops in changes:
                workload.apply(source, ops)
            result, _, clean = run.wait_until_clean(cursor, tool.state, run.TIME_LIMIT)
            if not clean:
                sys.exit(f"tables differ before planting: {result}")
            # A stopped writer cannot repair or overwrite the planted rows.
            run.compose(args.tool, "stop", tool.writer)
            ids = source.execute("SELECT id FROM accounts ORDER BY id LIMIT 2").fetchall()
            missing_id, wrong_id = ids[0][0], ids[1][0]
            print(f"before planting: {check.compare(cursor, tool.state)}")
            for name, expected in plant(cursor, tool.table.format("accounts"), missing_id, wrong_id):
                result = check.compare(cursor, tool.state)
                print(f"planted one {name} row: {result}")
                if tuple(result.values()) != expected:
                    sys.exit(f"CHECKER FAILED: expected {expected}")
            rows = check.differences(cursor, tool.state)
            print(f"rows found: {rows}")
            if sorted(rows) != sorted([["accounts", missing_id, "missing"],
                                       ["accounts", EXTRA_ID, "extra"],
                                       ["accounts", wrong_id, "wrong"]]):
                sys.exit("CHECKER FAILED: it reported other rows than the planted ones")
            print("checker caught all three planted rows")
            if tool.view == check.LATEST_EVENT:
                before = check.count_events(cursor, tool.table)
                table = tool.table.format("accounts")
                cursor.execute(f"INSERT INTO {table} SELECT * FROM {table} WHERE id = {wrong_id}")
                copies = cursor.fetchall()[0][0]
                after = check.count_events(cursor, tool.table)
                print(f"planted {copies} repeated events: {before} -> {after}")
                if after["duplicates"] - before["duplicates"] != copies \
                        or check.compare(cursor, tool.state) != result:
                    sys.exit("CHECKER FAILED: repeated events were not counted, or changed the state")
    finally:
        run.remove_stack()


if __name__ == "__main__":
    main()
