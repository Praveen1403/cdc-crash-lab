import copy
import csv
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import psycopg

from lab import check, fault, matrix, run, workload


class Check(unittest.TestCase):
    def diff(self, source, target):
        return self.query(source, target, check.diff_sql).fetchone()

    def query(self, source, target, sql):
        db = sqlite3.connect(":memory:")
        for name, rows in (("s_table", source), ("t_table", target)):
            db.execute(f"CREATE TABLE {name} (id, owner, note)")
            db.executemany(f"INSERT INTO {name} VALUES (?, ?, ?)", rows)
        return db.execute(sql("s_table", "t_table", ["owner", "note"]))

    def test_equal_tables_including_nulls(self):
        rows = [(1, "a", None), (2, "b", "")]
        self.assertEqual(self.diff(rows, rows), (0, 0, 0))

    def test_planted_missing_extra_and_wrong(self):
        source = [(1, "a", "x"), (2, "b", "y"), (3, "c", None)]
        target = [(2, "b", "y"), (3, "c", ""), (4, "d", "z")]
        self.assertEqual(self.diff(source, target), (1, 1, 1))

    def test_duplicate_row_is_extra(self):
        self.assertEqual(self.diff([(1, "a", "x")], [(1, "a", "x")] * 2), (0, 1, 0))

    def test_empty_target(self):
        self.assertEqual(self.diff([(1, "a", "x")], []), (1, 0, 0))

    def test_rows_behind_the_counts(self):
        source = [(1, "a", "x"), (2, "b", "y"), (3, "c", None), (5, "e", "")]
        target = [(2, "b", "y"), (3, "c", ""), (4, "d", "z"), (5, "e", ""), (5, "e", "")]
        self.assertEqual(sorted(self.query(source, target, check.rows_sql).fetchall()),
                         [(1, "missing"), (3, "wrong"), (4, "extra"), (5, "duplicate")])


class CurrentState(unittest.TestCase):
    """What each view makes of a table, compared with the source by the real checker SQL."""

    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.db.execute("CREATE TABLE source (id, note)")

    def diff(self, view, source):
        self.db.execute("DELETE FROM source")
        self.db.executemany("INSERT INTO source VALUES (?, ?)", source)
        return self.db.execute(check.diff_sql("source", view.format("target"), ["note"])).fetchone()

    def log(self, *events):
        """Events in the order they arrived, as (id, note, op, lsn, Kafka offset)."""
        self.db.execute("DROP TABLE IF EXISTS target")
        self.db.execute("CREATE TABLE target (id, note, __op, __lsn, __kafka_offset)")
        self.db.executemany("INSERT INTO target VALUES (?, ?, ?, ?, ?)", events)

    def counts(self):
        return self.db.execute(check.events_sql("target")).fetchone()

    def test_log_updates_and_deletes(self):
        self.log((1, "a", "c", 10, 0), (2, "b", "c", 11, 1), (1, "z", "u", 12, 2), (2, "b", "d", 13, 3))
        self.assertEqual(self.diff(check.LATEST_EVENT, [(1, "z")]), (0, 0, 0))
        self.assertEqual(self.counts(), (4, 0, 0, 0))

    def test_log_duplicates_do_not_change_the_state_but_are_counted(self):
        self.log((1, "a", "c", 10, 0), (1, "z", "u", 12, 1),
                 (1, "z", "u", 12, 2),   # sent again by the source: a new offset
                 (1, "z", "u", 12, 2))   # written twice by the sink: the same offset
        self.assertEqual(self.diff(check.LATEST_EVENT, [(1, "z")]), (0, 0, 0))
        self.assertEqual(self.counts(), (4, 2, 1, 0))

    def test_log_out_of_order(self):
        self.log((1, "new", "u", 12, 0), (1, "old", "c", 10, 1), (2, "b", "d", 14, 2), (2, "b", "c", 9, 3))
        self.assertEqual(self.diff(check.LATEST_EVENT, [(1, "new")]), (0, 0, 0))

    def test_log_delete_then_insert(self):
        self.log((1, "a", "c", 10, 0), (1, "a", "d", 11, 1), (1, "again", "c", 12, 2))
        self.assertEqual(self.diff(check.LATEST_EVENT, [(1, "again")]), (0, 0, 0))

    def test_log_event_replayed_after_a_newer_one(self):
        self.log((1, "a", "c", 10, 0), (1, "z", "u", 12, 1), (1, "a", "c", 10, 2),
                 (2, "b", "c", 13, 3), (2, "b", "d", 14, 4), (2, "b", "c", 13, 5))
        self.assertEqual(self.diff(check.LATEST_EVENT, [(1, "z")]), (0, 0, 0))
        self.assertEqual(self.counts(), (6, 2, 0, 0))

    def test_log_change_at_the_snapshot_position_wins(self):
        for events in ([(1, "a", "r", 10, 0), (1, "z", "u", 10, 1)],
                       [(1, "z", "u", 10, 1), (1, "a", "r", 10, 0)]):
            self.log(*events)
            self.assertEqual(self.diff(check.LATEST_EVENT, [(1, "z")]), (0, 0, 0))
            self.assertEqual(self.counts(), (2, 0, 0, 1))

    def test_log_still_shows_missing_extra_and_wrong(self):
        self.log((2, "stale", "c", 10, 0), (3, "c", "c", 11, 1), (4, "no metadata", None, None, None))
        self.assertEqual(self.diff(check.LATEST_EVENT, [(1, "a"), (2, "b")]), (1, 2, 1))

    def marked(self, *rows):
        self.db.execute("DROP TABLE IF EXISTS target")
        self.db.execute("CREATE TABLE target (id, note, __deleted)")
        self.db.executemany("INSERT INTO target VALUES (?, ?, ?)", rows)

    def test_marked_rows_are_gone(self):
        self.marked((1, "a", "false"), (2, "b", "true"))
        self.assertEqual(self.diff(check.UNMARKED, [(1, "a")]), (0, 0, 0))

    def test_deleted_row_without_its_mark_is_extra(self):
        self.marked((1, "a", "false"), (2, "b", "false"), (3, "c", None))
        self.assertEqual(self.diff(check.UNMARKED, [(1, "a")]), (0, 2, 0))

    def test_duplicate_live_row_is_extra(self):
        self.marked((1, "a", "false"), (1, "a", "false"))
        self.assertEqual(self.diff(check.UNMARKED, [(1, "a")]), (0, 1, 0))

    def test_live_row_marked_as_deleted_is_missing(self):
        self.marked((1, "a", "true"))
        self.assertEqual(self.diff(check.UNMARKED, [(1, "a")]), (1, 0, 0))


class Fault(unittest.TestCase):
    GOOD = {
        "writer_before": {"Running": True},
        "writer_dead": {"Running": False, "ExitCode": 137, "OOMKilled": False,
                        "FinishedAt": "2026-12-22T10:00:00Z"},
        "writer_restarted": {"StartedAt": "2026-12-22T10:00:02Z"},
        "change_rows_loaded": 40, "change_rows_pending": 3,
        "commits_at_kill": 30, "commits_at_restart": 38, "commits_total": 200,
    }

    def test_kill_while_loading_is_valid(self):
        self.assertEqual(fault.problems(self.GOOD), [])

    def test_each_miss_is_invalid(self):
        for path, value in (("writer_before.Running", False), ("writer_dead.ExitCode", 143),
                            ("writer_dead.OOMKilled", True), ("writer_dead.Running", True),
                            ("writer_restarted.StartedAt", "2026-12-22T09:00:00Z"),
                            ("change_rows_loaded", 0), ("change_rows_pending", 0),
                            ("commits_at_restart", 200), ("commits_at_restart", 30)):
            evidence = copy.deepcopy(self.GOOD)
            *parents, key = path.split(".")
            (evidence[parents[0]] if parents else evidence)[key] = value
            with self.subTest(path=path, value=value):
                self.assertEqual(len(fault.problems(evidence)), 1)

    def test_pending_ids(self):
        def new(i):
            return ("INSERT INTO accounts VALUES (%s)", (i,))
        changes = [[new(201), new(202)], [new(203)], [("DELETE FROM accounts WHERE id = %s", (202,))],
                   [new(204)]]
        # 202 is deleted by a transaction that may have landed before death; 204 came after the kill
        self.assertEqual(fault.pending_ids(changes, 2, 2, {("accounts", 201)}), {("accounts", 203)})
        self.assertEqual(fault.pending_ids(changes, 1, 1, {("accounts", i) for i in (201, 202)}), set())

    def test_workload_that_ends_first_is_invalid(self):
        ctx = fault.Context("", None, "", [], [], lambda: True, 120)
        with self.assertRaises(fault.InvalidRun):
            fault.kill_while_loading(ctx, {})


    def assert_each_breaks(self, problems, good, breaks):
        self.assertEqual(problems(good), [])
        for path, value in breaks:
            evidence = copy.deepcopy(good)
            *parents, key = path.split(".")
            (evidence[parents[0]] if parents else evidence)[key] = value
            with self.subTest(path=path, value=value):
                self.assertEqual(len(problems(evidence)), 1)

    def test_kill_after_snapshot_may_have_nothing_pending(self):
        evidence = {**self.GOOD, "change_rows_pending": 0}
        self.assertEqual(fault.problems(evidence, need_pending=False), [])

    def test_restart_that_misses_is_invalid(self):
        self.assert_each_breaks(fault.restart_problems, {
            "writer_before": {"Running": True}, "change_rows_loaded": 4,
            "source_stopped": {"Running": False, "FinishedAt": "2026-12-22T10:00:00Z"},
            "source_restarted": {"Running": True, "StartedAt": "2026-12-22T10:00:02Z"},
            "commits_at_restart": 40, "commits_total": 200,
        }, [("writer_before.Running", False), ("change_rows_loaded", 0), ("source_stopped.Running", True),
            ("source_restarted.StartedAt", "2026-12-22T09:00:00Z"), ("commits_at_restart", 200)])

    def test_pause_that_misses_is_invalid(self):
        self.assert_each_breaks(fault.pause_problems, {
            "writer_before": {"Running": True}, "change_rows_loaded": 4,
            "paused_at_start": {"Paused": True}, "paused_at_end": {"Paused": True},
            "resumed": {"Paused": False, "Running": True}, "outage_seconds": 60.1,
            "commits_at_fault": 30, "commits_at_resume": 300, "commits_total": 450,
        }, [("writer_before.Running", False), ("change_rows_loaded", 0), ("paused_at_start.Paused", False),
            ("paused_at_end.Paused", False), ("resumed.Paused", True), ("outage_seconds", 12),
            ("commits_at_resume", 30), ("commits_at_resume", 450)])

    def test_seed_chooses_when_the_fault_starts(self):
        self.assertEqual([fault.start_after(s) for s in range(1, 7)], [30, 47, 64, 81, 98, 30])


class Matrix(unittest.TestCase):
    def test_104_different_cases(self):
        cases = list(matrix.cases())
        self.assertEqual((len(cases), len(set(cases))), (104, 104))

    def test_invalid_runs_are_tried_again(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "matrix.csv"
            self.assertEqual(matrix.recorded(path), set())
            for seed, verdict in ((1, "invalid"), (2, "pass"), (3, "did_not_recover")):
                run.record(path, {"tool": "t", "fault": "F1", "seed": seed, "verdict": verdict}, {})
            self.assertEqual(matrix.recorded(path), {("t", "F1", 2), ("t", "F1", 3)})


    @unittest.skipUnless(matrix.MATRIX.exists(), "matrix.csv was moved away")
    def test_readme_table_matches_the_results(self):
        with matrix.MATRIX.open(newline="") as file:
            rows = list(csv.DictReader(file))
        readme = (run.ROOT / "README.md").read_text()
        for name in fault.FAULTS:
            line = next(line for line in readme.splitlines() if line.startswith(f"| {name}:"))
            shown = [int(cell.strip(" *")) for cell in line.split("|")[2:6]]
            self.assertEqual(shown, [sum(r["verdict"] == "pass" for r in rows
                                         if (r["tool"], r["fault"]) == (tool, name))
                                     for tool in run.TOOLS])


class Record(unittest.TestCase):
    def test_appends_and_keeps_columns(self):
        with tempfile.TemporaryDirectory() as folder:
            results = Path(folder) / "trial.csv"
            row = {"tool": "t", "fault": "F1", "seed": 1, "verdict": "invalid"}
            run.record(results, row, {"invalid": "missed"})
            first = results.read_text()
            run.record(results, {**row, "missing_rows": 0, "verdict": "pass"}, {})
            self.assertTrue(results.read_text().startswith(first))
            with results.open(newline="") as file:
                rows = list(csv.DictReader(file))
            self.assertEqual(list(rows[0]), run.FIELDS)
            self.assertEqual([r["repeat"] for r in rows], ["1", "2"])
            self.assertEqual(rows[0]["missing_rows"], "")
            lines = results.with_suffix(".evidence.jsonl").read_text().splitlines()
            self.assertEqual(json.loads(lines[0])["invalid"], "missed")


class RecoveryClock(unittest.TestCase):
    def wait(self, answers, started):
        clock = [100.0]

        def tick(seconds):
            clock[0] += seconds
        with mock.patch.object(check, "compare", side_effect=[{"missing_rows": n} for n in answers]), \
             mock.patch.object(run.time, "monotonic", lambda: clock[0]), \
             mock.patch.object(run.time, "sleep", tick):
            return run.wait_until_clean(None, "", 120, started)

    def test_counts_from_the_fault_to_the_first_of_two_clean_checks(self):
        self.assertEqual(self.wait([1, 0, 1, 0, 0], 90.0), ({"missing_rows": 0}, 19.0, True))

    def test_gives_up_120_seconds_after_the_fault(self):
        result, seconds, clean = self.wait([1] * 100, 60.0)
        self.assertFalse(clean)
        self.assertGreater(seconds, 120)
        self.assertLess(seconds, 125)


class Workload(unittest.TestCase):
    def test_longer_workload_starts_with_the_shorter_one(self):
        (seed, short), (same, long) = workload.transactions(3), workload.transactions(3, 450)
        self.assertEqual((seed, short), (same, long[:200]))
        self.assertEqual(len(long), 450)

    def reconnect(self, status):
        """Postgres goes away during COMMIT. How often are the changes sent again?"""
        broken, fresh = mock.MagicMock(), mock.MagicMock()
        broken.transaction.return_value.__exit__.side_effect = psycopg.OperationalError
        fresh.transaction.return_value.__exit__.return_value = False
        fresh.execute.return_value.fetchone.return_value = (status,)
        with mock.patch.object(workload.time, "sleep"):
            self.assertIs(workload.apply_once(lambda: fresh, broken, [("INSERT", ())]), fresh)
        return fresh.transaction.call_count

    def test_commit_that_counted_is_not_sent_again(self):
        self.assertEqual(self.reconnect("committed"), 0)

    def test_commit_that_did_not_count_is_sent_again(self):
        self.assertEqual(self.reconnect("aborted"), 1)

    def test_same_seed_same_statements(self):
        self.assertEqual(workload.transactions(7), workload.transactions(7))
        self.assertNotEqual(workload.transactions(7), workload.transactions(8))

    def test_has_updates_and_deletes_on_both_tables(self):
        statements = {sql.split(" SET")[0].split(" WHERE")[0]
                      for ops in workload.transactions(1)[1] for sql, _ in ops}
        for table in check.COLUMNS:
            self.assertIn(f"UPDATE {table}", statements)
            self.assertIn(f"DELETE FROM {table}", statements)


if __name__ == "__main__":
    unittest.main()
