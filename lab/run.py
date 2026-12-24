"""Run one case on a fresh stack and append one line to results.csv."""
import argparse
import csv
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

import psycopg
import trino

from lab import check, fault, workload

ROOT = Path(__file__).resolve().parent.parent
FIELDS = ["tool", "fault", "repeat", "seed", "missing_rows", "extra_rows", "wrong_rows",
          "duplicate_events", "recovery_seconds", "verdict"]


@dataclass(frozen=True)
class Tool:
    writer: str  # the service that writes to Iceberg, so the one a fault kills
    table: str  # Iceberg table that holds each source table
    view: str = check.AS_IS
    position_table: str = None  # Iceberg table with the tool's position, if it keeps one there

    @property
    def state(self):
        """What to compare with Postgres."""
        return self.view.format(self.table)


POSITION = "debezium_offset_storage_table"
TOOLS = {
    "debezium-server": Tool("debezium-server", "iceberg.cdc.lab_public_{}", position_table=POSITION),
    "debezium-server-keep-deletes": Tool("debezium-server-keep-deletes",
                                         "iceberg.cdc.lab_public_{}", check.UNMARKED, POSITION),
    "flink-cdc": Tool("flink-taskmanager", "iceberg.cdc.{}"),
    "kafka-connect": Tool("kafka-connect", "iceberg.cdc.{}", check.LATEST_EVENT),
}
TIME_LIMIT = 120  # after the fault is over
EXTRA_WATCH = 60  # after a failed run: tells late from never. Changes no result
STARTUP_LIMIT = 180
LAKEKEEPER = "http://127.0.0.1:18181/management/v1"


def compose(tool, *args):
    subprocess.run(["docker", "compose", "--profile", tool, *args], cwd=ROOT, check=True)


def remove_stack():
    compose("*", "down", "-v", "--remove-orphans")


def post(path, body):
    request = urllib.request.Request(f"{LAKEKEEPER}/{path}", json.dumps(body).encode(),
                                     {"Content-Type": "application/json"})
    try:
        urllib.request.urlopen(request, timeout=30).close()
    except urllib.error.HTTPError as error:
        raise RuntimeError(f"{path}: {error.code} {error.read().decode()}") from error


def create_warehouse():
    post("bootstrap", {"accept-terms-of-use": True})
    post("warehouse", {
        "warehouse-name": "lab",
        "storage-profile": {
            "type": "s3", "bucket": "warehouse", "region": "us-east-1", "flavor": "s3-compat",
            "endpoint": "http://storage:8333", "path-style-access": True,
            # every client gets the static keys from its own config
            "sts-enabled": False, "remote-signing-enabled": False,
        },
        "storage-credential": {"type": "s3", "credential-type": "access-key",
                               "access-key-id": "lab", "secret-access-key": "labsecret"},
    })


def connect():
    return psycopg.connect("postgresql://lab:lab@127.0.0.1:15432/lab", autocommit=True,
                           connect_timeout=5)


def container_of(tool, service):
    return fault.docker("compose", "-f", str(ROOT / "compose.yml"), "--profile", tool,
                        "ps", "-q", service).strip()


def save_logs(tool, results, name):
    """The stack is removed before the next run, so keep what a failed one said."""
    folder = results.with_suffix(".logs")
    folder.mkdir(exist_ok=True)
    logs = subprocess.run(["docker", "compose", "--profile", tool, "logs", "--no-color", "--timestamps",
                           "--tail", "1500"], cwd=ROOT, capture_output=True, text=True)
    (folder / f"{name}.log").write_text(logs.stdout + logs.stderr)


@contextmanager
def loaded_stack(tool, seed, count=workload.TRANSACTIONS):
    """A fresh stack whose writer has finished the first load, so changes use the change stream."""
    initial, changes = workload.transactions(seed, count)
    remove_stack()
    compose(tool, "up", "-d", "--wait", "trino", "pg-source", "lakekeeper")
    create_warehouse()
    with connect() as source:
        workload.apply(source, initial)
        compose(tool, "up", "-d")
        cursor = trino.dbapi.connect(host="127.0.0.1", port=18080, user="lab").cursor()
        result, seconds, clean = wait_until_clean(cursor, TOOLS[tool].state, STARTUP_LIMIT)
        if not clean:
            sys.exit(f"first load did not match after {STARTUP_LIMIT}s: {result}")
        print(f"first load matched after {seconds:.0f}s; running {len(changes)} transactions")
        yield source, cursor, changes


def wait_until_clean(cursor, target, limit, started=None):
    """Poll until two checks in a row find no difference, or limit seconds after started."""
    started = started or time.monotonic()
    clean_since = None
    result = error = None
    while True:
        try:
            result = check.compare(cursor, target)
        except trino.exceptions.TrinoQueryError as exc:  # tables not there yet, or still starting
            error, result = exc, None
        now = time.monotonic()
        if result and not any(result.values()):
            if clean_since is not None:
                return result, clean_since - started, True
            clean_since = now
        else:
            clean_since = None
        if now - started > limit:
            if result is None:
                raise RuntimeError(f"could not compare after {limit}s: {error}")
            return result, now - started, False
        time.sleep(3)


def record(results, row, evidence):
    """Append one line to the results, and the proof behind it to a file next to them."""
    new = not results.exists()
    repeat = 1
    if not new:
        with results.open(newline="") as file:
            repeat += sum((r["tool"], r["fault"], r["seed"]) ==
                          (row["tool"], row["fault"], str(row["seed"]))
                          for r in csv.DictReader(file))
    row = {**row, "repeat": repeat}
    with results.open("a", newline="") as file:
        writer = csv.DictWriter(file, FIELDS, restval="", lineterminator="\n")
        if new:
            writer.writeheader()
        writer.writerow(row)
    keys = {key: row[key] for key in ("tool", "fault", "repeat", "seed", "verdict")}
    with results.with_suffix(".evidence.jsonl").open("a") as file:
        file.write(json.dumps({**keys, **evidence}) + "\n")
    return repeat


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--tool", choices=TOOLS, required=True)
    parser.add_argument("--fault", choices=["none", *fault.FAULTS], required=True)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--results", type=Path, default=ROOT / "results.csv")
    args = parser.parse_args()
    tool = TOOLS[args.tool]
    row = {"tool": args.tool, "fault": args.fault, "seed": args.seed}
    evidence, commits, started = {}, [], None
    limit = TIME_LIMIT + fault.OUTAGES.get(args.fault, 0)
    count = fault.TRANSACTIONS.get(args.fault, workload.TRANSACTIONS)

    with loaded_stack(args.tool, args.seed, count) as (source, cursor, changes):
        container = container_of(args.tool, tool.writer)
        with ThreadPoolExecutor(1) as pool:
            load = pool.submit(workload.run, connect, source, changes, commits)
            if args.fault != "none":
                try:
                    started = fault.FAULTS[args.fault](
                        fault.Context(container, cursor, tool.table, changes, commits, load.done,
                                      limit, fault.start_after(args.seed),
                                      lambda service: container_of(args.tool, service),
                                      tool.position_table), evidence)
                except fault.InvalidRun as exc:
                    evidence["invalid"] = str(exc)
            load.result()

    if "invalid" in evidence:
        record(args.results, {**row, "verdict": "invalid"}, evidence)
        sys.exit(f"INVALID RUN, says nothing about {args.tool}: {evidence['invalid']}\n{evidence}")

    if started:
        evidence["load_ended_seconds"] = round(commits[-1] - started, 1)
    result, seconds, clean = wait_until_clean(cursor, tool.state, limit, started)
    if not clean:
        counted = time.monotonic()
        evidence["differences"] = check.differences(cursor, tool.state)
    if tool.view == check.LATEST_EVENT:
        evidence["change_log"] = check.count_events(cursor, tool.table)
        row["duplicate_events"] = evidence["change_log"]["duplicates"]
    evidence["writer_at_end"] = fault.state(container)
    verdict = "pass" if clean else "did_not_recover"
    if not clean:
        later, waited, clean_later = wait_until_clean(cursor, tool.state, EXTRA_WATCH, counted)
        evidence["watched_longer"] = {**later, "clean": clean_later,
                                      "seconds": round(seconds + waited)}
        evidence["writer_after_watching"] = fault.state(container)
    repeat = record(args.results, {**row, **result, "recovery_seconds": round(seconds),
                                   "verdict": verdict}, evidence)
    if not clean:
        save_logs(args.tool, args.results, f"{args.tool}-{args.fault}-seed{args.seed}-{repeat}")
    print(f"{args.tool} fault={args.fault} seed={args.seed}: {result} "
          f"recovery_seconds={seconds:.0f} verdict={verdict}\n{json.dumps(evidence)}")
    sys.exit(0 if clean else 1)


if __name__ == "__main__":
    main()
