"""Break the running stack, and prove that the fault landed while the writer was loading.

A fault takes (ctx, evidence) and returns the time.monotonic() at which it began.
It fills evidence as it goes, so a run that turns out invalid still keeps what was seen.
"""
import json
import subprocess
import time
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable

from lab import check, workload

CATALOG = "http://127.0.0.1:18181/catalog/v1"
OUTAGE_SECONDS = 60


def start_after(seed):
    """Transactions before the fault: 30, 47, 64, 81 or 98. The same for every tool and fault."""
    return 30 + 17 * ((seed - 1) % 5)


class InvalidRun(Exception):
    """The fault did not happen as intended, so the run says nothing about the tool."""


@dataclass
class Context:
    container: str  # id of the writer's container
    cursor: Any
    target: str
    changes: list
    commits: list  # grows by one after each commit in Postgres
    load_done: Callable[[], bool]
    limit: int
    start_after: int = 30
    service: Callable[[str], str] = None  # container id of a service
    position_table: str = None  # Iceberg table with the tool's position, if it keeps one there


def docker(*args):
    return subprocess.run(["docker", *args], check=True, capture_output=True, text=True).stdout


def state(container):
    full = json.loads(docker("inspect", container))[0]
    return {**{key: full["State"][key] for key in ("Running", "Paused", "ExitCode", "OOMKilled",
                                                   "StartedAt", "FinishedAt")},
            "RestartCount": full["RestartCount"]}


def loaded_ids(ctx):
    """Rows in Iceberg that came from the change stream, not from the first load."""
    found = set()
    for table in check.COLUMNS:
        ctx.cursor.execute(f"SELECT DISTINCT id FROM {ctx.target.format(table)} "
                           f"WHERE id > {workload.SEED_ROWS}")
        found |= {(table, row[0]) for row in ctx.cursor.fetchall()}
    return found


def get(path):
    with urllib.request.urlopen(f"{CATALOG}/{path}", timeout=30) as response:
        return json.load(response)


def last_snapshot(prefix, table):
    """(id, commit time in ms) of the newest snapshot. Asks the catalog: far faster than Trino."""
    metadata = get(f"{prefix}/namespaces/cdc/tables/{table}")["metadata"]
    newest = metadata.get("current-snapshot-id")
    return next(((s["snapshot-id"], s["timestamp-ms"]) for s in metadata.get("snapshots", [])
                 if s["snapshot-id"] == newest), (None, 0))


def catalog_prefix():
    config = get("config?warehouse=lab")
    return {**config.get("defaults", {}), **config.get("overrides", {})}["prefix"]


def snapshots(ctx, prefix):
    return {table: last_snapshot(prefix, ctx.target.format(table).rsplit(".", 1)[1])
            for table in check.COLUMNS}


def pending_ids(changes, before, after, loaded):
    """Rows inserted in Postgres before the kill that the dead writer had not loaded.

    before and after count the commits just before the kill and once the writer was dead.
    One more transaction than `after` may be committed but not counted yet.
    """
    def ids(verb, transactions):
        return {(sql.split()[2], params[0])
                for ops in transactions for sql, params in ops if sql.startswith(verb)}
    return ids("INSERT", changes[:before]) - ids("DELETE", changes[:after + 1]) - loaded


def problems(evidence, need_pending=True):
    """Why the kill does not count. Empty when it landed while the writer was loading."""
    dead, again = evidence["writer_dead"], evidence["writer_restarted"]
    checks = [
        (evidence["writer_before"]["Running"], "the writer was not running before the kill"),
        (not dead["Running"] and dead["ExitCode"] == 137 and not dead["OOMKilled"],
         "the writer did not die from our SIGKILL"),
        (evidence["change_rows_loaded"] > 0, "the writer had not loaded any change yet"),
        (not need_pending or evidence["change_rows_pending"] > 0,
         "everything committed before the kill was loaded"),
        (evidence["commits_at_kill"] < evidence["commits_at_restart"] < evidence["commits_total"],
         "changes were not arriving through the whole outage"),
        (again["StartedAt"] > dead["FinishedAt"], "the writer was not started again"),
    ]
    return [message for ok, message in checks if not ok]


def restart_problems(evidence):
    """Why the restart of Postgres does not count."""
    down, again = evidence["source_stopped"], evidence["source_restarted"]
    checks = [
        (evidence["writer_before"]["Running"], "the writer was not running before the fault"),
        (evidence["change_rows_loaded"] > 0, "the writer had not loaded any change yet"),
        (not down["Running"], "Postgres did not stop"),
        (again["Running"] and again["StartedAt"] > down["FinishedAt"], "Postgres did not start again"),
        (evidence["commits_at_restart"] < evidence["commits_total"], "no change came after the restart"),
    ]
    return [message for ok, message in checks if not ok]


def pause_problems(evidence):
    """Why the pause does not count."""
    checks = [
        (evidence["writer_before"]["Running"], "the writer was not running before the fault"),
        (evidence["change_rows_loaded"] > 0, "the writer had not loaded any change yet"),
        (evidence["paused_at_start"]["Paused"] and evidence["paused_at_end"]["Paused"],
         "the service was not paused through the whole outage"),
        (not evidence["resumed"]["Paused"] and evidence["resumed"]["Running"],
         "the service did not come back"),
        (evidence["outage_seconds"] >= OUTAGE_SECONDS, "the outage was too short"),
        (evidence["commits_at_fault"] < evidence["commits_at_resume"] < evidence["commits_total"],
         "changes were not arriving through the whole outage"),
    ]
    return [message for ok, message in checks if not ok]


def require(found):
    if found:
        raise InvalidRun("; ".join(found))


def wait_until_loading(ctx, evidence):
    evidence["fault_after_commits"] = ctx.start_after
    while len(ctx.commits) < ctx.start_after or not loaded_ids(ctx):
        if ctx.load_done():
            raise InvalidRun("the workload ended before the writer loaded any change")
        time.sleep(0.2)
    evidence["writer_before"] = state(ctx.container)


def note_first_load(ctx, evidence, prefix, old, started):
    """Evidence only: shows whether the writer came back while changes were still arriving."""
    evidence.update(first_load_seconds=None, commits_at_first_load=None)
    while time.monotonic() - started < ctx.limit:
        if snapshots(ctx, prefix) != old:
            evidence.update(first_load_seconds=round(time.monotonic() - started, 1),
                            commits_at_first_load=len(ctx.commits))
            return
        time.sleep(0.5)


def kill_writer(ctx, evidence, prefix, need_pending):
    before = len(ctx.commits)
    evidence["killed_at"] = datetime.now(timezone.utc).isoformat()
    killed = time.monotonic()
    docker("kill", "--signal", "KILL", ctx.container)
    docker("wait", ctx.container)
    after = len(ctx.commits)
    evidence["writer_dead"] = state(ctx.container)

    # Iceberg stands still while the writer is dead, so this is what it held at the kill.
    loaded = loaded_ids(ctx)
    pending = pending_ids(ctx.changes, before, after, loaded)
    old = snapshots(ctx, prefix)
    newest = max(ms for _, ms in old.values())
    died = datetime.fromisoformat(evidence["writer_dead"]["FinishedAt"]).timestamp() * 1000
    evidence["ms_from_last_snapshot_to_death"] = round(died - newest)
    # None: the tool keeps its position where the catalog cannot show it.
    evidence["position_saved_after_snapshot"] = (
        last_snapshot(prefix, ctx.position_table)[1] >= newest if ctx.position_table else None)
    docker("start", ctx.container)
    evidence.update(
        commits_at_kill=before, commits_at_restart=len(ctx.commits), commits_total=len(ctx.changes),
        change_rows_loaded=len(loaded), change_rows_pending=len(pending),
        restart_seconds=round(time.monotonic() - killed, 1), writer_restarted=state(ctx.container))
    require(problems(evidence, need_pending))
    note_first_load(ctx, evidence, prefix, old, killed)
    return killed


def kill_while_loading(ctx, evidence):
    """F1"""
    wait_until_loading(ctx, evidence)
    return kill_writer(ctx, evidence, catalog_prefix(), need_pending=True)


def kill_after_snapshot(ctx, evidence):
    """F2"""
    wait_until_loading(ctx, evidence)
    prefix = catalog_prefix()
    old = snapshots(ctx, prefix)
    while snapshots(ctx, prefix) == old:
        if ctx.load_done():
            raise InvalidRun("the workload ended before a new snapshot appeared")
    return kill_writer(ctx, evidence, prefix, need_pending=False)


def restart_source(ctx, evidence):
    """F3"""
    wait_until_loading(ctx, evidence)
    prefix, source = catalog_prefix(), ctx.service("pg-source")
    evidence.update(change_rows_loaded=len(loaded_ids(ctx)), commits_at_fault=len(ctx.commits),
                    commits_total=len(ctx.changes))
    old = snapshots(ctx, prefix)
    started = time.monotonic()
    # A replication client can hold up a clean stop, so the limit is explicit. The exit code tells which it was.
    docker("stop", "--timeout", "10", source)
    evidence["source_stopped"] = state(source)
    docker("start", source)
    evidence.update(source_restarted=state(source), commits_at_restart=len(ctx.commits),
                    restart_seconds=round(time.monotonic() - started, 1))
    require(restart_problems(evidence))
    note_first_load(ctx, evidence, prefix, old, started)
    return started


def pause(service):
    def fault(ctx, evidence):
        wait_until_loading(ctx, evidence)
        prefix, container = catalog_prefix(), ctx.service(service)
        evidence.update(change_rows_loaded=len(loaded_ids(ctx)), commits_at_fault=len(ctx.commits),
                        commits_total=len(ctx.changes))
        old = snapshots(ctx, prefix)
        started = time.monotonic()
        docker("pause", container)
        try:
            evidence["paused_at_start"] = state(container)
            time.sleep(max(0, OUTAGE_SECONDS - (time.monotonic() - started)))
            evidence["paused_at_end"] = state(container)
        finally:
            docker("unpause", container)
        evidence.update(outage_seconds=round(time.monotonic() - started, 1),
                        commits_at_resume=len(ctx.commits), resumed=state(container))
        require(pause_problems(evidence))
        note_first_load(ctx, evidence, prefix, old, started)
        return started
    return fault


FAULTS = {"F1": kill_while_loading, "F2": kill_after_snapshot, "F3": restart_source,
          "F4": pause("storage"), "F5": pause("lakekeeper")}
OUTAGES = {"F4": OUTAGE_SECONDS, "F5": OUTAGE_SECONDS}
# About 95 s of changes, so they still arrive after a 60 second outage.
TRANSACTIONS = {"F4": 450, "F5": 450}
