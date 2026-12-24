"""Run every case that matrix.csv does not have yet. Safe to stop and start again.

matrix.csv is separate from results.csv, whose crash runs all broke the tool at the same moment.
"""
import csv
import subprocess
import sys
import time

from lab import fault, run

MATRIX = run.ROOT / "matrix.csv"
SEEDS = range(1, 6)
ATTEMPTS = 3  # an invalid or broken run says nothing about the tool, so try again


def cases():
    """104 cases. All tools meet a fault with one seed before the next, so a partial table is fair."""
    yield from ((tool, "none", 1) for tool in run.TOOLS)
    yield from ((tool, name, seed) for seed in SEEDS for name in fault.FAULTS for tool in run.TOOLS)


def recorded(path):
    if not path.exists():
        return set()
    with path.open(newline="") as file:
        return {(r["tool"], r["fault"], int(r["seed"])) for r in csv.DictReader(file)
                if r["verdict"] != "invalid"}


def main():
    todo = [case for case in cases() if case not in recorded(MATRIX)]
    print(f"{len(todo)} cases to run", flush=True)
    for number, case in enumerate(todo, 1):
        tool, name, seed = case
        for _ in range(ATTEMPTS):
            print(f"[{number}/{len(todo)} {time.strftime('%T')}] {tool} {name} seed {seed}", flush=True)
            subprocess.run([sys.executable, "-m", "lab.run", "--tool", tool, "--fault", name,
                            "--seed", str(seed), "--results", str(MATRIX)], cwd=run.ROOT)
            if case in recorded(MATRIX):
                break
    run.remove_stack()
    missing = [case for case in cases() if case not in recorded(MATRIX)]
    if missing:
        sys.exit(f"{len(missing)} cases have no valid run: {missing}")
    print("all cases are recorded")


if __name__ == "__main__":
    main()
