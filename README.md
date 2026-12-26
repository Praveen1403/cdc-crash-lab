# CDC Crash Lab

[![Tests](https://github.com/Praveen1403/cdc-crash-lab/actions/workflows/test.yml/badge.svg)](https://github.com/Praveen1403/cdc-crash-lab/actions/workflows/test.yml)

**Crash three Postgres-to-Iceberg replication tools in the same ways, then check every row for losses, duplicates and errors.**

Debezium Server, Flink CDC and Kafka Connect can each copy changes from Postgres to Apache Iceberg as they happen (change data capture, CDC). This lab shows what each one leaves behind after a crash.

Everything runs on your own machine in Docker, with made-up data and only open-source software.

## Results

Runs that ended with exactly the same rows as Postgres, out of 5:

| Fault | debezium-server-iceberg, upsert, deletes removed | debezium-server-iceberg, upsert, deletes kept | Flink CDC | Kafka Connect |
|---|---|---|---|---|
| F1: kill the writer while it loads | **4** | 5 | 5 | 5 |
| F2: kill the writer right after a new snapshot | **1** | 5 | 5 | 5 |
| F3: restart Postgres | 5 | 5 | 5 | 5 |
| F4: pause storage for 60 seconds | 5 | 5 | 5 | 5 |
| F5: pause the catalog for 60 seconds | 5 | 5 | 5 | 5 |

Each tool also passed one run without a fault. That makes 104 runs on 2026-12-24, all in [matrix.csv](matrix.csv), with the proof behind each one in [matrix.evidence.jsonl](matrix.evidence.jsonl). No tool lost a row.

debezium-server-iceberg only appends by default. Both of its columns use `upsert=true`, so that its tables can be compared with Postgres.

### debezium-server-iceberg 1.3.0 can leave rows twice

This happened with `upsert=true` and `upsert-keep-deletes=false`.

- **What happens:** the tool commits a batch to Iceberg one table at a time, and then saves its position. A crash in between makes it send the batch again, and rows that were inserted just before the crash can end up twice. In all 5 failed runs, the logs show the crash after one table's commit and before the other's. The copies were still there three minutes later.
- **Old values too:** in one of the 5 runs, a row also kept an old value next to the new one, so a query can return outdated data.
- **Why:** with this setting, the writer adds a new row without first deleting an older copy, which the code calls an optimization ([`BaseDeltaTaskWriter`](https://github.com/memiiso/debezium-server-iceberg/blob/1.3.0.Final/debezium-server-iceberg-sink/src/main/java/io/debezium/server/iceberg/tableoperator/BaseDeltaTaskWriter.java)). If the row was also updated before the tool caught up, both changes are merged into one "new" row, so the old copy stays. This explanation comes from reading the code.
- **This was already known.** [Issue 773](https://github.com/memiiso/debezium-server-iceberg/issues/773) describes the crash between data and position. Its text says that upsert mode absorbs the duplicates, but [a later comment](https://github.com/memiiso/debezium-server-iceberg/issues/773#issuecomment-6793627452) says that it does not for inserts. These runs confirm the comment for `upsert-keep-deletes=false`, and saw no duplicate with `true`.
- **What to do:** with `upsert=true`, keep `upsert-keep-deletes=true`, its default. It was killed 8 times before its position was saved, without a duplicate. It keeps deleted rows, so filter them out with `__deleted`.
- **Not tested:** `multi-table-transaction=true`, which is off by default. It is meant to commit all tables of a batch together, so it should close the window seen here. The docs say that a crash between data and position can still repeat changes.

### Kafka Connect is right in the end, but its log has duplicates

The Iceberg sink appends every change by design, so you work out the current state yourself. That state was right in every run. After every kill (F1 and F2) the log held 140 to 480 duplicate events, so counting or summing it directly gives wrong numbers.

The sink did not cause them: it wrote no Kafka message twice. The Debezium source sent events to Kafka again after the kill. Kafka Connect can prevent that with exactly-once support for sources, which is off by default and was left off here.

It also needed 88 to 94 seconds to recover from a kill; the other tools' passing runs needed 25 to 49. The cause was not investigated.

## Requirements

- Docker with Compose and about 8 GB of memory. The first run downloads about 6 GB of images
- [uv](https://docs.astral.sh/uv/getting-started/installation/)
- `make`
- Free ports 15432, 18080 and 18181 on 127.0.0.1

| System | Status |
|---|---|
| macOS | Developed and tested here (Apple M5). All published runs are from this machine |
| Linux | Partly tested: on Ubuntu 24.04 (ARM), in a container with its own Docker Engine, `flink-cdc` and `kafka-connect` passed one run each, without a fault. On x86, only the fast tests run (on every push) |
| Windows | Not tested. Use [WSL 2](https://learn.microsoft.com/windows/wsl/install) and clone the project into its own file system, not under `/mnt/c` |

## Quick start

This reproduces a failure. Run every command from the project folder.

```sh
make run TOOL=debezium-server FAULT=F2 SEED=4 RESULTS=my-runs.csv
make down
```

The run takes about 4 minutes, after the downloads. It starts a fresh stack, loads data, kills the tool and compares. It should end like this:

```
debezium-server fault=F2 seed=4: {'missing_rows': 0, 'extra_rows': 4, 'wrong_rows': 2} recovery_seconds=122 verdict=did_not_recover
```

`make` then reports an error, because a failed comparison is a failed command. `make down` removes the containers and their data.

**Your numbers can differ.** The seed repeats the data and the moment of the crash, but not to the millisecond. This case failed in every run made for this project, with different rows. Seed 2 passed in the table above and failed when repeated. The repeats are in [repeats.csv](repeats.csv). If yours passes, try another seed from 1 to 5.

**About terms:** each run starts a private Lakekeeper catalog on your machine and accepts its terms of use for you, because the catalog does not start without that. See `create_warehouse` in [lab/run.py](lab/run.py).

### Other commands

| Command | Does |
|---|---|
| `make run TOOL=<tool> FAULT=<none, F1 to F5> SEED=<n> RESULTS=my-runs.csv` | one run |
| `make matrix` | every case that `matrix.csv` does not have. To run all 104 yourself, first move `matrix.csv` and `matrix.evidence.jsonl` away. Takes about 4 hours |
| `make check-checker TOOL=<tool>` | plants a missing, an extra and a wrong row, and checks that the lab finds each one |
| `make test` | the unit tests, without Docker |

`<tool>` is `debezium-server` (deletes removed), `debezium-server-keep-deletes`, `flink-cdc` or `kafka-connect`. The first Kafka Connect run builds the Iceberg sink from source, because it is not published as a download.

## How it works

```
seeded changes -> Postgres -> [ one tool ] -> Iceberg on SeaweedFS
                      |                            |
                      +------ Trino compares ------+-> matrix.csv
```

1. A fresh stack starts, and the tool copies 400 rows.
2. 200 transactions with 10 inserts, updates and deletes each run against two tables. F4 and F5 use 450, so changes still arrive after the pause.
3. After 30, 47, 64, 81 or 98 transactions, depending on the seed, the fault hits. All tools get the same moments.
4. When the changes end, Trino compares every row and column with Postgres. It never asks the tool.

- **Killed** means SIGKILL on the process that writes to Iceberg: the Debezium Server container, the Flink TaskManager or the Kafka Connect worker. It is started again at once.
- **Time limit:** 120 seconds after the fault is over. A run with any difference by then is `did_not_recover`, and is watched for one more minute to tell late from never.
- **A run counts only if the fault really hit.** For example, a kill must end the process with code 137 while changes are still arriving. A run that misses is marked `invalid`. None of the 104 did.
- **Restarts:** Docker also restarts any writer that exits by itself, the same for every tool. None did.

## Versions and settings

| Part | Version |
|---|---|
| debezium-server-iceberg | 1.3.0 (with Debezium 3.7.0) |
| Flink CDC / Flink | 3.7.0 / 1.20.6 (with Iceberg 1.10.1 and Debezium 1.9.8) |
| Iceberg Kafka Connect sink / Connect worker / broker | 1.12.0 / 4.3.1 / 4.4.0 (with Debezium 3.8.0) |
| Postgres, Lakekeeper, SeaweedFS, Trino | 17.12, 0.15.3, 4.59, 484 |

Each tool uses its defaults, or else the example from its own docs. The one deliberate exception is `upsert-keep-deletes=false`, which is neither. The files are in [tools/](tools/). These choices matter most:

- **Commit interval:** 3 seconds for Flink CDC (from its docs) and for Kafka Connect. The Kafka Connect default is 5 minutes, longer than the time limit, so every run would have failed.
- **Postgres `REPLICA IDENTITY FULL`** for every tool, because Flink CDC stopped on an update without it in a trial.
- **Connect worker 4.3.1:** the Iceberg 1.12.0 sink did not start on Kafka Connect 4.4.0 in a trial.
- **debezium-server-iceberg saves its position after every batch** (`offset.flush.interval.ms=0`), as in its Lakekeeper example.

## Limits

- **Five passes do not prove that a tool is safe.** A rarer problem could need hundreds of runs.
- **F2 is the same moment for every tool, not the same internal state.** Only debezium-server-iceberg shows its saved position in the catalog, so only there can the lab prove that the gap was hit.
- **A passing run is not watched further** after two clean checks, 3 seconds apart and after all changes are in.
- **This is not a speed test.** `recovery_seconds` includes the rest of the changes, so for most runs it is only the shortest time possible.
- **Small and simple:** two tables, one Postgres, one machine, a few thousand changes, no schema changes.
- **Debezium Server runs emulated on Apple Silicon,** because its image is published for amd64 only. Linux on ARM needs amd64 emulation set up in Docker.
- **F3 was mostly a hard stop.** Postgres gets 10 seconds to stop. In 17 of the 20 runs it did not stop cleanly and was killed (exit code 137).
- [results.csv](results.csv) holds earlier runs, made while the lab was being built. Their kills all hit at the same moment, so they are not in the table above.

## License and credits

MIT, see [LICENSE](LICENSE). The configs in `tools/` follow the documentation of [debezium-server-iceberg](https://github.com/memiiso/debezium-server-iceberg), [Flink CDC](https://github.com/apache/flink-cdc), [Apache Iceberg](https://github.com/apache/iceberg) and [Apache Kafka](https://github.com/apache/kafka), all Apache-2.0. Not affiliated with any of these projects.
