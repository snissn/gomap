# TreeDB shared-owner PostgreSQL FDW (`examples/postgres_fdw`)

Start with **REPORT.md** and **results/composite.jsonl** (SQL matrix) / **results/stock.jsonl** (stock native document GetMany control). Source and data only; no host binaries, database, or credentials. The shared-owner FDW installs into a disposable PostgreSQL 17 prefix as the `treedb_ipc` extension (`treedb_ipc.so`, `treedb_ipc--0.1.sql`, `treedb_ipc.control`). No external service is required at runtime.

**Reproduce:** Linux, non-root process, Go 1.26+, C compiler, `libpq`, Python 3.9+, and **your own private, writable PostgreSQL 17 build or extracted Debian/PGDG prefix with all runtime dependencies**, including C server headers. Expected layout under `$PG_PRIVATE_PREFIX`: `usr/include/postgresql/17/server`, `usr/lib/postgresql/17/{bin,lib}`, and `usr/share/postgresql/17`. Never point this at a production server installation. Private PostgreSQL must discover its extension directory relative to its own executable (relocated Linux builds/prefixes do). Set `LD_LIBRARY_PATH` for the private installation if needed. Do not run as root.

From `examples/postgres_fdw/` (this directory), all Go modules resolve directly against this repository (`../../..`), with zero external checkout required. Run:

    NETWORK=unix PG_PRIVATE_PREFIX=/absolute/path/to/scratch-pg17 bash replay.sh

To run the full **4-way SQL benchmark** (PostgreSQL 17 Heap vs PG 17 + TreeDB FDW vs TreeDB `pgwire` vs TreeDB Native Go `database/sql`, documented in `REPORT.md` with captured data in `results/four_way_sql.jsonl`):

    FOUR_WAY=1 NETWORK=tcp ROWS=64000 ITERATIONS=500 REPS=3 PG_PRIVATE_PREFIX=/absolute/path/to/scratch-pg17 bash replay.sh

Use `NETWORK=tcp` for the loopback TCP owner transport; `NETWORK=unix` is the default. For Unix socket paths, use a short scratch directory path. Client-to-PostgreSQL always uses loopback TCP, and the standalone stock document probe uses loopback TCP in both modes. For a fast smoke run, set `ROWS=4000 ITERATIONS=40 REPS=1`. `GOMAXPROCS` defaults to 4. The harness requires isolated scratch resources and runs real process-kill and cancellation tests against **only its own child processes**, removing private local data on normal exit. No public bind is opened; a fresh 256-bit private token is generated per run and checked prior to service.

- `src/`: persistent TreeDB owner using the native frame codec and `TreeDB.ConditionalTxn` (including `SetIfAbsent` on insert).
- `ext/`: pure C PostgreSQL FDW extension (`treedb_ipc`) and IPC client; no Go shared runtime embedded in PostgreSQL backends.
- `stock/`: independent stock TDB1 `GetMany` client plus a minimal fixture around the stock production collection handler.
- `harness/`: standalone PostgreSQL CRUD, throughput, socket echo, and crash/recovery harness (`run.py` + `pg_support.py`), including no-storage controls (`sql_echo` and `ipc_echo`).
- `results/final.jsonl` and `results/composite.jsonl`: captured historical 128k SQL matrices and raw external ack oracles from the study documented in `REPORT.md`.

This example is standalone (`examples/postgres_fdw/src` and `examples/postgres_fdw/stock` have their own `go.mod` files with `replace github.com/snissn/gomap => ../../..`) and is not built by the root Go module.
