# TreeDB shared-owner FDW: private, reproducible comparative study

Start with **REPORT.md** and **results/composite.jsonl** (final SQL candidate) / **results/stock.jsonl** (stock native document GetMany control). Source and data only; no host binaries, database or credentials. The shared FDW is experimental and installed separately as treedb_ipc; it does not supersede or modify PR #6107. No external service is required at runtime.

**Reproduce:** Linux, non-root process, Go 1.26+, C compiler, libpq, Python 3.9+, **your own private, writable PostgreSQL 17 build or extracted Debian/PGDG prefix with all runtime dependencies**, including a C server-development tree. Replica directory: usr/include/postgresql/17/server, usr/lib/postgresql/17/{bin,lib} and usr/share/postgresql/17. Use a **disposable** checkout for the comparator; build-local.sh writes compiled output into that checkout, then into the private prefix. Never point this at a real server's installation. Private PostgreSQL must discover extension directory relative to its own executable (the relocated Linux installation used in this study does). Set LD_LIBRARY_PATH for this private installation if needed. Do not run as root.

From this directory create a sibling checkout via git clone https://github.com/snissn/gomap upstream, then git -C upstream fetch origin refs/pull/6107/head and git -C upstream checkout --detach 8aa880a15a7914d38d33bd5c523d0766184b760c. Supply the pinned hash directly if the PR head moved. The local Go module replacements use this upstream/ checkout. Then run:

    NETWORK=tcp PG_PRIVATE_PREFIX=/absolute/path/to/scratch-pg17 bash replay.sh

Select NETWORK=unix for the **untimed-here** Unix-domain comparison; it is the default when omitted. For Unix socket paths, unpack under a short path. Client-to-PostgreSQL always uses loopback TCP. The standalone stock document probe currently uses loopback TCP in both cases. For a first smoke test set ROWS=4000 ITERATIONS=40 REPS=1. GOMAXPROCS defaults to 4. The harness requires isolated scratch resources and runs real process-kill/cancellation tests against **only its own child processes**, with private local data removed on normal exit. No public bind; a new 256-bit private token is generated per run and checked prior to service.

- src/: persistent TreeDB owner using the native frame codec; private experimental FDW transaction payload.
- ext/: real C FDW and C client; no Go shared runtime in this PostgreSQL extension.
- stock/: independent stock TDB1 GetMany client plus a minimal private test fixture that uses the stock production collection handler (including regular HELLO and capabilities).
- harness/: real PostgreSQL CRUD, throughput, socket echo and crash/recovery harness, including no-storage controls.
- results/final.jsonl: 128k immediately before pushing composite index bounds. results/composite.jsonl: final 128k SQL matrix, 3 repetitions. Only the final implementation is supplied. pg-client wait intervals do not measure CPU time; TCP and host scheduler can contribute substantial variance. Captured raw external ack oracles are included.

This example is deliberately separate from the in-process FDW (#6107) and isn't built by the root Go module. The pinned upstream checkout is for a reproducible TreeDB version and for compiling/running the direct comparator; this PR does not copy its code or require it to merge.
