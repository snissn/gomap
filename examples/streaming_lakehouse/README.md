# TreeDB Streaming Lakehouse Example

A single-binary Go example showing how TreeDB replaces a multi-tier streaming
lakehouse stack (ACID ledger + micro-batched time-series ingest + columnar
vector search + zero-local-log object-store replay) with zero external
infrastructure dependencies.

## Architecture

1. **ACID Ledger (`ProfileCommandWALDurable`)**: `ApplyLedgerDelta` applies
   idempotent balance mutations with `WriteSync()` so duplicate retries never
   double-credit.
2. **Micro-Batched Stream Archive (`ProfileNoWALFast` + `IndexOuterLeavesInValueLog`)**:
   Folds 1-minute OHLCV candles in memory, writes pre-sized batches, seals
   immutable segments via `Checkpoint()`, and publishes incrementally via
   `TreeDB/objstore.PublishIncrementalSnapshot`.
3. **Columnar & Vector Analytics (`TreeDB/collections` `ColumnStoreConfig`)**:
   Bulk-inserts `ticks`, `candles_1m`, and 4-bar `float32` return vectors
   (`patterns`) via `InsertBatch` and queries nearest historical windows with
   `SearchVectorsExact`.
4. **Zero-Local-Log Remote Replay (`TreeDB/objstore.OpenRemoteSnapshot`)**:
   Opens a published snapshot into an index-only directory with **zero local
   `.log` or `.tca` files** and replays raw ticks over block-cached Range reads.

## Quickstart

Run locally with simulated ticks, publish to a local `FSBackend` bucket, and
immediately replay from a clean zero-local-log remote handle:

```sh
go run ./examples/streaming_lakehouse \
  --db /tmp/treedb-lakehouse \
  --ticks 2000 \
  --publish-dir /tmp/treedb-lakehouse-bucket \
  --open-remote
```

Or publish to an HTTP/S3-compatible endpoint:

```sh
go run ./examples/streaming_lakehouse \
  --db /tmp/treedb-lakehouse \
  --ticks 2000 \
  --publish-url http://127.0.0.1:9000/my-bucket \
  --publish-prefix btc-prod \
  --open-remote
```

Run the end-to-end test suite:

```sh
GOWORK=off go test -race -v ./examples/streaming_lakehouse/...
```
