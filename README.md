# NumaWeft

NumaWeft is a deterministic, node-local NUMA memory placement and page migration controller. It models base and huge pages, memory tiers, asymmetric NUMA distance, process CPU/allowed-node policy, pinned pages, byte charges, observed residency and resumable migration batches. The default backend is synthetic, so the complete behavior is available without privileges; Linux topology discovery is read-only and optional.

The JSON command reads one request per line and writes one receipt per line:

```sh
go run ./cmd/numaweft < examples/session.jsonl
go run ./cmd/numaweft < examples/rebind-session.jsonl
```

The first request is normally `load_topology`, followed by `register_process`, `allocate`, `plan_migration`, `run_migration`, `verify`, `checkpoint` or `reopen`. Every receipt contains a stable operation status and the relevant byte, node, generation or issue values. See `examples/session.jsonl` for an end-to-end run and `docs/protocol.md` for the request shapes.

Tightening allowed nodes is available as a preview/commit/cancel transaction (`rebind_begin`, `rebind_commit`, `rebind_cancel`, `rebind_status`). The preview lists movable, pinned, no-capacity and already-placed bytes without touching the process policy; commit moves every movable page first and only then publishes the new policy generation, keeping pinned pages as explicit exceptions. Transactions are checkpointed, so retrying a commit or reopening the process never moves a page twice. The legacy non-transactional `rebind` op remains available.

Run the native checks with:

```sh
go test ./...
go test ./... -run TestInterruptedMigrationEquivalent
go test ./... -bench BenchmarkPlanner
```

The repository does not change host NUMA policy and does not require `/proc` or `/sys` writes. It is designed for synthetic and isolated validation.
