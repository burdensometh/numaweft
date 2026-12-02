# NumaWeft

NumaWeft is a deterministic, node-local NUMA memory placement and page migration controller. It models base and huge pages, memory tiers, asymmetric NUMA distance, process CPU/allowed-node policy, pinned pages, byte charges, observed residency and resumable migration batches. The default backend is synthetic, so the complete behavior is available without privileges; Linux topology discovery is read-only and optional.

The JSON command reads one request per line and writes one receipt per line:

```sh
go run ./cmd/numaweft < examples/session.jsonl
```

The first request is normally `load_topology`, followed by `register_process`, `allocate`, `plan_migration`, `run_migration`, `verify`, `checkpoint` or `reopen`. Every receipt contains a stable operation status and the relevant byte, node, generation or issue values. See `examples/session.jsonl` for an end-to-end run and `docs/protocol.md` for the request shapes. `examples/replan.jsonl` exercises safe replanning after a planned target goes offline: completed moves keep their receipts, the remaining pages are rerouted by current allowed nodes/capacity/directed distance, and `moved_bytes` is not double-counted.

Run the native checks with:

```sh
go test ./...
go test ./... -run TestInterruptedMigrationEquivalent
go test ./... -bench BenchmarkPlanner
```

The repository does not change host NUMA policy and does not require `/proc` or `/sys` writes. It is designed for synthetic and isolated validation.
