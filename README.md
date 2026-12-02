# NumaWeft

NumaWeft is a deterministic, node-local NUMA memory placement and page migration controller. It models base and huge pages, memory tiers, asymmetric NUMA distance, process CPU/allowed-node policy, pinned pages, byte charges, observed residency and resumable migration batches. The default backend is synthetic, so the complete behavior is available without privileges; Linux topology discovery is read-only and optional.

The JSON command reads one request per line and writes one receipt per line:

```sh
go run ./cmd/numaweft < examples/session.jsonl
```

The first request is normally `load_topology`, followed by `register_process`, `allocate`, `plan_migration`, `run_migration`, `verify`, `checkpoint` or `reopen`. Every receipt contains a stable operation status and the relevant byte, node, generation or issue values. See `examples/session.jsonl` for an end-to-end run and `docs/protocol.md` for the request shapes.

Allocation honors optional placement policies for both base and huge pages: required tiers, a required/preferred maximum access distance (worst case across CPU-local sources), per-kind minimum remaining free capacity, per-process soft/hard share ceilings and spread scoring. Hard violations reject the request and explain every candidate with stable reason codes; soft rules accumulate deterministic penalties under a fixed tie-break order. `examples/policy-session.jsonl` demonstrates binding, inline policies, huge-page placement, soft scoring, idempotent replay and a per-candidate rejection report.

Run the native checks with:

```sh
go test ./...
go test ./... -run TestInterruptedMigrationEquivalent
go test ./... -bench BenchmarkPlanner
```

The repository does not change host NUMA policy and does not require `/proc` or `/sys` writes. It is designed for synthetic and isolated validation.
