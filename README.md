# NumaWeft

NumaWeft is a deterministic, node-local NUMA memory placement and page migration controller. It models base and huge pages, memory tiers, asymmetric NUMA distance, process CPU/allowed-node policy, pinned pages, byte charges, observed residency and resumable migration batches. The default backend is synthetic, so the complete behavior is available without privileges; Linux topology discovery is read-only and optional.

The JSON command reads one request per line and writes one receipt per line:

```sh
go run ./cmd/numaweft < examples/session.jsonl
```

The first request is normally `load_topology`, followed by `register_process`, `allocate`, `plan_migration`, `run_migration`, `verify`, `checkpoint` or `reopen`. Every receipt contains a stable operation status and the relevant byte, node, generation or issue values. See `examples/session.jsonl` for an end-to-end run and `docs/protocol.md` for the request shapes.

Two full nodes exchanging two designated same-shape pages near each process's CPUs is handled by `swap_pages`: it validates mutual allowed-node policy and equal shape, excludes pinned pages, runs a three-move choreography through one temporary page, and commits both ledger residencies atomically. The swap id is idempotent across retries and checkpoint/reopen recovery, so a completed swap is never executed (or reversed) twice. Run the deterministic failure/recovery walkthrough with:

```sh
go run ./cmd/numaweft < examples/swap-session.jsonl
```

Run the native checks with:

```sh
go test ./...
go test ./... -run TestInterruptedMigrationEquivalent
go test ./r11verify/ -v
go test ./... -bench BenchmarkPlanner
```

The repository does not change host NUMA policy and does not require `/proc` or `/sys` writes. It is designed for synthetic and isolated validation.
