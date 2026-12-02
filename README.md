# NumaWeft

NumaWeft is a deterministic, node-local NUMA memory placement and page migration controller. It models base and huge pages, memory tiers, asymmetric NUMA distance, process CPU/allowed-node policy, pinned pages, byte charges, observed residency and resumable migration batches. The default backend is synthetic, so the complete behavior is available without privileges; Linux topology discovery is read-only and optional.

The JSON command reads one request per line and writes one receipt per line:

```sh
go run ./cmd/numaweft < examples/session.jsonl
```

The first request is normally `load_topology`, followed by `register_process`, `quote`/`fulfill_quote` (or the one-shot `allocate`), `plan_migration`, `run_migration`, `verify`, `checkpoint` or `reopen`. Every receipt contains a stable operation status and the relevant byte, node, generation or issue values. See `examples/session.jsonl` for an end-to-end run and `docs/protocol.md` for the request shapes.

## Capacity quotes

Before a process formally allocates, the scheduler can confirm that a node can set aside capacity with `quote`. An offered quote holds its node/page-kind bytes until its absolute deadline, so no other allocation can borrow them; `fulfill_quote` then materializes the pages against the quote exactly once. A quote id is a permanent identity: after the deadline the capacity is reusable, but the expired quote is retained and can never be fulfilled or re-created. `audit` separates, per node and page kind, the committed `used` bytes, quote-`reserved` bytes and genuinely `free` capacity. Checkpoints persist the ledger clock and every quote state, so a `reopen` keeps the original deadlines and committed results.

Run the native checks with:

```sh
go test ./...
go test ./... -run TestInterruptedMigrationEquivalent
go test ./... -bench BenchmarkPlanner
```

The repository does not change host NUMA policy and does not require `/proc` or `/sys` writes. It is designed for synthetic and isolated validation.
