# JSONL protocol

Each input line is a JSON object with `id` and `op`. The matching output carries the same `id`, `ok`, and either `result` or `error`. A failed operation does not terminate the stream.

Core operations are `load_topology`, `register_process`, `allocate`, `set_hotness`, `set_pinned`, `plan_migration`, `run_migration`, `rebind`, `rebind_begin`, `rebind_commit`, `rebind_cancel`, `rebind_status`, `verify`, `inspect`, `checkpoint`, and `reopen`. Administrative synthetic-backend operations used for deterministic validation are `inject_move_failure`, `relocate_external`, and `set_node_online`.

`allocate` is idempotent by `allocation.request_id`. Migration execution is idempotent by the stored batch item. `run_migration.max_moves` creates an explicit stable chunk boundary; failures remain retryable unless a page generation, pin, target or policy change makes the item blocked. `rebind` reports pinned stranded bytes instead of discarding them.

## Transactional rebind

Tightening `allowed_nodes` through the legacy `rebind` op changes the policy before the pages move, so a capacity shortfall leaves the process half-migrated. The transactional ops keep the policy fully interpretable on its current generation until every movable page is in place:

- `rebind_begin` takes `rebind_request: {transaction_id, process_id, target_nodes, reason?}`. It only computes a preview: `movable_bytes`, `pinned_bytes`, `no_capacity_bytes`, `already_placed_bytes`, per-page lists and `ready`. The process policy, its generation and every page are untouched, and repeating the same open `transaction_id` replays the stored preview.
- `rebind_commit` takes `transaction_id`. It re-validates each planned move (page generation, source node, pin state and online target), executes the moves and publishes the new policy generation only after the last movable page lands. Any failure leaves the transaction open on the old policy; retrying the same call resumes at the first unfinished move. Commit is refused while `no_capacity_bytes` is non-zero. Pinned pages outside the target set are never moved and return as explicit `pinned_exceptions`; the process becomes `degraded` with the pinned bytes reported as stranded.
- `rebind_cancel` takes `transaction_id` and abandons an open transaction. Pages already moved stay where they are under the still-active old policy; the receipt reports `moved_bytes`.
- `rebind_status` returns the persisted transaction. States are `open`, `committed` and `cancelled`.

Terminal transactions are idempotent: a repeated `rebind_commit` or `rebind_cancel` returns the stored receipt with `replayed: true` and never moves a page twice, including after `checkpoint`/`reopen`. Reusing a terminal `transaction_id` in `rebind_begin` is rejected; begin a new id instead. While a transaction is open, direct `set_allowed_nodes`-style policy edits and a second open transaction for the same process are both refused. Transactions are part of the checksummed ledger snapshot, so an in-flight commit can be resumed across `reopen`.

Checkpoint files contain the topology, ledger envelope, backend observation and prior move receipts under one checksum. `reopen` refuses a truncated or modified checkpoint.
