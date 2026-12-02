# JSONL protocol

Each input line is a JSON object with `id` and `op`. The matching output carries the same `id`, `ok`, and either `result` or `error`. A failed operation does not terminate the stream.

Core operations are `load_topology`, `register_process`, `allocate`, `set_hotness`, `set_pinned`, `release_pages`, `plan_migration`, `run_migration`, `rebind`, `verify`, `inspect`, `checkpoint`, and `reopen`. Administrative synthetic-backend operations used for deterministic validation are `inject_move_failure`, `relocate_external`, and `set_node_online`.

`allocate` is idempotent by `allocation.request_id`. Migration execution is idempotent by the stored batch item. `run_migration.max_moves` creates an explicit stable chunk boundary; failures remain retryable unless a page generation, pin, target or policy change makes the item blocked. `rebind` reports pinned stranded bytes instead of discarding them. `release_pages` frees committed pages and updates the planner's hotness index, but refuses any page still referenced by a non-terminal batch.

Checkpoint files contain the topology, ledger envelope, backend observation and prior move receipts under one checksum. `reopen` refuses a truncated or modified checkpoint.
