# JSONL protocol

Each input line is a JSON object with `id` and `op`. The matching output carries the same `id`, `ok`, and either `result` or `error`. A failed operation does not terminate the stream.

Core operations are `load_topology`, `register_process`, `allocate`, `set_hotness`, `set_pinned`, `plan_migration`, `run_migration`, `rebind`, `verify`, `inspect`, `checkpoint`, `reopen`, and `upgrade_topology`. Administrative synthetic-backend operations used for deterministic validation are `inject_move_failure`, `relocate_external`, and `set_node_online`.

`allocate` is idempotent by `allocation.request_id`. Migration execution is idempotent by the stored batch item. `run_migration.max_moves` creates an explicit stable chunk boundary; failures remain retryable unless a page generation, pin, target or policy change makes the item blocked. `rebind` reports pinned stranded bytes instead of discarding them.

Checkpoint files contain the topology, ledger envelope, backend observation and prior move receipts under one checksum. `reopen` refuses a truncated or modified checkpoint.

## Topology upgrade (v1 -> v2)

`upgrade_topology` promotes a symmetric (v1) topology to the directional v2 distance model. With no `topology` argument the current topology's own symmetric distances are promoted in place; with a `topology` argument the supplied document is validated as the target. The upgrade is transactional: an invalid target is rejected before anything is mutated and the previous state (including an on-disk checkpoint) remains startable.

The upgrade preserves prior migration work exactly:

* Completed moves stay `done`. Their pages and charges are untouched, so no completed page is billed a second time and no move is replayed.
* Every unfinished batch has its pre-upgrade distance basis frozen (`distance_version` + `distance_basis`). Its remaining moves keep running against the distances that planned them even after the live topology becomes directional.
* Only batches planned after the upgrade record the new v2 directional distances.
* An outstanding move whose target or source is not described by the upgraded topology or the frozen basis is explicitly blocked with a reason. Unknown nodes are never guessed, mirrored, or re-routed.

A completed move is never re-attempted. A batch item that the upgrade could not carry forward is reported in the receipt's `blocked` list and remains terminal for that batch.

