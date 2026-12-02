# JSONL protocol

Each input line is a JSON object with `id` and `op`. The matching output carries the same `id`, `ok`, and either `result` or `error`. A failed operation does not terminate the stream.

Core operations are `load_topology`, `register_process`, `allocate`, `set_hotness`, `set_pinned`, `plan_migration`, `replan_migration`, `run_migration`, `rebind`, `verify`, `inspect`, `checkpoint`, and `reopen`. Administrative synthetic-backend operations used for deterministic validation are `inject_move_failure`, `relocate_external`, `set_node_online`, and `update_topology` (replace the whole topology, for example after a node is removed).

`allocate` is idempotent by `allocation.request_id`. Migration execution is idempotent by the stored batch item. `run_migration.max_moves` creates an explicit stable chunk boundary; failures remain retryable unless a page generation, pin, target or policy change makes the item blocked. `rebind` reports pinned stranded bytes instead of discarding them.

After a plan exists, a target node may go offline (`set_node_online`) or disappear from the topology (`update_topology`). `replan_migration` safely rebuilds only the unfinished items of a batch. Its request is `replan: {batch_id, process_id?, target_nodes?, reason?}`; the flat `batch_id`/`process_id`/`target_nodes` fields and the `replan` op alias are accepted, and `plan_migration` with `plan.replan: true` is equivalent. Semantics:

- Completed (`done`) moves are preserved byte-for-byte with their original receipts; `batch.moved_bytes` is recomputed from those done items only, so replanning never re-accumulates moved bytes.
- Every pending/retry/blocked item is re-resolved against the current topology and the process's current `allowed_nodes` (an explicit `target_nodes` list narrows the universe and must still be online and allowed). A replacement must exist, be online and policy-allowed, fit the page kind's capacity after committed usage, reservations and the other replacement moves, and have a directed distance from the page's current node. Selection uses the same cost model as initial planning (directed distance dominates; per-node page pressure breaks ties).
- A page with no permissible alternative becomes an explicit `blocked` move whose `error` lists the rejection reasons; the batch state is `blocked` when no executable item remains, and `run_migration` skips blocked items. Re-enabling a node or widening the allowed set and replanning recovers those items (they are reaffirmed or rerouted).
- Pinned pages are never routed: a move whose page became pinned is marked `blocked` with `page is pinned`; pinned pages that had no move at initial plan time keep their blocked-byte contribution.
- Replanning records the current topology epoch and policy generation on the batch, clearing the `policy changed ... replan required` run guard. A completed or cancelled batch is returned unchanged.

Checkpoint files contain the topology, ledger envelope, backend observation and prior move receipts under one checksum. `reopen` refuses a truncated or modified checkpoint.
