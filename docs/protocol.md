# JSONL protocol

Each input line is a JSON object with `id` and `op`. The matching output carries the same `id`, `ok`, and either `result` or `error`. A failed operation does not terminate the stream.

Core operations are `load_topology`, `register_process`, `allocate`, `release_pages`, `set_hotness`, `set_pinned`, `plan_migration`, `run_migration`, `rebind`, `verify`, `inspect`, `checkpoint`, and `reopen`. Administrative synthetic-backend operations used for deterministic validation are `inject_move_failure`, `relocate_external`, and `set_node_online`.

`allocate` is idempotent by `allocation.request_id`. Migration execution is idempotent by the stored batch item. `run_migration.max_moves` creates an explicit stable chunk boundary; failures remain retryable unless a page generation, pin, target or policy change makes the item blocked. `rebind` reports pinned stranded bytes instead of discarding them.

## Page generations and the release lifecycle

Every page is identified by `process_id`, `mapping_id`, `index` and a monotonically increasing `generation`. The triple without the generation is the page *slot*. The ledger keeps a per-slot generation watermark that survives release and checkpoint/reopen.

`release_pages` takes a list of fully qualified page ids and releases them across all three subsystems: the residency backend drops the observations first, then the ledger removes the pages and their byte charges in one atomic transaction, recomputing node usage and process stranded bytes. A failed backend release rolls back any earlier observations in the same call; a failed ledger commit rematerializes every backend observation, so the ledger, backend and billing view can never diverge. Releasing an unknown page, a stale generation, or the same id twice returns a `ledger generation conflict` and changes nothing.

Reallocating a released slot through `allocate` reuses the same mapping index but commits a generation equal to the slot watermark plus one. A recreated mapping must keep the same process, page kind and page size and cannot grow beyond the original length. Committing a page whose generation is not exactly one above the watermark is rejected with a conflict, so a replayed or forged old generation never reaches the ledger.

Batches planned before a release keep their original `PageID`. During `run_migration` every move is checked item by item against the live page:

- a missing page or a generation mismatch is reported as `blocked` with a `page generation conflict` error carrying the current watermark;
- a source node mismatch is reported as `blocked` with a `page source changed` error;
- backend move failures remain `retry` and do not block sibling moves.

A blocked item is visible on the batch (`status: "blocked"`, counted in `blocked` and `conflicts`) but never holds back the other valid moves in the same batch. The batch state is reconciled from all moves after each run, and the scheduler retires a batch whose remaining items are all blocked instead of reattempting it. Replanning against the live ledger always references current generations.

Checkpoint files contain the topology, ledger envelope (including the slot generation watermarks), backend observations and prior move receipts under one checksum. On `reopen`, the restored backend is reconciled against the ledger: an observation with no ledger owner, a generation mismatch, a node mismatch or a missing residency entry refuses the checkpoint, so a released page can never be resurrected from an old backend state.
