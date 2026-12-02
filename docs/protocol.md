# JSONL protocol

Each input line is a JSON object with `id` and `op`. The matching output carries the same `id`, `ok`, and either `result` or `error`. A failed operation does not terminate the stream.

Core operations are `load_topology`, `register_process`, `allocate`, `set_hotness`, `set_pinned`, `plan_migration`, `run_migration`, `rebind`, `promote`, `demote`, `groups`, `verify`, `inspect`, `audit`, `checkpoint`, and `reopen`. Administrative synthetic-backend operations used for deterministic validation are `inject_move_failure`, `relocate_external`, `drop_page`, and `set_node_online`.

`allocate` is idempotent by `allocation.request_id`. Migration execution is idempotent by the stored batch item. `run_migration.max_moves` creates an explicit stable chunk boundary; failures remain retryable unless a page generation, pin, target or policy change makes the item blocked. `rebind` reports pinned stranded bytes instead of discarding them.

## Page promotion

`promote` (body `{"process_id","mapping_id","node"?,"start_index"?,"dry_run"?}`) coalesces contiguous base pages of one mapping into huge pages. A group is eligible only when it is:

- the full huge-page span (`huge_page_size / base_page_size` pages) starting at a huge-page-aligned offset in that mapping,
- resident with every member on the same node,
- free of pinned members (a fixed page is never replaced).

Ineligible groups are reported under `skipped` with a `reason` (`incomplete-run`, `split-across-nodes`, `pinned-member`, `not-huge-aligned`, `huge-page-unsupported`, `node-not-allowed`, …) and the original base pages remain resident and usable. `dry_run` reports the groups that would merge without mutating anything.

A successful merge is atomic: the retired base pages are released and stop being charged, the huge page is charged at its own size, and the backend replaces the base residency with the huge page in one step, so no duplicate residency survives. Any pending migration move that references a retired member is blocked, so an older plan cannot touch a replaced page. The huge page is a fresh page generation and is recorded in a promotion group (`groups` returns them) with its original members.

`demote` (body `{"group_id"}`) splits a live group back into its recorded base pages. The restored pages receive fresh generations, so neither the retired base identities nor the old huge incarnation can be matched by a stale plan. A pinned huge page is refused rather than silently split. A demotion that would exceed base capacity leaves the huge page resident and the group usable.

Checkpoint files contain the topology, ledger envelope (including promotion groups), backend observation and prior move receipts under one checksum. `reopen` refuses a truncated or modified checkpoint.
