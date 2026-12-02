# JSONL protocol

Each input line is a JSON object with `id` and `op`. The matching output carries the same `id`, `ok`, and either `result` or `error`. A failed operation does not terminate the stream.

Core operations are `load_topology`, `register_process`, `allocate`, `set_hotness`, `set_pinned`, `plan_migration`, `run_migration`, `rebind`, `verify`, `inspect`, `checkpoint`, and `reopen`. Administrative synthetic-backend operations used for deterministic validation are `inject_move_failure`, `relocate_external`, and `set_node_online`.

`allocate` is idempotent by `allocation.request_id`. Migration execution is idempotent by the stored batch item. `run_migration.max_moves` creates an explicit stable chunk boundary; failures remain retryable unless a page generation, pin, target or policy change makes the item blocked. `rebind` reports pinned stranded bytes instead of discarding them.

Checkpoint files contain the topology, ledger envelope, backend observation and prior move receipts under one checksum. `reopen` refuses a truncated or modified checkpoint.

## Cross-process page swap (`swap_pages`)

When two nodes are full and two processes each hold a page that belongs near the other node's CPUs, `swap_pages` exchanges the two pages' residencies without free capacity on either endpoint. The request is idempotent by `swap_id` and accepts either a nested `swap` object or flat envelope fields; page references are structured `{process_id,mapping_id,index,generation}` objects or canonical `"process/mapping/index@generation"` strings. Aliases `swap`, `page_swap`, `exchange_pages`, `exchange`, `swap_page`, `swap_pair` and the `a`/`b`, `page1`/`page2`, `first`/`second`, `left`/`right`, `first_page`/`second_page`, `pages:[…,…]`, `pair:{…}` spellings are accepted.

```json
{"id":"7","op":"swap_pages","swap":{
  "swap_id":"swap-1",
  "page_a":{"process_id":"alpha","mapping_id":"alpha-heap","index":0,"generation":1},
  "page_b":{"process_id":"beta","mapping_id":"beta-heap","index":0,"generation":1}}}
```

Validation rejects the exchange unless: both pages exist at their recorded generations; neither page is pinned; both pages have the same shape (`kind` and byte size); both endpoint nodes are online; each owner's current `allowed_nodes` contains the destination its page will occupy after the exchange (page A ends on B's original node and vice versa); and the single temporary frame is available. `temp_node` may name a distinct online node with room for one page of the shape, or `-1` for the controller-managed staging frame used when no spare topology node exists. When omitted the engine picks the best non-endpoint node with capacity, falling back to `-1`.

The choreography uses exactly one temporary page and three stable, idempotent backend moves (`swap/<id>/1/…`, `/2/…`, `/3/…`):

1. `A: NodeA -> Temp`
2. `B: NodeB -> NodeA` (frees A's original frame)
3. `A: Temp -> NodeB` (frees the temp frame and lands A on B's original node)

The swap record persists the phase (`planned` → `staging` → `crossed` → `landed` → `committed`) and per-step status/attempt/error in the ledger, so it is included in checkpoints. The ledger flips both page nodes in one atomic `CommitSwap`; until that confirmation point every ledger residency and `charge` still describes the original page and owner, and `audit` reports no `swap-partial-commit`. A backend step failure is returned on the receipt (`committed:false`, `retriable:1`, `state` at the last durable phase) rather than as a stream-terminating error; the step stays pending and the next `swap_pages` with the same `swap_id` (or `run_swap`) resumes it using the same operation ids, replaying any backend receipt. A retry after `committed` returns the stored receipt with `replayed:true` and performs no moves, so retrying or reopening can always determine that the original exchange finished and never swaps the same pair back. A different exchange of the same pair requires a new `swap_id`.

Supporting operations: `plan_swap` (validate and persist only), `run_swap` (`{"swap_id":"…","retry_failures":true}`), `swap_status`/`get_swap` (returns the `PageSwap` record), `rollback_swap` (compensates executed steps in reverse and marks the swap `aborted`), and `audit` (JSON-safe projection of ledger invariants, including swap checks). `inspect` includes the swaps involving the requested process. `examples/swap-session.jsonl` exercises validation setup, an injected mid-swap failure, retry, per-process `verify`, checkpoint, `reopen`, and idempotent post-reopen replay; the isolated `r11verify` package (`r11verify/swap_engine_test.go`, `r11verify/service_swap_json_test.go`) covers failure at every step, checkpoint recovery in a reopened service, the landed-but-uncommitted crash window, real-temp-node selection, JSON/HTTP wire shapes, rejection cases and rollback.
