# JSONL protocol

Each input line is a JSON object with `id` and `op`. The matching output carries the same `id`, `ok`, and either `result` or `error`. A failed operation does not terminate the stream.

Core operations are `load_topology`, `register_process`, `quote`, `fulfill_quote`, `release_quote`, `allocate`, `set_hotness`, `set_pinned`, `plan_migration`, `run_migration`, `rebind`, `verify`, `inspect`, `audit`, `advance_time`, `checkpoint`, and `reopen`. Administrative synthetic-backend operations used for deterministic validation are `inject_move_failure`, `relocate_external`, and `set_node_online`.

## Capacity quotes

A quote lets the scheduler confirm that a node can set aside `bytes` of one page kind (`base` or `huge`) before the process formally allocates. The two-phase flow is:

1. `quote` ranks the eligible nodes and, on the chosen node, creates an `offered` quote that immediately holds capacity under an absolute deadline (`expires_at`, default now + 60s, overridable with `ttl_seconds`).
2. `fulfill_quote` materializes the pages for a mapping against the quote exactly once, converting the held capacity into real page charges.

Capacity lifecycle rules:

- An `offered` quote pins its node/page-kind bytes. Other allocations cannot borrow them; `usage.reserved` and the audit `reserved` column include them.
- A quote is fulfilled at most once. A repeated `fulfill_quote` replays the stored receipt (idempotent) and never creates a second set of pages; the ledger rejects any second commit directly.
- After the deadline the quote becomes `expired`: its capacity is reusable (`reserved` drops to zero) but the quote id is retained and can never be fulfilled or re-created. Issue a fresh quote id instead.
- `release_quote` cancels an `offered` quote early, freeing its capacity; releasing a terminal quote is a safe no-op.
- Quote ids are permanent identities. Re-sending `quote` for an open id replays the stored offer; re-sending it for an expired, released or fulfilled id returns an error.
- `allocate` is the one-shot form: it performs the same quote → fulfill sequence internally and stays idempotent by `allocation.request_id`.

`advance_time` moves the deterministic ledger clock by `advance_seconds` and sweeps any quotes whose deadline has passed. It exists so expiry can be validated without real sleeps; production callers can leave the clock alone.

## Auditing

`audit` returns, for every node/page-kind, a `capacity` row separating `used` (committed pages), `reserved` (held by open quotes), `held` (= used + reserved) and `free` (genuinely unclaimed capacity = capacity - held). The `quotes` list reports each quote's stored `state`, its `effective_state` (which folds deadline-based expiry), and whether it `holds_capacity`. Expired quote ids are also listed in `expired_quotes`.

`allocate` is idempotent by `allocation.request_id`. Migration execution is idempotent by the stored batch item. `run_migration.max_moves` creates an explicit stable chunk boundary; failures remain retryable unless a page generation, pin, target or policy change makes the item blocked. `rebind` reports pinned stranded bytes instead of discarding them.

Checkpoint files contain the topology, ledger envelope (including the ledger clock, every quote in its lifecycle state, and committed results), backend observation and prior move receipts under one checksum. `reopen` restores the original clock and quote deadlines and refuses a truncated or modified checkpoint.

