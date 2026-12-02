# JSONL protocol

Each input line is a JSON object with `id` and `op`. The matching output carries the same `id`, `ok`, and either `result` or `error`. A failed operation does not terminate the stream.

Core operations are `load_topology`, `register_process`, `allocate`, `set_hotness`, `set_pinned`, `plan_migration`, `run_migration`, `rebind`, `verify`, `inspect`, `checkpoint`, and `reopen`. Administrative synthetic-backend operations used for deterministic validation are `inject_move_failure`, `relocate_external`, and `set_node_online`.

`allocate` is idempotent by `allocation.request_id`. Migration execution is idempotent by the stored batch item. `run_migration.max_moves` creates an explicit stable chunk boundary; failures remain retryable unless a page generation, pin, target or policy change makes the item blocked. `rebind` reports pinned stranded bytes instead of discarding them.

Checkpoint files contain the topology, ledger envelope, backend observation and prior move receipts under one checksum. `reopen` refuses a truncated or modified checkpoint.

## Placement policies

`allocate` ranks the process's allowed nodes (intersected with `allocation.preferred_nodes`) for the request's page kind (`base` or `huge`). In addition to the legacy process `preferred_tiers` ranking, a placement `Policy` can be supplied three ways, in precedence order:

1. Inline: `allocation.policy` (a policy object).
2. By name: `allocation.policy_name`, looked up in the installed policy set.
3. The process's `policy_name` field in `register_process`, then the policy set's `process_bindings[process_id]`, then its `default`.

The `set_policy` op (aliases `load_policy`, `put_policy`) installs a `policy_set` envelope (`{"default": name, "policies": {name: policy}, "process_bindings": {process: name}}`; the envelope key `policies` is also accepted as the set). The catalog is included in checkpoints and restored by `reopen`.

A policy object has:

- `name` (required when installed in a set; an inline policy without one is named `request`).
- `tiers`: rules `{"tier": "dram", "mode": "required"|"preferred", "weight": n}`. A `required` rule is a hard constraint: the node's tier must match at least one required tier rule. A `preferred` rule adds `weight` penalty to every node whose tier differs.
- `distance`: `{"maximum": n, "mode": "required"|"preferred", "weight": n}`. Access distance is the worst (maximum) distance from any of the process's CPU-local nodes (falling back to its allowed nodes). `required` rejects nodes above `maximum`; `preferred` keeps them eligible and adds `(worst - maximum) * weight` penalty. `maximum` must be at least the local distance 10.
- `min_free`: per page kind (`"base"`/`"huge"`) minimum free bytes that must remain after the allocation; checked as `free >= bytes + min_free[kind]` and enforced atomically at reservation time by shrinking the admission cap.
- `share`: per kind `{"soft_bytes": n, "hard_bytes": n, "weight": n}` against the process's existing bytes of that kind on the candidate node plus this request. `hard_bytes` is a hard reject; exceeding `soft_bytes` adds `ceil(excess / page_size) * weight` penalty.
- `spread_nodes`: when set, an already-occupied node is penalized until the process occupies at least that many distinct nodes of the kind.

Hard constraints are unknown/offline node, insufficient bytes capacity, `minimum-free`, `hard-share`, `required-tier`, `maximum-distance` and missing distance. Every candidate is evaluated independently and the receipt's `candidates` array reports, for each node, `rejected` (the first hard reason code), `reasons` (all applicable codes in fixed evaluation order), `penalty` (sum of weighted soft violations), `free`, `distance_cost`, `tier_rank` and `score`. When no candidate passes, `allocate` returns `ok:false` with an error string summarizing every candidate (`node<id>=<codes>(...)`); the failed response also carries the explained receipt in `result.candidates` (HTTP status `409`).

Among eligible candidates the ordering is a deterministic total order: lower policy `penalty`, then the legacy stable composite `tier_rank*1e9 + distance_cost*1e6 + used_pages`, then ascending node id. Soft rules therefore only reorder candidates; hard rules only remove them.

A successful `allocate` is idempotent by `allocation.request_id`: a repeated request replays the stored receipt (`replayed:true`, original node/pages/policy) and creates no mapping, reservation or page charge. A rejected request stores no receipt, so it can be retried after the topology, capacity or policy changes.

`examples/policy-session.jsonl` exercises binding, inline base/huge policy placement, soft scoring, replay and a fully explained rejection:

```sh
go run ./cmd/numaweft < examples/policy-session.jsonl
```
