# Spec — tiny versions of the Conductor 4.0 mechanisms

Source post: "Netflix Conductor: The Next Chapter" — https://netflixtechblog.com/netflix-conductor-the-next-chapter-41ad21067649 (Netflix TechBlog, Aug 21 2026, by Aravindan Ramkumar on behalf of the Conductor team).

Process: this spec was written first, from the post. The tests in `tests/` are written from this spec. The implementation in `tinyconductor/` is written last and judged against them. First-run results are recorded unedited in `RESULTS.md`.

Scope honesty: these are tiny, single-process models of the *mechanisms* the post describes — the reconciliation rule, the exclusivity rule, the scheduling rules — not of Conductor's scale. Cassandra partitions become dicts; Timestone becomes a queue class. The invariants are the point.

## M1 — Partitioned task store with terminal-wins reconciliation (`store.py`)

The post: task state is split across a *pending* partition (tasks in flight) and a *terminal* partition (written when a task reaches COMPLETED/FAILED/etc). On read, both are reconciled: **a terminal state always wins over a non-terminal one**, and between two writes of the same kind, ordinary last-write-wins applies. This removes locking (the LWT anti-pattern) for the race where a network-reordered `in-progress` heartbeat lands after `COMPLETED`.

Contract:
- `write_pending(task_id, state, ts)` — state must be non-terminal, else ValueError.
- `write_terminal(task_id, state, ts)` — state must be terminal, else ValueError.
- `read(task_id)` returns the reconciled `TaskRecord`:
  - terminal beats pending **regardless of timestamps** (the post's race, exactly);
  - two writes of the same kind: higher `ts` wins;
  - unknown task → None.
- Terminal states: `COMPLETED`, `FAILED`, `TIMED_OUT`. Non-terminal: `SCHEDULED`, `IN_PROGRESS`.

## M2 — Exclusive queue + async evaluation (`equeue.py`, `engine.py`)

The post: updates never evaluate a workflow inline; they enqueue the workflow id onto an exclusive queue, and an evaluator processes each workflow's pending work in order. Exclusivity: only one consumer holds a given key at a time, so two evaluations of the same workflow can never interleave.

Contract (`ExclusiveQueue`):
- `offer(key)` enqueues; duplicate offers while the key is queued collapse (one pending evaluation absorbs them, order of first-offer preserved).
- `lease()` returns a key not currently leased, in FIFO order of first offer; returns None if every queued key is leased or queue empty.
- `release(key)` ends the lease; if the key was re-offered during the lease it becomes available again.
- Leasing the same key twice without release is impossible by construction.

Contract (engine):
- `submit_update(workflow_id, event)` only records the event and offers the key — it never evaluates inline.
- `drain()` leases keys and evaluates; re-entering evaluation for an already-leased workflow raises (the test holds a lease and checks).
- Evaluation of a workflow advances it one schedulable step per pending event batch, using the store's reconciled reads.

## M3 — Run strategies (`strategies.py`)

The post: a workflow definition declares how concurrent executions are handled. `Parallel` = no restriction. `Sequential` = at most one running execution per *sequence key*; later requests are enqueued and started automatically, in order, as each finishes. Different keys run in parallel.

The post's "What's next" wish-list includes "running N at a time per key" — implemented here as the general case: `PerKeyLimit(n)`, with `Sequential = PerKeyLimit(1)`.

Contract:
- `request(run_id, key)` → `"running"` or `"queued"`.
- `finish(run_id)` → list of run_ids auto-started by this completion (in request order).
- At no point may more than `n` runs share a key in the running set; different keys never block each other.
- Parallel strategy: everything is `"running"`, `finish` starts nothing.

## M4 — Dynamic thread allocation (`allocator.py`)

The post: threads are rebalanced across task queues continuously by real-time queue depth. Every queue gets a minimum floor so nothing starves; the floating pool is split in proportion to each queue's share of total depth; a multiplier ceiling caps growth per cycle so a spike ramps in controlled steps.

Contract — `allocate(depths, total, floor, ramp, prev)` returns `{queue: threads}`:
- every queue gets at least `floor`;
- the remaining `total - floor*len(queues)` threads are distributed proportionally to depth (zero-depth queues get only the floor); largest-remainder rounding, deterministic;
- a queue's allocation may not exceed `ramp * prev[queue]` (ramp ceiling), prev defaulting to the floor; threads denied by the ceiling go to the other eligible queues;
- the sum of allocations never exceeds `total`;
- `total < floor * len(queues)` is a configuration error (ValueError).

## Held-out scenario rules
- The post's exact race is a scenario: COMPLETED written, then an `IN_PROGRESS` with a *later* timestamp arrives; the read must say COMPLETED.
- Every contract bullet above gets at least one scenario; assertions only on observable results.
