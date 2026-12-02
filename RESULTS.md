# Scenario results

Process: SPEC.md first (from the post), tests from the spec, implementation last, then this run. Unedited.

## First run — 2026-12-02, Python 3.13, Windows 11

```
Ran 26 tests in 0.001s

OK
```

**26 passed, 0 failed.**

| Mechanism | Scenarios | Result |
|---|---|---|
| M1 Partitioned store + terminal-wins reconciliation | 6 | pass |
| M2 Exclusive queue | 4 | pass |
| M2 Async evaluation engine | 5 | pass |
| M3 Run strategies (Parallel / Sequential / PerKeyLimit n) | 5 | pass |
| M4 Dynamic thread allocation | 6 | pass |

The scenario that earns its keep: `test_the_posts_race_late_heartbeat_loses_to_completed` — the exact race the post describes (a stray `IN_PROGRESS` update reordered by the network arriving after `COMPLETED`), resolved by read-time reconciliation instead of locks. If the reconciliation rule is ever weakened to plain last-write-wins, that test is the one that catches it.
