# tiny-conductor

Tiny, single-process models of the four mechanisms at the heart of Netflix's ["Conductor: The Next Chapter"](https://netflixtechblog.com/netflix-conductor-the-next-chapter-41ad21067649) (Netflix TechBlog, Aug 2026, by Aravindan Ramkumar on behalf of the Conductor team) — in stdlib Python, with the post's own race condition as a test.

**Built with AI coding agents (Claude Code), disclosed up front.** Workflow: [SPEC.md](SPEC.md) written first from the post, the held-out scenarios in [tests/](tests/) written from the spec, implementation last, judged against them. First-run results, unedited: [RESULTS.md](RESULTS.md). I'm Anas — I build workflow automations (n8n) and test them against scenarios the build never saw; same method, bigger subject here. Other samples: [n8n-lead-workflows](https://github.com/anasahmds1304/n8n-lead-workflows) (141 held-out cases, failures published), [tiny-effective-agents](https://github.com/anasahmds1304/tiny-effective-agents).

**Scope honesty:** these model the *invariants*, not the scale. Cassandra partitions become dicts, Timestone becomes a queue class, and 420M monthly executions become 26 unit scenarios. The reconciliation rule, the exclusivity rule, and the scheduling rules are the point.

## The four mechanisms

| Post mechanism | File | The invariant the tiny version keeps |
|---|---|---|
| Partitioned task model | [`tinyconductor/store.py`](tinyconductor/store.py) | pending + terminal partitions, reconciled on read: **a terminal state always wins over a non-terminal one**, same-kind writes are last-write-wins. The post's exact race — a network-reordered `IN_PROGRESS` heartbeat landing *after* `COMPLETED` — is scenario #1, and it loses on read, no locks. |
| Async evaluation on an exclusive queue | [`tinyconductor/equeue.py`](tinyconductor/equeue.py) + [`engine.py`](tinyconductor/engine.py) | updates never evaluate inline; they offer the workflow onto an exclusive queue. Only one evaluation per workflow can ever be in flight (a guard raises if violated), duplicate triggers collapse into one evaluation, other workflows are never blocked. |
| Run Strategies | [`tinyconductor/strategies.py`](tinyconductor/strategies.py) | `Parallel`, and `Sequential` = at most one run per sequence key, queued runs auto-start in request order. Also implements one item from the post's **What's next wish-list**: *running N at a time per key* (`PerKeyLimit(n)`, of which Sequential is the n=1 case). |
| Dynamic thread allocation | [`tinyconductor/allocator.py`](tinyconductor/allocator.py) | every queue keeps a starvation floor, the floating pool follows real-time queue depth proportionally, and a multiplier ceiling caps per-cycle growth so spikes ramp in controlled steps. Deterministic. |

## Run it

```bash
python -m unittest discover -s tests -v
```

No dependencies. 26 held-out scenarios; every contract line in [SPEC.md](SPEC.md) has at least one, and the unhappy paths (the late heartbeat, the double lease, the starved queue, the uncapped spike) are the ones that matter.

## Results

First run: **26/26 passed** — recorded unedited in [RESULTS.md](RESULTS.md). Had any failed, it would be published there; my n8n repo keeps an open defect pinned at the top of its results for exactly that reason.

## License

MIT
