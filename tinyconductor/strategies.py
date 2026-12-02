"""M3 — Run strategies: declared control over workflow concurrency.

The post ships Parallel (no restriction) and Sequential ("at most one workflow
at a time per sequence key, with subsequent requests enqueued and started
automatically, in order, as each running workflow finishes").

The post's "What's next" wish-list names "running N at a time per key" — so
the general mechanism here is PerKeyLimit(n), and Sequential is PerKeyLimit(1).
"""
from __future__ import annotations

from collections import defaultdict, deque
from typing import Deque, Dict, List, Set


class Parallel:
    """The default: no restrictions, exactly as workflows always behaved."""

    def request(self, run_id: str, key: str) -> str:
        return "running"

    def finish(self, run_id: str) -> List[str]:
        return []


class PerKeyLimit:
    """At most `n` running executions per sequence key; different keys are
    independent. Queued requests auto-start in request order as runs finish."""

    def __init__(self, n: int) -> None:
        if n < 1:
            raise ValueError("n must be >= 1")
        self.n = n
        self._running: Dict[str, Set[str]] = defaultdict(set)
        self._waiting: Dict[str, Deque[str]] = defaultdict(deque)
        self._key_of: Dict[str, str] = {}

    def request(self, run_id: str, key: str) -> str:
        if run_id in self._key_of:
            raise ValueError(f"duplicate run_id {run_id!r}")
        self._key_of[run_id] = key
        if len(self._running[key]) < self.n:
            self._running[key].add(run_id)
            return "running"
        self._waiting[key].append(run_id)
        return "queued"

    def finish(self, run_id: str) -> List[str]:
        key = self._key_of.pop(run_id, None)
        if key is None or run_id not in self._running[key]:
            raise ValueError(f"finish of run not running: {run_id!r}")
        self._running[key].remove(run_id)
        started: List[str] = []
        while self._waiting[key] and len(self._running[key]) < self.n:
            nxt = self._waiting[key].popleft()
            self._running[key].add(nxt)
            started.append(nxt)
        return started

    def running(self, key: str) -> Set[str]:
        return set(self._running[key])


def Sequential() -> PerKeyLimit:
    """The post's Sequential strategy: one at a time per sequence key."""
    return PerKeyLimit(1)
