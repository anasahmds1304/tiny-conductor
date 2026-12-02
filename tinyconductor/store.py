"""M1 — Partitioned task store with terminal-wins reconciliation.

The post's 4.0 data model splits task state across a pending partition and a
terminal partition, then reconciles on read instead of locking on write:
"a terminal state always wins over a non-terminal one, and between two writes
of the same kind ordinary last-write-wins applies."

Cassandra partitions become two dicts here; the reconciliation rule is the point.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Optional

TERMINAL_STATES = frozenset({"COMPLETED", "FAILED", "TIMED_OUT"})
PENDING_STATES = frozenset({"SCHEDULED", "IN_PROGRESS"})


@dataclass(frozen=True)
class TaskRecord:
    task_id: str
    state: str
    ts: float
    terminal: bool


class TaskStore:
    def __init__(self) -> None:
        self._pending: Dict[str, TaskRecord] = {}
        self._terminal: Dict[str, TaskRecord] = {}

    def write_pending(self, task_id: str, state: str, ts: float) -> None:
        if state not in PENDING_STATES:
            raise ValueError(f"{state!r} is not a pending state {sorted(PENDING_STATES)}")
        rec = TaskRecord(task_id, state, ts, terminal=False)
        cur = self._pending.get(task_id)
        if cur is None or ts >= cur.ts:          # same-kind: last write wins
            self._pending[task_id] = rec

    def write_terminal(self, task_id: str, state: str, ts: float) -> None:
        if state not in TERMINAL_STATES:
            raise ValueError(f"{state!r} is not a terminal state {sorted(TERMINAL_STATES)}")
        rec = TaskRecord(task_id, state, ts, terminal=True)
        cur = self._terminal.get(task_id)
        if cur is None or ts >= cur.ts:          # same-kind: last write wins
            self._terminal[task_id] = rec

    def read(self, task_id: str) -> Optional[TaskRecord]:
        """Reconcile on read: terminal beats pending regardless of timestamps."""
        term = self._terminal.get(task_id)
        if term is not None:
            return term
        return self._pending.get(task_id)
