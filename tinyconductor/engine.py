"""M2 (second half) — async workflow evaluation, composed from the store and
the exclusive queue.

The post: "Updates no longer evaluate inline. Instead they enqueue the
workflow onto a Timestone exclusive queue, and a central asynchronous
evaluator processes each workflow's pending work in order."

A workflow here is deliberately tiny: an ordered list of task ids. Evaluation
reads reconciled task state and schedules the first task that has no record
yet; a workflow whose every task is terminal is complete. The invariants the
tests care about: updates never evaluate inline, and evaluation of one
workflow can never be entered twice concurrently.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional

from .equeue import ExclusiveQueue
from .store import TERMINAL_STATES, TaskStore


@dataclass
class Workflow:
    workflow_id: str
    task_ids: List[str]
    status: str = "RUNNING"            # RUNNING | COMPLETED
    scheduled: List[str] = field(default_factory=list)  # scheduling decisions, in order


class Engine:
    def __init__(self, store: TaskStore) -> None:
        self.store = store
        self.queue = ExclusiveQueue()
        self.workflows: Dict[str, Workflow] = {}
        self.evaluations: List[str] = []   # order workflows were evaluated in
        self._in_eval: Optional[str] = None

    def register(self, wf: Workflow) -> None:
        self.workflows[wf.workflow_id] = wf

    # -- updates: record + offer, never evaluate inline ----------------------
    def submit_update(self, workflow_id: str) -> None:
        if workflow_id not in self.workflows:
            raise KeyError(workflow_id)
        self.queue.offer(workflow_id)

    # -- the central async evaluator -----------------------------------------
    def drain(self, on_schedule: Optional[Callable[[str, str], None]] = None) -> None:
        """Lease keys FIFO and evaluate until the queue is empty."""
        while True:
            key = self.queue.lease()
            if key is None:
                break
            try:
                self._evaluate(key, on_schedule)
            finally:
                self.queue.release(key)

    def _evaluate(self, workflow_id: str, on_schedule) -> None:
        if self._in_eval is not None:
            raise RuntimeError(
                f"evaluation of {self._in_eval!r} re-entered by {workflow_id!r}: "
                "exclusivity violated")
        self._in_eval = workflow_id
        try:
            self.evaluations.append(workflow_id)
            wf = self.workflows[workflow_id]
            for task_id in wf.task_ids:
                rec = self.store.read(task_id)
                if rec is None:
                    wf.scheduled.append(task_id)
                    self.store.write_pending(task_id, "SCHEDULED", ts=0.0)
                    if on_schedule:
                        on_schedule(workflow_id, task_id)
                    return                       # one step per evaluation
                if rec.state not in TERMINAL_STATES:
                    return                       # waiting on an in-flight task
            wf.status = "COMPLETED"
        finally:
            self._in_eval = None
