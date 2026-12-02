"""M2 — Exclusive queue: the Timestone property the async evaluator relies on.

"Because the queue is exclusive, only one worker ever evaluates a given
workflow at a time, so the lock contention simply goes away."

Keys are leased, not popped: a leased key cannot be handed out again until
released, and offers that arrive during a lease are remembered so the key
becomes available again afterwards. Duplicate offers collapse — one pending
evaluation absorbs any number of triggers.
"""
from __future__ import annotations

from typing import List, Optional, Set


class ExclusiveQueue:
    def __init__(self) -> None:
        self._order: List[str] = []       # FIFO of first-offer, keys awaiting lease
        self._queued: Set[str] = set()
        self._leased: Set[str] = set()
        self._reoffered: Set[str] = set() # offered while leased

    def offer(self, key: str) -> None:
        if key in self._leased:
            self._reoffered.add(key)
            return
        if key in self._queued:
            return                        # collapse duplicate offers
        self._queued.add(key)
        self._order.append(key)

    def lease(self) -> Optional[str]:
        """Hand out the oldest key that is not currently leased."""
        for i, key in enumerate(self._order):
            if key not in self._leased:
                del self._order[i]
                self._queued.discard(key)
                self._leased.add(key)
                return key
        return None

    def release(self, key: str) -> None:
        if key not in self._leased:
            raise ValueError(f"release of key not leased: {key!r}")
        self._leased.remove(key)
        if key in self._reoffered:
            self._reoffered.remove(key)
            self.offer(key)

    def leased(self, key: str) -> bool:
        return key in self._leased

    def __len__(self) -> int:
        return len(self._order)
