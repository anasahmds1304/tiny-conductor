"""M4 — Dynamic thread allocation by real-time queue depth.

The post: every queue keeps a minimum floor so nothing starves; the floating
pool is split in proportion to each queue's share of total load; and a
multiplier ceiling caps per-cycle growth so a spike ramps in controlled steps
instead of bombarding downstream services.
"""
from __future__ import annotations

from typing import Dict, Optional


def allocate(
    depths: Dict[str, int],
    total: int,
    floor: int = 1,
    ramp: float = 2.0,
    prev: Optional[Dict[str, int]] = None,
) -> Dict[str, int]:
    queues = list(depths)
    if not queues:
        return {}
    if total < floor * len(queues):
        raise ValueError(f"total={total} cannot give every queue the floor of {floor}")
    prev = prev or {}

    # Start everyone at the floor.
    alloc = {q: floor for q in queues}
    floating = total - floor * len(queues)

    # Per-queue cap this cycle: ramp * previous allocation (prev defaults to floor).
    cap = {q: max(floor, int(ramp * prev.get(q, floor))) for q in queues}

    # Distribute the floating pool proportionally to depth among queues that
    # still have demand and headroom; iterate so threads denied by a cap flow
    # to the other eligible queues (largest-remainder, deterministic by name).
    while floating > 0:
        eligible = [q for q in queues if depths[q] > 0 and alloc[q] < cap[q]]
        if not eligible:
            break
        depth_sum = sum(depths[q] for q in eligible)
        shares = []
        for q in eligible:
            exact = floating * depths[q] / depth_sum
            headroom = cap[q] - alloc[q]
            shares.append((q, min(int(exact), headroom), exact - int(exact)))
        granted = 0
        for q, whole, _frac in shares:
            alloc[q] += whole
            granted += whole
        floating -= granted
        if granted == 0:
            # Hand out remaining threads one by one by largest remainder,
            # deterministic tie-break on queue name.
            for q, _w, _f in sorted(shares, key=lambda s: (-s[2], s[0])):
                if floating == 0:
                    break
                if alloc[q] < cap[q]:
                    alloc[q] += 1
                    floating -= 1
            break

    assert sum(alloc.values()) <= total
    return alloc
