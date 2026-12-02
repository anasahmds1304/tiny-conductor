"""Held-out scenarios, written from SPEC.md before the implementation ran.

Assertions only on observable results. Run: python -m unittest discover -s tests
"""
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from tinyconductor import (  # noqa: E402
    Engine, ExclusiveQueue, Parallel, PerKeyLimit, Sequential,
    TaskStore, Workflow, allocate,
)


# -------------------------------------------------- M1: partitioned task store
class StoreScenarios(unittest.TestCase):
    def test_the_posts_race_late_heartbeat_loses_to_completed(self):
        """COMPLETED written, then a network-reordered IN_PROGRESS arrives with
        a LATER timestamp. The read must still say COMPLETED."""
        s = TaskStore()
        s.write_pending("t1", "IN_PROGRESS", ts=1.0)
        s.write_terminal("t1", "COMPLETED", ts=2.0)
        s.write_pending("t1", "IN_PROGRESS", ts=3.0)   # the stray late update
        rec = s.read("t1")
        self.assertEqual(rec.state, "COMPLETED")
        self.assertTrue(rec.terminal)

    def test_same_kind_last_write_wins_pending(self):
        s = TaskStore()
        s.write_pending("t1", "SCHEDULED", ts=1.0)
        s.write_pending("t1", "IN_PROGRESS", ts=2.0)
        self.assertEqual(s.read("t1").state, "IN_PROGRESS")

    def test_same_kind_last_write_wins_terminal(self):
        s = TaskStore()
        s.write_terminal("t1", "FAILED", ts=1.0)
        s.write_terminal("t1", "COMPLETED", ts=2.0)
        self.assertEqual(s.read("t1").state, "COMPLETED")

    def test_out_of_order_same_kind_keeps_newer(self):
        s = TaskStore()
        s.write_pending("t1", "IN_PROGRESS", ts=5.0)
        s.write_pending("t1", "SCHEDULED", ts=1.0)     # old write arrives late
        self.assertEqual(s.read("t1").state, "IN_PROGRESS")

    def test_wrong_partition_writes_rejected(self):
        s = TaskStore()
        with self.assertRaises(ValueError):
            s.write_pending("t1", "COMPLETED", ts=1.0)
        with self.assertRaises(ValueError):
            s.write_terminal("t1", "IN_PROGRESS", ts=1.0)

    def test_unknown_task_reads_none(self):
        self.assertIsNone(TaskStore().read("nope"))


# -------------------------------------------------- M2: exclusive queue
class ExclusiveQueueScenarios(unittest.TestCase):
    def test_fifo_lease_and_duplicate_offers_collapse(self):
        q = ExclusiveQueue()
        q.offer("a"); q.offer("b"); q.offer("a"); q.offer("a")
        self.assertEqual(q.lease(), "a")
        self.assertEqual(q.lease(), "b")
        self.assertIsNone(q.lease())      # the duplicate "a" offers collapsed

    def test_leased_key_cannot_be_leased_again(self):
        q = ExclusiveQueue()
        q.offer("a")
        self.assertEqual(q.lease(), "a")
        q.offer("a")                       # trigger arrives mid-evaluation
        self.assertIsNone(q.lease())       # not available while leased
        q.release("a")
        self.assertEqual(q.lease(), "a")   # re-offer survives the lease

    def test_lease_skips_leased_key_but_serves_others(self):
        q = ExclusiveQueue()
        q.offer("a"); self.assertEqual(q.lease(), "a")
        q.offer("a"); q.offer("b")
        self.assertEqual(q.lease(), "b")   # other workflows aren't blocked

    def test_release_without_lease_raises(self):
        with self.assertRaises(ValueError):
            ExclusiveQueue().release("ghost")


# -------------------------------------------------- M2: async evaluation
class EngineScenarios(unittest.TestCase):
    def test_update_never_evaluates_inline(self):
        e = Engine(TaskStore())
        e.register(Workflow("wf1", ["t1"]))
        e.submit_update("wf1")
        self.assertEqual(e.evaluations, [])          # nothing ran yet
        e.drain()
        self.assertEqual(e.evaluations, ["wf1"])     # ran only on drain

    def test_one_step_per_evaluation_until_complete(self):
        store = TaskStore()
        e = Engine(store)
        e.register(Workflow("wf1", ["t1", "t2"]))
        e.submit_update("wf1"); e.drain()
        self.assertEqual(e.workflows["wf1"].scheduled, ["t1"])
        store.write_terminal("t1", "COMPLETED", ts=1.0)
        e.submit_update("wf1"); e.drain()
        self.assertEqual(e.workflows["wf1"].scheduled, ["t1", "t2"])
        store.write_terminal("t2", "COMPLETED", ts=2.0)
        e.submit_update("wf1"); e.drain()
        self.assertEqual(e.workflows["wf1"].status, "COMPLETED")

    def test_exclusivity_guard_raises_on_reentry(self):
        e = Engine(TaskStore())
        e.register(Workflow("wf1", ["t1"]))
        e.register(Workflow("wf2", ["t2"]))
        e._in_eval = "wf1"                 # simulate an evaluation in flight
        e.queue.offer("wf2")
        with self.assertRaises(RuntimeError):
            e.drain()

    def test_concurrent_updates_to_same_workflow_collapse_to_one_evaluation(self):
        e = Engine(TaskStore())
        e.register(Workflow("wf1", ["t1"]))
        for _ in range(5):
            e.submit_update("wf1")         # burst of triggers
        e.drain()
        self.assertEqual(e.evaluations, ["wf1"])     # one evaluation absorbed all

    def test_unknown_workflow_update_raises(self):
        with self.assertRaises(KeyError):
            Engine(TaskStore()).submit_update("ghost")


# -------------------------------------------------- M3: run strategies
class StrategyScenarios(unittest.TestCase):
    def test_sequential_serializes_per_key_and_autostarts_in_order(self):
        s = Sequential()
        self.assertEqual(s.request("r1", "movie-42"), "running")
        self.assertEqual(s.request("r2", "movie-42"), "queued")
        self.assertEqual(s.request("r3", "movie-42"), "queued")
        self.assertEqual(s.finish("r1"), ["r2"])     # in request order
        self.assertEqual(s.finish("r2"), ["r3"])
        self.assertEqual(s.finish("r3"), [])

    def test_different_keys_run_in_parallel(self):
        s = Sequential()
        self.assertEqual(s.request("r1", "movie-42"), "running")
        self.assertEqual(s.request("r2", "movie-99"), "running")

    def test_per_key_limit_n2_wishlist_item(self):
        s = PerKeyLimit(2)
        self.assertEqual(s.request("r1", "k"), "running")
        self.assertEqual(s.request("r2", "k"), "running")
        self.assertEqual(s.request("r3", "k"), "queued")
        self.assertEqual(len(s.running("k")), 2)     # never more than n
        self.assertEqual(s.finish("r1"), ["r3"])

    def test_parallel_never_queues(self):
        p = Parallel()
        self.assertEqual(p.request("r1", "k"), "running")
        self.assertEqual(p.request("r2", "k"), "running")
        self.assertEqual(p.finish("r1"), [])

    def test_strategy_rejects_bad_usage(self):
        s = Sequential()
        s.request("r1", "k")
        with self.assertRaises(ValueError):
            s.request("r1", "k")           # duplicate run id
        with self.assertRaises(ValueError):
            s.finish("never-ran")
        with self.assertRaises(ValueError):
            PerKeyLimit(0)


# -------------------------------------------------- M4: dynamic allocation
class AllocatorScenarios(unittest.TestCase):
    def test_every_queue_keeps_the_floor_even_when_idle(self):
        alloc = allocate({"busy": 100, "idle": 0}, total=10, floor=1, ramp=100)
        self.assertEqual(alloc["idle"], 1)
        self.assertGreater(alloc["busy"], 1)
        self.assertLessEqual(sum(alloc.values()), 10)

    def test_floating_pool_follows_depth_proportionally(self):
        alloc = allocate({"a": 30, "b": 10}, total=10, floor=1, ramp=100)
        self.assertGreater(alloc["a"], alloc["b"])

    def test_ramp_ceiling_caps_growth_per_cycle(self):
        prev = {"a": 2, "b": 2}
        alloc = allocate({"a": 1000, "b": 1}, total=20, floor=1, ramp=2.0, prev=prev)
        self.assertLessEqual(alloc["a"], 4)          # 2.0 * prev 2
        self.assertLessEqual(sum(alloc.values()), 20)

    def test_denied_threads_flow_to_other_eligible_queues(self):
        prev = {"a": 1, "b": 1}
        alloc = allocate({"a": 1000, "b": 100}, total=12, floor=1, ramp=2.0, prev=prev)
        self.assertLessEqual(alloc["a"], 2)          # capped hard
        self.assertGreaterEqual(alloc["b"], 2)       # picked up spillover (to its own cap)

    def test_total_below_floor_times_queues_is_config_error(self):
        with self.assertRaises(ValueError):
            allocate({"a": 1, "b": 1, "c": 1}, total=2, floor=1)

    def test_deterministic_for_equal_inputs(self):
        d = {"a": 10, "b": 10, "c": 10}
        self.assertEqual(allocate(d, total=9, floor=1, ramp=100),
                         allocate(d, total=9, floor=1, ramp=100))


if __name__ == "__main__":
    unittest.main()
