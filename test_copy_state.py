"""copy_state: the plain-data fast path behind disk snapshots.

The contract is copy.deepcopy's isolation semantics at lower cost:
mutating live state after a snapshot must never leak into the disk
copy, shared references stay shared, cycles survive, and anything
that is not plain data falls back to deepcopy.
"""

import unittest

from sdk import Machine, Op, Service, copy_state, hunt
import example_kv as kv


class CopyStateTests(unittest.TestCase):
    def test_plain_data_isolated_from_later_mutation(self):
        state = {"jobs": {"job-1": {"status": "pending", "n": 1}},
                 "queue": ["job-1"], "seen": {1, 2},
                 "pair": ("a", [1, 2])}
        copied = copy_state(state)
        self.assertEqual(copied, state)
        state["jobs"]["job-1"]["status"] = "done"
        state["jobs"]["job-2"] = {"status": "pending", "n": 2}
        state["queue"].append("job-2")
        state["seen"].add(3)
        state["pair"][1].append(3)
        self.assertEqual(copied["jobs"],
                         {"job-1": {"status": "pending", "n": 1}})
        self.assertEqual(copied["queue"], ["job-1"])
        self.assertEqual(copied["seen"], {1, 2})
        self.assertEqual(copied["pair"], ("a", [1, 2]))

    def test_shared_references_stay_shared(self):
        shared = {"n": 1}
        state = {"a": shared, "b": [shared]}
        copied = copy_state(state)
        self.assertIs(copied["a"], copied["b"][0])
        self.assertIsNot(copied["a"], shared)

    def test_cycles_survive(self):
        state = {"name": "root"}
        state["self"] = state
        state["items"] = [state]
        copied = copy_state(state)
        self.assertIs(copied["self"], copied)
        self.assertIs(copied["items"][0], copied)

    def test_atomic_tuple_reused_like_deepcopy(self):
        pair = ("job-1", 3)
        self.assertIs(copy_state({"pair": pair})["pair"], pair)

    def test_custom_object_falls_back_to_deepcopy(self):
        class Token:
            def __init__(self):
                self.history = ["created"]

        token = Token()
        copied = copy_state({"token": token, "again": token})
        self.assertIsNot(copied["token"], token)
        self.assertIs(copied["token"], copied["again"])  # aliasing
        token.history.append("mutated")
        self.assertEqual(copied["token"].history, ["created"])

    def test_subclass_falls_back_to_deepcopy(self):
        class Bag(dict):
            pass

        bag = Bag(items=[1, 2])
        copied = copy_state({"bag": bag})
        self.assertIsInstance(copied["bag"], Bag)
        bag["items"].append(3)
        self.assertEqual(copied["bag"]["items"], [1, 2])

    def test_scalars_pass_through(self):
        for value in (None, True, 3, 2.5, "job-1", b"bytes"):
            self.assertIs(copy_state(value), value)


class SnapshotIsolationTests(unittest.TestCase):
    def test_mutate_after_snapshot_does_not_leak_into_disk(self):
        # Handler mutates nested state every call; crash/restart must
        # restore the state as of the last successful handler, and
        # later mutation must not rewrite that disk copy.
        class Ledger(Service):
            def __init__(self):
                self.entries = []

            def add(self, ctx, item):
                self.entries.append({"item": item, "tags": [item]})
                return len(self.entries)

        workload = [Op("add", args=(f"item-{i}",), at_ms=i * 10)
                    for i in range(30)]
        for seed in range(20):
            result = Machine(Ledger, nodes=3, seed=seed).run(workload)
            self.assertTrue(result.ok, result.problems)
            for replica in result.replicas:
                for entry in replica.entries:
                    self.assertEqual(entry["tags"], [entry["item"]])

    def test_custom_snapshot_result_is_copied(self):
        # A service that keeps a reference to what snapshot()
        # returned must not be able to rewrite the disk afterwards.
        class Leaky:
            def __init__(self):
                self.n = 1
                self.kept = None

            def snapshot(self):
                self.kept = {"n": self.n}
                return self.kept

            def restore(self, state):
                self.n = state["n"]

        service = Leaky()
        disk = Machine._snapshot(service)
        service.kept["n"] = 999  # try to rewrite history
        service.n = 2
        self.assertEqual(disk, {"n": 1})

    def test_restore_does_not_alias_disk(self):
        class Counter(Service):
            def __init__(self):
                self.history = []

        service = Counter()
        disk = {"history": ["a"]}
        Machine._restore(service, disk)
        service.history.append("b")
        self.assertEqual(disk, {"history": ["a"]})
        again = Counter()
        Machine._restore(again, disk)
        self.assertEqual(again.history, ["a"])


class HuntUnchangedTests(unittest.TestCase):
    def test_kv_buggy_hunt_unchanged(self):
        # Pinned from the pre-optimization run (budget 100,
        # hunt_seed 0): the snapshot copy change must not move
        # hunt results at all.
        result = hunt(kv.BuggyKV, kv.workload(), [kv.no_stale_reads],
                      budget=100, hunt_seed=0)
        self.assertEqual(result.failure_count, 95)
        self.assertEqual(result.corpus_size, 30)
        self.assertEqual(result.failures[0]["trace_hash"],
                         "0ca0d6c2ebc4feef")


if __name__ == "__main__":
    unittest.main()
