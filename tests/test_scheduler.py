"""Unit tests for the scheduling data structures. No database or sidecar needed:

    python -m unittest discover tests
"""

import unittest

from service.scheduler import DelayQueue, Debouncer, FairScheduler


def drain(sched: FairScheduler, limit: int = 1_000_000) -> list:
    out = []
    while (picked := sched.pop()) is not None and len(out) < limit:
        out.append(picked)
    return out


class FairSchedulerTest(unittest.TestCase):
    def test_live_event_jumps_a_huge_backfill(self):
        sched = FairScheduler(bulk_share_every=4)
        for i in range(20_000):
            sched.push(("heavy", "gdrive"), ("item", "heavy", "gdrive", i))
        for _ in range(500):  # the backfill is well under way
            sched.pop()
        sched.push(("heavy", "gmail"), ("item", "heavy", "gmail", "live"))
        served_within = next(i for i, (lane, _) in enumerate(drain(sched), 1) if lane == ("heavy", "gmail"))
        self.assertLessEqual(served_within, 2)

    def test_bulk_lanes_never_starve_under_a_flood_of_new_lanes(self):
        sched = FairScheduler(bulk_share_every=4)
        for i in range(100):
            sched.push("bulk", ("bulk", i))
        sched.pop()  # the bulk lane has had its sparse turn and is now on the bulk list
        bulk_served = 0
        for i in range(400):
            sched.push(("live", i), ("live", i))  # a brand-new lane every step
            lane, _ = sched.pop()
            bulk_served += lane == "bulk"
        self.assertGreaterEqual(bulk_served, 400 // 4 - 1)

    def test_backlogged_lanes_share_round_robin(self):
        sched = FairScheduler()
        for lane in "abc":
            for i in range(10):
                sched.push(lane, (lane, i))
        first_twelve = [lane for lane, _ in drain(sched, 12)]
        for lane in "abc":
            self.assertEqual(first_twelve.count(lane), 4)

    def test_duplicate_keys_are_queued_once(self):
        sched = FairScheduler()
        self.assertTrue(sched.push("a", "k"))
        self.assertFalse(sched.push("a", "k"))
        self.assertEqual(len(drain(sched)), 1)
        self.assertTrue(sched.push("a", "k"))  # can be queued again once taken

    def test_fifo_within_a_lane(self):
        sched = FairScheduler()
        for i in range(5):
            sched.push("a", i)
        self.assertEqual([k for _, k in drain(sched)], list(range(5)))


class DebouncerTest(unittest.TestCase):
    def test_burst_fires_once_after_quiet(self):
        d = Debouncer(quiet_s=0.3, max_wait_s=2.0)
        for t in (0.0, 0.1, 0.2):
            d.touch("topic", t)
        self.assertEqual(d.due(0.45), [])
        self.assertEqual(d.due(0.5), ["topic"])
        self.assertEqual(d.due(10.0), [])

    def test_constant_churn_is_capped_by_max_wait(self):
        d = Debouncer(quiet_s=0.3, max_wait_s=2.0)
        fired_at = None
        t = 0.0
        while fired_at is None and t < 5.0:
            d.touch("topic", t)
            t += 0.1
            if d.due(t):
                fired_at = t
        self.assertIsNotNone(fired_at)
        self.assertLessEqual(fired_at, 2.0 + 1e-9)

    def test_immediate(self):
        d = Debouncer(quiet_s=0.3, max_wait_s=2.0)
        d.touch("topic", 5.0, immediate=True)
        self.assertEqual(d.due(5.0), ["topic"])


class DelayQueueTest(unittest.TestCase):
    def test_releases_in_time_order_and_dedupes(self):
        q = DelayQueue()
        q.push(2.0, "lane", "b")
        q.push(1.0, "lane", "a")
        q.push(1.5, "lane", "a")  # already waiting: ignored
        self.assertEqual(q.due(1.0), [("lane", "a")])
        self.assertEqual(q.due(3.0), [("lane", "b")])


if __name__ == "__main__":
    unittest.main()
