"""Behavioural tests for the group model."""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from mcast.core import Group, Peer, Policy, RepairQueue
from mcast.loopback import loopback_addresses, assert_loopback
from mcast.scenario import (churn_transmission, compare_repair_modes,
                            compare_scaling, stress_transmission)
from mcast.wire import decode, encode


class QueueTests(unittest.TestCase):
    def test_bounded_push_refuses_overflow(self):
        q = RepairQueue(capacity=2)
        self.assertTrue(q.push(1, 0, "a"))
        self.assertTrue(q.push(1, 1, "a"))
        self.assertFalse(q.push(1, 2, "a"))
        self.assertEqual(q.backlog, 2)
        self.assertEqual(q.dropped, 1)
        self.assertEqual(q.peak, 2)

    def test_serving_one_requester_keeps_others(self):
        q = RepairQueue(capacity=4)
        q.push(1, 0, "a")
        q.push(1, 1, "b")
        self.assertEqual(q.pop("b"), (1, 1, "b"))
        self.assertEqual(q.backlog, 1)
        self.assertIsNone(q.pop("b"))

    def test_departed_requester_is_purged(self):
        q = RepairQueue(capacity=4)
        q.push(1, 0, "a")
        q.push(1, 1, "b")
        self.assertEqual(q.drop_for("b"), 1)
        self.assertEqual(q.backlog, 1)

    def test_leave_releases_slots_in_other_members_queues(self):
        g = Group()
        a = Peer("a", joined_at=0)
        b = Peer("b", joined_at=0)
        q = Peer("q", joined_at=0, policy=Policy(queue_cap=1))
        for p in (a, b, q):
            g.add_peer(p)
        self.assertTrue(q.queue.push(1, 0, "b"))   # q is serving b
        g.leave("b", 2)
        self.assertEqual(q.queue.backlog, 0)        # slot freed, not wedged
        self.assertEqual(q.queue.served, 0)         # it was not "served"


class MembershipTests(unittest.TestCase):
    def test_view_tracks_join_and_leave(self):
        g = Group()
        g.add_peer(Peer("a", joined_at=0))
        g.add_peer(Peer("b", joined_at=5))
        self.assertEqual(g.view(0)["members"], ["a"])
        self.assertEqual(g.view(5)["members"], ["a", "b"])
        g.leave("a", 7)
        self.assertEqual(g.view(7)["members"], ["b"])
        self.assertEqual(g.view(8)["members"], ["b"])

    def test_reenlistment_clears_leave(self):
        g = Group()
        p = g.join("x", 0)
        g.leave("x", 4)
        self.assertFalse(p.in_group(4))
        g.join("x", 9)
        self.assertTrue(p.in_group(9))


class SnapshotIndexTests(unittest.TestCase):
    def test_index_lists_every_segment(self):
        p = Peer("pub", joined_at=0)
        snap = p.publish(tick=0, snap_id=7, n_segments=5)
        self.assertEqual(sorted(snap.index), [0, 1, 2, 3, 4])
        self.assertEqual(snap.index_view(), {"snap_id": 7, "count": 5})
        self.assertEqual(p.advertisement(7), [{"snap_id": 7, "count": 5, "held": 5}])

    def test_ring_evicts_old_snapshots(self):
        p = Peer("pub", joined_at=0, policy=Policy(snapshot_ring=2))
        for i in range(3):
            p.publish(tick=i, snap_id=i, n_segments=2)
        self.assertEqual([s.snap_id for s in p.snapshots], [1, 2])
        self.assertIsNone(p.snapshot(0))

    def test_missing_reports_only_gaps(self):
        p = Peer("pub", joined_at=0)
        snap = p.publish(tick=0, snap_id=1, n_segments=4)
        q = Peer("q", joined_at=0)
        q.snapshots.append(snap)
        q.have.update({(1, 0), (1, 2)})
        self.assertEqual(q.missing(1), [1, 3])


class ProgressTests(unittest.TestCase):
    def test_repairs_and_snapshot_downloads_are_not_progress(self):
        p = Peer("pub", joined_at=0)
        p.publish(tick=0, snap_id=1, n_segments=4)
        r = Peer("r", joined_at=0)
        r.snapshots.append(p.snapshot(1))
        self.assertEqual(r.progress(1), 0.0)          # holds nothing yet
        r.accept(1, 0, via="repair")
        r.accept(1, 1, via="snapshot")
        self.assertEqual(r.progress(1), 0.0)          # still no own pieces
        r.accept(1, 2, via="publish")
        self.assertAlmostEqual(r.progress(1), 1 / 3)  # 1 own out of 3 held

    def test_publisher_reaches_full_progress(self):
        p = Peer("pub", joined_at=0)
        p.publish(tick=0, snap_id=1, n_segments=3)
        self.assertEqual(p.progress(1), 1.0)


class ChurnScenarioTests(unittest.TestCase):
    def test_loss_plus_churn_reproduces(self):
        rep = churn_transmission("central")
        self.assertEqual(rep["completion_rate"], 1.0)   # publisher absorbs repairs
        self.assertEqual(rep["peer_rows"]["pub"]["queue_served"], 2)
        self.assertIn("newcomer", rep["complete"])
        self.assertEqual(rep["log"][0]["kind"], "deliver")

    def test_delegate_offloads_and_survives_departure(self):
        rep = churn_transmission("delegate")
        self.assertEqual(rep["completion_rate"], 1.0)
        self.assertEqual(rep["peer_rows"]["pub"]["queue_served"], 0)
        self.assertEqual(rep["peer_rows"]["c"]["queue_served"], 1)  # c took over
        # b left at tick 3, so it must not appear as an active member
        self.assertNotIn("b", rep["members"])

    def test_unrepaired_baseline_keeps_gaps(self):
        rep = churn_transmission("none")
        self.assertEqual(rep["completion_rate"], 0.5)
        self.assertIn("a", rep["incomplete"])
        self.assertTrue(all(c == "no_repair" for c in rep["drop_causes"]))

    def test_delegate_with_no_capable_member_drops(self):
        # every receiver loses the same piece: nobody can help
        rep = stress_transmission("delegate", 4, receivers=2, per_receiver_loss=8, seg=8)
        self.assertIn("no_capable_member", rep["drop_causes"])
        self.assertLess(rep["completion_rate"], 1.0)

    def test_determinism(self):
        a = churn_transmission("delegate")
        b = churn_transmission("delegate")
        self.assertEqual(a["log"], b["log"])


class ScalingTests(unittest.TestCase):
    def test_delegation_has_higher_completion_than_central(self):
        rows = compare_scaling(caps=(1, 4), receivers=6, per_receiver_loss=3, seg=8)
        central = {r["queue_cap"]: r for r in rows if r["mode"] == "central"}
        delegate = {r["queue_cap"]: r for r in rows if r["mode"] == "delegate"}
        self.assertGreater(delegate[1]["completion_rate"], central[1]["completion_rate"])
        self.assertEqual(delegate[4]["completion_rate"], 1.0)
        self.assertGreater(central[4]["drop_causes"].get("sender_queue_full", 0), 0)

    def test_central_backlog_grows_with_load(self):
        tight = stress_transmission("central", 1, receivers=6, per_receiver_loss=3, seg=8)
        loose = stress_transmission("central", 8, receivers=6, per_receiver_loss=3, seg=8)
        self.assertGreater(tight["drop_causes"].get("sender_queue_full", 0), 0)
        self.assertGreater(loose["served_total"], tight["served_total"])


class WireTests(unittest.TestCase):
    def test_roundtrip(self):
        msg = decode(encode("hello", "node-1", role="member"))
        self.assertEqual(msg["kind"], "hello")
        self.assertEqual(msg["node"], "node-1")
        self.assertIn("sent", msg)

    def test_garbage_rejected(self):
        self.assertIsNone(decode(b"\x00\xff not json"))
        self.assertIsNone(decode(b'{"kind":"x"}'))


class LoopbackGuardTests(unittest.TestCase):
    def test_loopback_only(self):
        self.assertTrue(loopback_addresses("127.0.0.1"))
        self.assertTrue(loopback_addresses("::1"))
        self.assertFalse(loopback_addresses("172.17.0.5"))
        self.assertFalse(loopback_addresses("10.0.0.1"))

    def test_non_loopback_iface_rejected(self):
        with self.assertRaises(ValueError):
            assert_loopback("172.17.0.5")


if __name__ == "__main__":
    unittest.main()
