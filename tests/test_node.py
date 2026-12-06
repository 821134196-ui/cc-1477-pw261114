"""Protocol-level tests for the live node, without opening sockets."""

import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from mcast import node as node_mod
from mcast import wire
from mcast.core import Policy


def make(name, **kw):
    n = node_mod.Node(name, "239.10.10.10", 4599, "127.0.0.1", **kw)
    n.sent: list[dict] = []

    def fake_send(kind, **fields):
        n.sent.append({"kind": kind, "node": name, **fields})

    n.send = fake_send
    return n


class MemberViewTests(unittest.TestCase):
    def test_hello_learns_role_and_held_segments(self):
        self.viewer = make("me")
        self.viewer.handle({"kind": wire.HELLO, "node": "pub", "role": "publisher",
                            "holds": {"s1": 3}, "segs": {"s1": [0, 1, 2]}})
        self.assertEqual(self.viewer.publisher_name, "pub")
        self.assertEqual(self.viewer.view_segs["pub"]["s1"], {0, 1, 2})

    def test_bye_removes_all_presence(self):
        n = make("me")
        n.handle({"kind": wire.HELLO, "node": "m1", "segs": {"s1": [0]}})
        n.handle({"kind": wire.BYE, "node": "m1"})
        self.assertNotIn("m1", n.view)
        self.assertNotIn("m1", n.view_segs)


class SnapshotIndexTests(unittest.TestCase):
    def test_newcomer_receives_index_and_segments(self):
        pub = make("pub", publisher=True)
        pub.publish(4)
        snap = list(pub.snapshots)[0]
        newbie = make("new")
        newbie.request_snapshot(snap, "pub")
        pub.handle({"kind": wire.INDEX_REQ, "node": "new", "to": "pub", "snap": snap})
        served = [m for m in pub.sent if m["kind"] == wire.INDEX]
        self.assertEqual(served[0]["count"], 4)
        self.assertEqual(len(served[0]["segments"]), 4)

    def test_latest_request_after_ring_eviction(self):
        pub = make("pub", publisher=True, policy=Policy(snapshot_ring=1))
        first = pub.publish(2)
        newer = pub.publish(2)
        self.assertEqual(list(pub.snapshots), [newer])   # ring of one
        pub.handle({"kind": wire.INDEX_REQ, "node": "new", "to": "pub", "snap": first})
        served = [m for m in pub.sent if m["kind"] == wire.INDEX][-1]
        self.assertEqual(served["snap"], newer)   # evicted id falls back to newest


class ProgressTests(unittest.TestCase):
    def test_received_segments_never_count_as_own_publish(self):
        pub = make("pub", publisher=True)
        snap = pub.publish(3)
        m = make("m1")
        for i in range(3):
            m.handle({"kind": wire.SEGMENT, "node": "pub", "snap": snap, "idx": i,
                      "body": "x"})
        self.assertEqual(len(m.have), 3)
        self.assertEqual(len(m.own), 0)

    def test_repair_marks_repaired_not_own(self):
        m = make("m1")
        m.handle({"kind": wire.SEGMENT, "node": "pub", "snap": "s", "idx": 1,
                  "to": "m1", "via": "repair", "body": "x"})
        self.assertIn(("s", 1), m.have)
        self.assertIn(("s", 1), m.repaired)
        self.assertNotIn(("s", 1), m.own)


class BoundedQueueTests(unittest.TestCase):
    def test_queue_capacity_rejects_and_signals_requester(self):
        # central mode is the one where the publisher is the sole repairer
        pub = make("pub", publisher=True, repair_mode="central",
                   policy=Policy(queue_cap=1))
        snap = pub.publish(2)               # pub holds 0 and 1
        pub.handle({"kind": wire.GAP, "node": "m1", "snap": snap, "idx": 0, "to": "pub"})
        pub.handle({"kind": wire.GAP, "node": "m1", "snap": snap, "idx": 1, "to": "pub"})
        rejections = [m for m in pub.sent
                      if m["kind"] == wire.SERVE and m["accepted"] is False]
        self.assertEqual(len(rejections), 1)
        self.assertEqual(pub.drop_causes.get("queue_full"), 1)

    def test_ack_releases_slot(self):
        pub = make("pub", publisher=True, repair_mode="central",
                   policy=Policy(queue_cap=1))
        snap = pub.publish(2)
        pub.handle({"kind": wire.GAP, "node": "m1", "snap": snap, "idx": 0, "to": "pub"})
        self.assertEqual(pub.queue.backlog, 1)
        pub.handle({"kind": wire.ACK, "node": "m1", "to": "pub",
                    "snap": snap, "idx": 0, "requester": "m1"})
        self.assertEqual(pub.queue.backlog, 0)

    def test_directed_gap_ignored_by_non_target(self):
        m = make("m2")
        m.handle({"kind": wire.SEGMENT, "node": "pub", "snap": "s", "idx": 0,
                  "body": "x"})
        m.handle({"kind": wire.GAP, "node": "m1", "snap": "s", "idx": 0,
                  "to": "m3", "lost": True})
        self.assertEqual(m.queue.backlog, 0)

    def test_none_mode_serves_nothing(self):
        m = make("m1", repair_mode="none")
        m.handle({"kind": wire.SEGMENT, "node": "pub", "snap": "s", "idx": 0,
                  "body": "x"})
        m.handle({"kind": wire.GAP, "node": "m2", "snap": "s", "idx": 0,
                  "to": "m1", "lost": True})
        self.assertEqual(m.queue.backlog, 0)


class HelperSelectionTests(unittest.TestCase):
    def test_requester_picks_a_holder_and_spreads_load(self):
        m = make("m1", repair_mode="delegate")
        m.handle({"kind": wire.HELLO, "node": "h1", "segs": {"s": [0, 1]}})
        m.handle({"kind": wire.HELLO, "node": "h2", "segs": {"s": [0, 1]}})
        self.assertEqual(m._pick_helper("s", 0), "h1")
        m.inflight[("s", 9)] = "h1"           # one outstanding request to h1
        self.assertEqual(m._pick_helper("s", 0), "h2")

    def test_no_holder_defers_rather_than_asking_publisher(self):
        m = make("m1", repair_mode="delegate")
        m.handle({"kind": wire.HELLO, "node": "pub", "role": "publisher",
                  "segs": {"s": [0]}})
        ok = m._request_repair("s", 1, "pub", force=True)
        self.assertFalse(ok)              # deferred, not routed to the publisher
        self.assertEqual(m.sent, [])      # nothing goes on the wire

    def test_inflight_cap_limits_outstanding_requests(self):
        m = make("m1", repair_mode="delegate", policy=Policy(queue_cap=2))
        for n in "abcd":
            m.handle({"kind": wire.HELLO, "node": n, "segs": {"s": [0, 1, 2, 3]}})
        got = [m._request_repair("s", i, "pub") for i in range(4)]
        self.assertEqual(got, [True, True, False, False])
        self.assertEqual(len(m.inflight), 2)


if __name__ == "__main__":
    unittest.main()
