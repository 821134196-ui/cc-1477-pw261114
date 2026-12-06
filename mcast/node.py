"""Live loopback UDP nodes: publish, request snapshots, repair gaps. """

from __future__ import annotations

import argparse
import json
import select
import sys
import threading
import time

from . import wire
from .core import Policy, RepairQueue
from .loopback import assert_loopback, bind_loopback_socket, make_sender


class Node:
    def __init__(self, name: str, group: str, port: int, iface: str, *,
                 policy: Policy | None = None, publisher: bool = False,
                 repair_mode: str = "delegate", simulate_loss: tuple[int, ...] = (),
                 log_path: str | None = None) -> None:
        self.name = name
        self.group = group
        self.port = port
        self.iface = iface
        self.policy = policy or Policy()
        self.publisher = publisher
        self.repair_mode = repair_mode
        self.simulate_loss = set(simulate_loss)
        self.queue = RepairQueue(self.policy.queue_cap)
        self.view: dict[str, float] = {}
        self.view_holds: dict[str, dict[str, int]] = {}   # member -> snap -> held
        self.view_segs: dict[str, dict[str, set[int]]] = {}  # member -> snap -> idxs
        self.helper_load: dict[str, int] = {}
        self.publisher_name: str | None = None
        self.last_announce = 0.0
        self.last_index_req = 0.0
        self.last_service = 0.0
        self.snapshots: dict[str, dict] = {}
        self.have: set[tuple[str, int]] = set()
        self.own: set[tuple[str, int]] = set()
        self.repaired: set[tuple[str, int]] = set()
        self.gaps: set[tuple[str, int]] = set()
        self.unrepairable: set[tuple[str, int]] = set()
        self.gap_ages: dict[tuple[str, int], tuple[float, int]] = {}
        self.inflight: dict[tuple[str, int], str] = {}   # gap -> chosen helper
        self.acked: set[tuple[str, int]] = set()
        self.duplicates = 0
        self.drop_causes: dict[str, int] = {}
        self.queue_peak = 0
        self.running = True
        self.sock = None
        self.sender = None
        self.log_path = log_path
        self._logf = None

    # -- transport ---------------------------------------------------------
    def open(self) -> None:
        self.sock = bind_loopback_socket(self.port, self.group, self.iface)
        self.sender = make_sender(self.iface)
        self.sock.setblocking(False)
        if self.log_path:
            self._logf = open(self.log_path, "a", encoding="utf-8")

    def close(self) -> None:
        for s in (self.sock, self.sender):
            if s is not None:
                try:
                    s.close()
                except OSError:
                    pass
        if self._logf:
            self._logf.close()

    def event(self, kind: str, **fields) -> None:
        rec = {"node": self.name, "kind": kind, **fields}
        if self._logf:
            self._logf.write(json.dumps(rec) + "\n")

    def send(self, kind: str, **fields) -> None:
        assert self.sender is not None
        self.sender.sendto(wire.encode(kind, self.name, **fields), (self.group, self.port))

    def announce(self) -> None:
        self.send(wire.HELLO, role="publisher" if self.publisher else "member",
                  holds=self._hold_summary(), segs=self._segment_summary())

    def _hold_summary(self) -> dict[str, int]:
        """Per-snapshot count of segments held, for the member view."""
        out: dict[str, int] = {}
        for snap, idx in self.have:
            out[snap] = out.get(snap, 0) + 1
        return out

    def _segment_summary(self) -> dict[str, list[int]]:
        """Exact segments held, so a requester can pick a capable helper."""
        out: dict[str, list[int]] = {}
        for snap, idx in self.have:
            out.setdefault(snap, []).append(idx)
        return out

    def goodbye(self) -> None:
        self.send(wire.BYE)

    # -- publication -------------------------------------------------------
    def publish(self, n_segments: int) -> str:
        snap_id = wire.snapshot_id()
        segments = [f"{snap_id}-{i}" for i in range(n_segments)]
        self.snapshots[snap_id] = {"count": n_segments, "source": self.name,
                                   "segments": segments}
        # bounded snapshot index: only the recent ring is retained/advertised
        while len(self.snapshots) > self.policy.snapshot_ring:
            self.snapshots.pop(next(iter(self.snapshots)))
        self.send(wire.INDEX, snap=snap_id, count=n_segments, segments=segments)
        for i, payload in enumerate(segments):
            key = (snap_id, i)
            self.have.add(key)
            self.own.add(key)          # our own publish is the only progress source
            self.send(wire.SEGMENT, snap=snap_id, idx=i, body=payload, origin=self.name)
        self.event("publish", snap=snap_id, count=n_segments)
        return snap_id

    def request_snapshot(self, snap_id: str | None = None, source: str | None = None) -> None:
        """Newcomer asks the publisher for the latest snapshot index."""
        self.send(wire.INDEX_REQ, snap=snap_id, to=source or "pub")
        self.event("index_request", snap=snap_id, to=source or "pub")

    # -- protocol ----------------------------------------------------------
    def handle(self, msg: dict) -> None:
        kind, peer = msg.get("kind"), msg.get("node")
        if peer == self.name:
            return
        self.view[peer] = time.monotonic()

        if kind == wire.HELLO:
            holds = msg.get("holds") or {}
            if isinstance(holds, dict):
                self.view_holds[peer] = {str(k): int(v) for k, v in holds.items()}  # type: ignore[union-attr]
            segs = msg.get("segs") or {}
            if isinstance(segs, dict):
                self.view_segs[peer] = {str(k): set(int(i) for i in v)  # type: ignore[union-attr]
                                        for k, v in segs.items()}
            if msg.get("role") == "publisher":
                self.publisher_name = peer
        elif kind == wire.BYE:
            self.view.pop(peer, None)
            self.view_holds.pop(peer, None)
            self.view_segs.pop(peer, None)
            # release repair slots we were holding on the departed peer's behalf
            released = self.queue.drop_for(peer)
            if released:
                self.event("queue_released", peer=peer, tasks=released)
        elif kind == wire.INDEX:
            snap = msg.get("snap")
            self.snapshots[snap] = {
                "count": int(msg.get("count", 0)),
                "source": peer,
                "segments": msg.get("segments", []),
            }
        elif kind == wire.INDEX_REQ:
            if self.publisher and msg.get("to") == self.name:
                snap_id = msg.get("snap")
                if snap_id not in self.snapshots and self.snapshots:
                    # "latest" request after churn; answer with the newest we hold
                    snap_id = list(self.snapshots)[-1]
                if snap_id in self.snapshots:
                    meta = self.snapshots[snap_id]
                    self.send(wire.INDEX, snap=snap_id, count=len(meta["segments"]),
                              segments=meta["segments"])
                    self.event("index_served", snap=snap_id, to=peer)
                else:
                    self.event("index_miss", snap=snap_id, to=peer)
        elif kind == wire.SEGMENT:
            self._on_segment(msg, peer)
        elif kind == wire.GAP:
            self._on_gap(msg, peer)
        elif kind == wire.SERVE:
            snap, idx = msg.get("snap"), int(msg.get("idx", -1))
            if msg.get("to") == self.name and msg.get("accepted") is False:
                key = (snap, idx)
                # a full helper queue is backpressure, not a lost attempt: drop the
                # in-flight slot and let the bounded retry loop re-select later
                self.inflight.pop(key, None)
                self.event("helper_refused", snap=snap, idx=idx)
        elif kind == wire.ACK:
            if msg.get("to") == self.name:
                # task is queued under the requester's node name
                self.queue.pop(msg.get("requester", peer))
                self.last_service = time.monotonic()

    def _on_segment(self, msg: dict, peer: str) -> None:
        snap, idx = msg.get("snap"), int(msg.get("idx", -1))
        target = msg.get("to")
        if target is not None and target != self.name:
            return                    # unicast repair for someone else
        key = (snap, idx)
        if key in self.have:
            self.duplicates += 1
            return
        if key in self.acked:
            self.duplicates += 1
            return
        if idx in self.simulate_loss and msg.get("via") != "repair" \
                and key not in self.acked:
            src = self.snapshots.get(snap, {}).get("source", peer)
            if self._request_repair(snap, idx, src):
                self.event("gap", snap=snap, idx=idx, source=src)
            return
        self.have.add(key)
        self.inflight.pop(key, None)
        if msg.get("via") == "repair":
            self.repaired.add(key)    # never counted as publish progress
            self.event("repaired", snap=snap, idx=idx, from_=peer)
        else:
            self.event("received", snap=snap, idx=idx, from_=peer)
        if key in self.gaps:
            self.acked.add(key)
        if msg.get("via") == "repair":
            # helper's bounded queue frees only on ACK; send it even for a gap we
            # already gave up on, otherwise the queue wedges
            self.send(wire.ACK, snap=snap, idx=idx, to=peer, requester=self.name)

    def _pick_helper(self, snap: str, idx: int) -> str | None:
        """Choose one member from the view that actually holds this segment."""
        capable = [name for name, segs in self.view_segs.items()
                   if idx in segs.get(snap, set())]
        if not capable:
            return None
        # prefer the least-loaded helper; the publisher is excluded in delegate mode
        capable = [n for n in capable if n != self.publisher_name]
        if not capable:
            return None
        return min(capable, key=lambda n: (self._live_load(n), n))

    def _live_load(self, helper: str) -> int:
        """Outstanding requests currently aimed at a helper (not cumulative)."""
        return sum(1 for h in self.inflight.values() if h == helper)

    def _request_repair(self, snap: str, idx: int, source: str, force: bool = False) -> bool:
        """Send one bounded gap request; False when the in-flight cap is reached."""
        key = (snap, idx)
        self.gaps.add(key)
        self.gap_ages.setdefault(key, (time.monotonic(), 0))
        if key in self.inflight and not force:
            return False
        if not force and len(self.inflight) >= self.policy.queue_cap:
            self.event("gap_deferred", snap=snap, idx=idx, reason="inflight_full")
            return False              # requester-side bound keeps helpers sane
        if self.repair_mode == "central":
            to = self.publisher_name or "pub"
        else:
            to = self._pick_helper(snap, idx)
            if to is None:
                # no member advertising the piece yet: that is member churn, not a
                # gap to hand back to the publisher. Let retry_gaps pick it up.
                self.event("gap_deferred", snap=snap, idx=idx, reason="no_helper")
                return False
        self.inflight[key] = to
        self.helper_load[to] = self.helper_load.get(to, 0) + 1
        self.send(wire.GAP, snap=snap, idx=idx, source=source, lost=True, to=to)
        self.event("gap", snap=snap, idx=idx, source=source, to=to)
        return True

    def _on_gap(self, msg: dict, peer: str) -> None:
        snap, idx = msg.get("snap"), int(msg.get("idx", -1))
        key = (snap, idx)
        lost = bool(msg.get("lost"))
        if peer == self.name or key not in self.have or key in self.acked:
            return
        target = msg.get("to")
        if target is not None and target != self.name:
            return                    # directed at another member
        if self.repair_mode == "none":
            # no repairer exists at all; record it and stop retrying
            self.unrepairable.add(key)
            return
        if self.repair_mode != "central" and self.publisher:
            # delegated mode: the publisher only serves a gap it originated
            if not lost or key not in self.own:
                return
        if self.queue.backlog >= self.policy.queue_cap:
            # bounded: branch on capacity, never silently exceed it
            self.drop_causes["queue_full"] = self.drop_causes.get("queue_full", 0) + 1
            self.send(wire.SERVE, snap=snap, idx=idx, to=peer, accepted=False)
            self.event("queue_reject", snap=snap, idx=idx, requester=peer)
            return
        if not self.queue.push(snap, idx, peer):
            self.drop_causes["queue_full"] = self.drop_causes.get("queue_full", 0) + 1
            self.send(wire.SERVE, snap=snap, idx=idx, to=peer, accepted=False)
            self.event("queue_reject", snap=snap, idx=idx, requester=peer)
            return
        self.queue_peak = max(self.queue_peak, self.queue.backlog)
        self.send(wire.SERVE, snap=snap, idx=idx, to=peer, accepted=True)
        # spread helpers: lower-ranked members answer first, the rest yield on ACK
        rank = self._rank()
        delay = 0.02 * (self.policy.service_hold + rank)
        threading.Timer(delay, self._deliver_repair, args=(snap, idx, peer)).start()
        self.last_service = time.monotonic()

    def _rank(self) -> int:
        return sorted(self.view.keys() | {self.name}).index(self.name)

    def _deliver_repair(self, snap: str, idx: int, requester: str) -> None:
        if not self.running:
            return
        key = (snap, idx)
        if key in self.acked:
            # another helper already delivered it; release our queue slot quietly
            self.queue.pop(requester)
            self.event("repair_skipped", snap=snap, idx=idx, requester=requester)
            return
        body = self.snapshots.get(snap, {}).get("segments", [])
        payload = body[idx] if idx < len(body) else f"{snap}-{idx}"
        self.send(wire.SEGMENT, snap=snap, idx=idx, body=payload,
                  origin=requester, to=requester, via="repair")

    def retry_gaps(self) -> None:
        """Bounded re-request for unresolved gaps (backpressure, not lossy drop)."""
        now = time.monotonic()
        for key in list(self.gaps - self.have - self.unrepairable):
            if key in self.acked or key in self.have:
                continue
            born, tries = self.gap_ages.get(key, (now, 0))
            if tries >= self.policy.max_retries:
                if key not in self.have:
                    self.drop_causes["retries_exhausted"] = \
                        self.drop_causes.get("retries_exhausted", 0) + 1
                    self.event("give_up", seg=list(key))
                self.gaps.discard(key)
                continue
            if now - born > self.policy.retry_ticks:
                snap, idx = key
                src = self.snapshots.get(snap, {}).get("source", "pub")
                # helper may have gone quiet; re-select and retry, bounded
                self.inflight.pop(key, None)
                if self._request_repair(snap, idx, src, force=True):
                    self.gap_ages[key] = (born, tries + 1)
                    self.event("gap_retry", snap=snap, idx=idx, tries=tries + 1)

    def final_retries(self) -> None:
        """One last repair attempt so a slow cluster still converges."""
        for key in list(self.gaps - self.have - self.acked):
            snap, idx = key
            src = self.snapshots.get(snap, {}).get("source", "pub")
            self._request_repair(snap, idx, src)
        for _ in range(20):
            self.pump(0.05)
            time.sleep(0.02)

    def _drop(self, key: tuple[str, int], cause: str) -> None:
        self.drop_causes[cause] = self.drop_causes.get(cause, 0) + 1
        self.event("dropped", seg=key, cause=cause)

    # -- pump --------------------------------------------------------------
    def pump(self, timeout: float = 0.1) -> None:
        if self.sock is None:
            return
        ready, _, _ = select.select([self.sock], [], [], timeout)
        if not ready:
            return
        try:
            blob, _ = self.sock.recvfrom(65535)
        except (BlockingIOError, InterruptedError):
            return
        msg = wire.decode(blob)
        if msg is not None:
            self.handle(msg)

    def summary(self) -> dict:
        gaps = sum(1 for k in self.gaps if k not in self.have)
        return {
            "node": self.name,
            "role": "publisher" if self.publisher else "member",
            "members_seen": len(self.view),
            "snapshots": len(self.snapshots),
            "held": len(self.have),
            "own_progress": len(self.own),
            "repaired": len(self.repaired),
            "unresolved_gaps": sum(1 for k in self.gaps if k not in self.have),
            "inflight": len(self.inflight),
            "duplicates": self.duplicates,
            "queue_backlog": self.queue.backlog,
            "queue_peak": max(self.queue_peak, self.queue.peak),
            "queue_dropped": self.queue.dropped,
            "queue_served": self.queue.served,
            "max_retries": self.policy.max_retries,
            "drop_causes": self.drop_causes,
        }


def run_cluster(base: str, group: str, port: int, iface: str, seconds: float,
                members: int, segments: int, repair_mode: str,
                queue_cap: int, losses: dict[str, tuple[int, ...]],
                log_path: str | None) -> dict:
    import os
    assert_loopback(iface)
    policy = Policy(queue_cap=queue_cap)
    nodes = [Node(base, group, port, iface, policy=policy, publisher=True,
                  repair_mode=repair_mode, log_path=log_path)]
    for i in range(members):
        name = f"{base}-m{i}"
        nodes.append(Node(name, group, port, iface, policy=policy,
                          repair_mode=repair_mode,
                          simulate_loss=losses.get(name, ()),
                          log_path=log_path))

    results: dict[str, dict] = {}
    start_barrier = threading.Event()
    sequence = [0]
    seq_lock = threading.Lock()
    published: list[str] = []
    # a late joiner arrives after the snapshot was multicast; it may then pull it
    late_joiner_pulls = max(1, members // 2)
    late_join_after = 0.9

    def worker(node: Node) -> None:
        try:
            node.open()
            node.announce()
            start_barrier.wait(1.0)          # everyone is on the wire before publishing
            deadline = time.monotonic() + seconds
            join_at = time.monotonic()
            snap = None
            published_at = 0.0
            index_asked = False
            extensions = 0
            while node.running and time.monotonic() < deadline:
                node.pump(0.05)
                now = time.monotonic()
                # keep the member view fresh
                if now - node.last_announce > 0.35:
                    node.announce()
                    node.last_announce = now
                if node.publisher and snap is None and now - published_at > 0.4:
                    time.sleep(0.4)               # members are present for the push
                    snap = node.publish(segments)
                    with seq_lock:
                        published.append(snap)
                    published_at = now
                elif not node.publisher and not index_asked \
                        and published and not node.snapshots:
                    rank = int(node.name.rsplit("m", 1)[-1])
                    wait = late_join_after if rank >= late_joiner_pulls else 0.0
                    if now - join_at >= wait:
                        node.request_snapshot(published[-1], "pub")
                        index_asked = True
                if not node.publisher:
                    node.retry_gaps()
                    # do not tear down while repairs are still in flight
                    if (time.monotonic() > deadline and extensions < 3
                            and (node.inflight or (node.gaps - node.have)
                                 - node.unrepairable)):
                        deadline = time.monotonic() + 1.0
                        extensions += 1
            node.final_retries()
            results[node.name] = node.summary()
        except Exception as exc:  # noqa: BLE001
            results[node.name] = {"node": node.name, "error": str(exc)}
        finally:
            try:
                node.goodbye()
            except Exception:  # noqa: BLE001
                pass
            time.sleep(0.05)
            node.running = False
            node.close()

    threads = [threading.Thread(target=worker, args=(n,), daemon=True) for n in nodes]
    for t in threads:
        t.start()
    for t in threads:
        t.join(seconds + 4)
    return {"mode": repair_mode, "queue_cap": queue_cap, "nodes": results,
            "log_path": log_path}


def summarise_live(rep: dict, segments: int, late_pulls: int = 0) -> dict:
    """Compact, comparable row for one live run.

    ``late_pulls`` members arrived after the multicast and downloaded the
    snapshot in full; counting them as "complete" would hide lost pieces, so
    the completion rate is reported both ways.
    """
    members = sorted((k, v) for k, v in rep["nodes"].items()
                     if v.get("role") == "member")
    complete = [k for k, v in members if v.get("held", 0) >= segments]
    # late joiners carry no unresolved gaps; early members' completion is the
    # meaningful measure of whether repair actually recovered the loss
    early = [k for k, _ in members
             if not (late_pulls and int(k.rsplit("m", 1)[-1]) >= late_pulls)]
    early_complete = [k for k in complete if k in early]
    pub = rep["nodes"].get("pub", {})
    return {
        "mode": rep["mode"],
        "queue_cap": rep["queue_cap"],
        "completion_all": round(len(complete) / len(members), 3) if members else 0.0,
        "completion_early": round(len(early_complete) / len(early), 3) if early else 0.0,
        "early_members": len(early),
        "late_pullers": len(members) - len(early),
        "publisher_peak_backlog": pub.get("queue_peak", 0),
        "publisher_backlog_drops": pub.get("queue_dropped", 0),
        "publisher_served": pub.get("queue_served", 0),
        "delegated_served": sum(v.get("repaired", 0) for _, v in members),
        "drop_causes": {k: sum(v.get("drop_causes", {}).get(k, 0)
                               for v in rep["nodes"].values())
                        for k in ("queue_full", "retries_exhausted", "drop")},
    }


def run_matrix(modes: list[str], caps: list[int], base: str, group: str, port: int,
               iface: str, seconds: float, members: int, segments: int,
               losses: dict[str, tuple[int, ...]]) -> dict:
    rows = []
    for mode in modes:
        for cap in caps:
            rep = run_cluster(base, group, port, iface, seconds, members, segments,
                              mode, cap, losses, None)
            rows.append(summarise_live(rep, segments,
                                       late_pulls=max(1, members // 2)))
    return {"rows": rows}


def _losses(spec: list[str]) -> dict[str, tuple[int, ...]]:
    out: dict[str, tuple[int, ...]] = {}
    for item in spec:
        if "=" not in item:
            continue
        name, idxs = item.split("=", 1)
        out[name] = tuple(int(x) for x in idxs.split(",") if x.strip())
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="mcast")
    sub = ap.add_subparsers(dest="cmd", required=True)

    live = sub.add_parser("run", help="run loopback-only nodes")
    live.add_argument("--base", default="pub")
    live.add_argument("--group", default=wire.MULTICAST_GROUP)
    live.add_argument("--port", type=int, default=wire.PORT)
    live.add_argument("--iface", default="127.0.0.1")
    live.add_argument("--seconds", type=float, default=2.5)
    live.add_argument("--members", type=int, default=3)
    live.add_argument("--segments", type=int, default=6)
    live.add_argument("--mode", choices=["central", "delegate", "none"],
                      default="delegate")
    live.add_argument("--queue-cap", type=int, default=4)
    live.add_argument("--loss", action="append", default=[],
                      help="member=idx,idx e.g. pub-m0=2,4")
    live.add_argument("--log", default=None)

    sim = sub.add_parser("report", help="churn + scaling comparison")
    sim.add_argument("--queue-cap", type=int, default=4)

    mat = sub.add_parser("matrix", help="live runs: mode x queue-cap")
    mat.add_argument("--base", default="pub")
    mat.add_argument("--group", default=wire.MULTICAST_GROUP)
    mat.add_argument("--port", type=int, default=wire.PORT)
    mat.add_argument("--iface", default="127.0.0.1")
    mat.add_argument("--seconds", type=float, default=5.0)
    mat.add_argument("--members", type=int, default=4)
    mat.add_argument("--segments", type=int, default=6)
    mat.add_argument("--caps", default="2,4,8")
    mat.add_argument("--modes", default="central,delegate,none")
    mat.add_argument("--loss", action="append", default=[])
    args = ap.parse_args(argv)

    if args.cmd == "run":
        rep = run_cluster(args.base, args.group, args.port, args.iface, args.seconds,
                          args.members, args.segments, args.mode, args.queue_cap,
                          _losses(args.loss), args.log)
        print(json.dumps(rep, indent=2, default=str))
        ok = all("error" not in v for v in rep["nodes"].values())
        return 0 if ok else 1

    if args.cmd == "matrix":
        caps = [int(c) for c in args.caps.split(",") if c.strip()]
        modes = [m for m in args.modes.split(",") if m.strip()]
        losses = _losses(args.loss) or {
            f"{args.base}-m0": (2, 4),
            f"{args.base}-m1": (1, 4),
            f"{args.base}-m2": (0, 3, 5),
        }
        out = run_matrix(modes, caps, args.base, args.group, args.port, args.iface,
                         args.seconds, args.members, args.segments, losses)
        print(json.dumps(out, indent=2, default=str))
        return 0

    from .scenario import compare_repair_modes, compare_scaling
    churn = compare_repair_modes(args.queue_cap)
    print(json.dumps({
        "churn": {m: {k: v for k, v in r.items() if k != "log"}
                  for m, r in churn.items()},
        "scaling": compare_scaling(),
    }, indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
