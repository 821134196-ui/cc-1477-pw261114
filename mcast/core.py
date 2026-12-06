"""Deterministic simulation core: members, snapshot index, bounded repair queue."""

from __future__ import annotations

import heapq
import itertools
from dataclasses import dataclass, field


@dataclass(frozen=True)
class Policy:
    """Per-peer policy knobs (times are simulation ticks)."""

    queue_cap: int = 4          # max outstanding repair tasks a peer may hold
    snapshot_ring: int = 3      # how many recent snapshots are retained
    repair_delay: int = 1       # ticks a repairer waits before starting a task
    service_hold: int = 2       # ticks a repairer spends on one task
    delegate_cap: int = 2       # tasks a *delegated* member may hold at once
    max_retries: int = 2        # re-queue attempts when a repair queue is full
    retry_every: int = 2        # ticks between those attempts
    loss_detect: int = 2        # ticks until a receiver notices a gap
    retry_ticks: float = 0.5    # live-node gap retry interval (seconds)


class RepairQueue:
    """Bounded ordered queue of repair tasks owned by one peer."""

    def __init__(self, capacity: int) -> None:
        self.capacity = capacity
        self._items: list[tuple[int, int, str]] = []  # (snap_id, idx, requester)
        self.dropped = 0    # rejected pushes (queue pressure)
        self.peak = 0       # maximum depth observed
        self.served = 0

    def __len__(self) -> int:
        return len(self._items)

    @property
    def backlog(self) -> int:
        return len(self._items)

    def push(self, snap_id: int, idx: int, requester: str) -> bool:
        if len(self._items) >= self.capacity:
            self.dropped += 1
            return False
        self._items.append((snap_id, idx, requester))
        self.peak = max(self.peak, len(self._items))
        return True

    def pop(self, requester: str) -> tuple[int, int, str] | None:
        """Remove the first task addressed to ``requester`` and count it served."""
        for i, item in enumerate(self._items):
            if item[2] == requester:
                self.served += 1
                return self._items.pop(i)
        return None

    def drop_for(self, requester: str) -> int:
        """Discard tasks for a departed requester; returns how many were dropped."""
        kept = [it for it in self._items if it[2] != requester]
        gone = len(self._items) - len(kept)
        self._items = kept
        return gone

    @property
    def depth(self) -> int:
        return len(self._items)


@dataclass
class Segment:
    snap_id: int
    idx: int
    size: int = 1


@dataclass
class Snapshot:
    """Published snapshot: ordered segments plus a derived index."""

    snap_id: int
    published_at: int
    segments: list[Segment]

    def __post_init__(self) -> None:
        self.index: dict[int, Segment] = {s.idx: s for s in self.segments}

    def index_view(self) -> dict:
        return {"snap_id": self.snap_id, "count": len(self.segments)}


@dataclass
class Peer:
    name: str
    policy: Policy = field(default_factory=Policy)
    joined_at: int = 0
    left_at: int | None = None
    have: set[tuple[int, int]] = field(default_factory=set)
    own: set[tuple[int, int]] = field(default_factory=set)        # publish progress
    repaired: set[tuple[int, int]] = field(default_factory=set)   # never progress
    queue: RepairQueue | None = None
    busy_until: int = 0
    snapshots: list[Snapshot] = field(default_factory=list)
    requests_sent: int = 0
    requests_recv: int = 0
    duplicates: int = 0

    def __post_init__(self) -> None:
        if self.queue is None:
            self.queue = RepairQueue(self.policy.queue_cap)

    # -- membership ------------------------------------------------------
    def in_group(self, tick: int) -> bool:
        return tick >= self.joined_at and (self.left_at is None or tick < self.left_at)

    # -- publication ------------------------------------------------------
    def publish(self, tick: int, snap_id: int, n_segments: int) -> Snapshot:
        snap = Snapshot(snap_id, tick, [Segment(snap_id, i) for i in range(n_segments)])
        self.snapshots.append(snap)
        self.snapshots = self.snapshots[-self.policy.snapshot_ring:]
        for s in snap.segments:
            self.accept(snap_id, s.idx, via="publish")
        return snap

    # -- replication -------------------------------------------------------
    def accept(self, snap_id: int, idx: int, via: str) -> bool:
        """Record a segment from ``via``; only ``publish`` creates progress."""
        key = (snap_id, idx)
        if key in self.have:
            self.duplicates += 1
            return False
        self.have.add(key)
        if via == "publish":
            self.own.add(key)
        elif via in ("repair", "snapshot"):
            self.repaired.add(key)
        return True

    def holds(self, snap_id: int, idx: int) -> bool:
        return (snap_id, idx) in self.have

    def missing(self, snap_id: int) -> list[int]:
        snap = self.snapshot(snap_id)
        if snap is None:
            return []
        return sorted(i for i in snap.index if (snap_id, i) not in self.have)

    def snapshot(self, snap_id: int) -> Snapshot | None:
        for s in self.snapshots:
            if s.snap_id == snap_id:
                return s
        return None

    def progress(self, snap_id: int) -> float:
        """Self-originated fraction of segments held. Repairs never count."""
        snap = self.snapshot(snap_id)
        if snap is None:
            return 0.0
        held = sum(1 for i in snap.index if (snap_id, i) in self.have)
        orig = sum(1 for i in snap.index if (snap_id, i) in self.own)
        return orig / held if held else 0.0

    def advertisement(self, snap_id: int | None = None) -> list[dict]:
        """Snapshot index view offered to a requesting newcomer."""
        snaps = [s for s in self.snapshots if snap_id is None or s.snap_id == snap_id]
        return [{"snap_id": s.snap_id,
                 "count": len(s.index),
                 "held": sum(1 for i in s.index if (s.snap_id, i) in self.have)}
                for s in snaps]


class Group:
    """Event-driven group clock. Reproducible: same inputs -> same log."""

    def __init__(self, snapshot_segments: int = 6) -> None:
        self.peers: dict[str, Peer] = {}
        self.clock = 0
        self.snapshot_segments = snapshot_segments
        self._seq = itertools.count()
        self._events: list[tuple[int, int, str, str, object]] = []
        self.log: list[dict] = []
        self.drops: list[dict] = []

    # -- membership view ----------------------------------------------------
    def add_peer(self, peer: Peer) -> None:
        self.peers[peer.name] = peer

    def join(self, name: str, tick: int, policy: Policy | None = None) -> Peer:
        p = self.peers.get(name)
        if p is None:
            p = Peer(name=name, policy=policy or Policy(), joined_at=tick)
            self.peers[name] = p
        else:
            p.joined_at, p.left_at = tick, None
        return p

    def leave(self, name: str, tick: int) -> None:
        p = self.peers[name]
        p.left_at = tick
        p.queue.drop_for(name)  # type: ignore[union-attr]
        # tasks this peer owed are parked in *other* members' queues; release
        # those slots too, otherwise the bounded queues stay wedged forever
        for other in self.peers.values():
            if other.name != name:
                other.queue.drop_for(name)  # type: ignore[union-attr]

    def members(self, tick: int) -> list[Peer]:
        return sorted((p for p in self.peers.values() if p.in_group(tick)), key=lambda p: p.name)

    def view(self, tick: int) -> dict:
        return {"tick": tick, "members": [p.name for p in self.members(tick)]}

    def schedule(self, tick: int, kind: str, target: str, payload: object) -> None:
        heapq.heappush(self._events, (tick, next(self._seq), kind, target, payload))

    # -- transmission ---------------------------------------------------------
    def transmit(self, sender: Peer, snap_id: int, tick: int,
                 loss: dict[str, set[int]], repair_mode: str) -> None:
        """Multicast one snapshot. Lost pieces are detected after delivery."""
        targets = [p for p in self.members(tick) if p.name != sender.name]
        snap = sender.snapshot(snap_id)
        for seg in snap.segments:  # type: ignore[union-attr]
            for t in targets:
                if seg.idx in loss.get(t.name, set()):
                    # gap detected later; the repair request names its owner
                    self.schedule(tick + t.policy.loss_detect, "gap", t.name,
                                  (snap_id, seg.idx, repair_mode, sender.name))
                else:
                    self.schedule(tick + 1, "deliver", t.name,
                                  (snap_id, seg.idx, "multicast", sender.name))

    def _central_task(self, sender: Peer, seg: Segment, target: Peer, tick: int,
                      attempt: int = 0) -> None:
        if not sender.queue.push(seg.snap_id, seg.idx, target.name):  # type: ignore[union-attr]
            if attempt >= sender.policy.max_retries:
                self.drops.append({"tick": tick, "seg": (seg.snap_id, seg.idx),
                                   "for": target.name, "cause": "sender_queue_full"})
                return
            # backpressure: retry the same request after the queue drains a bit
            self.schedule(tick + sender.policy.retry_every, "retry_central",
                          target.name, (seg.snap_id, seg.idx, sender.name, attempt + 1))
            return
        start = max(tick, sender.busy_until) + sender.policy.repair_delay
        sender.busy_until = start + sender.policy.service_hold
        self.schedule(start, "serve", sender.name,
                      (seg.snap_id, seg.idx, target.name, "central", 0))

    def _delegated_task(self, sender: Peer, seg: Segment, target: Peer, tick: int,
                        attempt: int) -> None:
        """Ask one in-group member that holds the piece to repair ``target``."""
        candidates = [p for p in self.members(tick)
                      if p.name not in (sender.name, target.name)
                      and p.holds(seg.snap_id, seg.idx)
                      and len(p.queue) < p.policy.delegate_cap]  # type: ignore[arg-type]
        if not candidates:
            able = [p for p in self.members(tick)
                    if p.name not in (sender.name, target.name)
                    and p.holds(seg.snap_id, seg.idx)]
            cause = "delegate_queues_full" if able else "no_capable_member"
            if able and attempt < sender.policy.max_retries:
                self.schedule(tick + sender.policy.retry_every, "retry_delegate",
                              target.name, (seg.snap_id, seg.idx, sender.name, attempt + 1))
                return
            self.drops.append({"tick": tick, "seg": (seg.snap_id, seg.idx),
                               "for": target.name, "cause": cause})
            return
        cand = min(candidates, key=lambda p: (len(p.queue), p.name))  # type: ignore[arg-type]
        if not cand.queue.push(seg.snap_id, seg.idx, target.name):  # type: ignore[union-attr]
            if attempt >= sender.policy.max_retries:
                # bounded delegation exhausted: fall back to the publisher, which
                # then carries the backlog on top of its own queue.
                self.drops.append({"tick": tick, "seg": (seg.snap_id, seg.idx),
                                   "for": target.name, "cause": "delegate_queues_full"})
                self._central_task(sender, seg, target, tick)
                return
            self.schedule(tick + sender.policy.retry_every, "retry_delegate",
                          target.name, (seg.snap_id, seg.idx, sender.name, attempt + 1))
            return
        start = max(tick, cand.busy_until) + cand.policy.repair_delay
        cand.busy_until = start + cand.policy.service_hold
        self.schedule(start, "serve", cand.name,
                      (seg.snap_id, seg.idx, target.name, "delegate", attempt))

    def request_snapshot(self, requester: Peer, snap_id: int, source: Peer, tick: int) -> None:
        """Newcomer asks the recent publisher for the snapshot index + segments."""
        requester.requests_sent += 1
        source.requests_recv += 1
        self.schedule(tick + 1, "advertise", requester.name, (source.name, snap_id))
        self.schedule(tick + 2, "snapshot_chunk", requester.name, (source.name, snap_id))

    # -- event pump -------------------------------------------------------------
    def step(self) -> bool:
        if not self._events:
            return False
        tick, _, kind, target_name, payload = heapq.heappop(self._events)
        self.clock = max(self.clock, tick)
        peer = self.peers.get(target_name)
        if peer is None:
            self.log.append({"tick": tick, "kind": "unknown_peer", "peer": target_name})
            return True
        if not peer.in_group(tick):
            if kind == "serve":
                # repairer departed between request and service: hand task onward
                snap_id, idx, dest, mode, attempt = payload  # type: ignore[misc]
                peer.queue.drop_for(dest)  # type: ignore[union-attr]
                self.log.append({"tick": tick, "kind": "repair_abandoned",
                                 "owner": peer.name, "peer": dest, "seg": (snap_id, idx)})
                d = self.peers.get(dest)
                if d is not None and d.in_group(tick) and not d.holds(snap_id, idx):
                    seg = Segment(snap_id, idx)
                    if mode == "delegate":
                        self._delegated_task(peer, seg, d, tick, attempt + 1)
                    else:
                        self._central_task(peer, seg, d, tick)
                else:
                    self.drops.append({"tick": tick, "seg": (snap_id, idx), "for": dest,
                                       "cause": "repairer_left", "owner": peer.name})
            else:
                self.log.append({"tick": tick, "kind": "skip_left", "peer": target_name})
            return True

        if kind in ("retry_central", "retry_delegate"):
            snap_id, idx, owner, attempt = payload  # type: ignore[misc]
            if peer.holds(snap_id, idx):
                return True
            sender = self.peers.get(owner)
            if sender is None:
                return True
            seg = Segment(snap_id, idx)
            if kind == "retry_central":
                self._central_task(sender, seg, peer, tick, attempt)
            else:
                self._delegated_task(sender, seg, peer, tick, attempt)
            return True

        if kind == "gap":
            snap_id, idx, mode, owner = payload  # type: ignore[misc]
            if peer.holds(snap_id, idx):
                return True
            sender = self.peers.get(owner)
            if sender is None:
                return True
            if mode == "central":
                self._central_task(sender, Segment(snap_id, idx), peer, tick)
            elif mode == "delegate":
                self._delegated_task(sender, Segment(snap_id, idx), peer, tick, 0)
            else:
                self.drops.append({"tick": tick, "seg": (snap_id, idx), "for": peer.name,
                                   "cause": "no_repair"})
            return True

        if kind == "deliver":
            snap_id, idx, via, origin = payload  # type: ignore[misc]
            if peer.accept(snap_id, idx, via):
                self.log.append({"tick": tick, "kind": "deliver", "peer": peer.name,
                                 "seg": (snap_id, idx), "from": origin})
            return True

        if kind == "serve" and not peer.in_group(tick):
            # repairer departed between request and service: the task dies with it
            snap_id, idx, dest, mode = payload  # type: ignore[misc]
            self.drops.append({"tick": tick, "seg": (snap_id, idx), "for": dest,
                               "cause": "repairer_left", "owner": peer.name})
            peer.queue.drop_for(dest)  # type: ignore[union-attr]
            self.log.append({"tick": tick, "kind": "repair_abandoned",
                             "owner": peer.name, "peer": dest, "seg": (snap_id, idx)})
            return True

        if kind == "serve":
            snap_id, idx, dest, mode, attempt = payload  # type: ignore[misc]
            d = self.peers.get(dest)
            if d is not None and d.in_group(tick):
                if d.accept(snap_id, idx, via="repair"):
                    self.log.append({"tick": tick, "kind": "repair", "peer": d.name,
                                     "seg": (snap_id, idx), "from": peer.name, "via": mode})
                peer.queue.pop(dest)  # type: ignore[union-attr]
            else:
                self.log.append({"tick": tick, "kind": "serve_orphan", "peer": dest,
                                 "from": peer.name, "seg": (snap_id, idx)})
            return True

        if kind == "advertise":
            source_name, snap_id = payload  # type: ignore[misc]
            src = self.peers.get(source_name)
            index = src.advertisement(snap_id) if src and src.in_group(tick) else []
            self.log.append({"tick": tick, "kind": "advertise", "peer": peer.name,
                             "from": source_name, "snap": snap_id, "index": index})
            return True

        if kind == "snapshot_chunk":
            source_name, snap_id = payload  # type: ignore[misc]
            src = self.peers.get(source_name)
            snap = src.snapshot(snap_id) if src and src.in_group(tick) else None
            if snap is None:
                self.log.append({"tick": tick, "kind": "snapshot_unavailable",
                                 "peer": peer.name, "from": source_name, "snap": snap_id})
                return True
            self.log.append({"tick": tick, "kind": "snapshot_begin",
                             "peer": peer.name, "from": source_name, "snap": snap_id})
            for seg in snap.segments:
                self.schedule(tick + 1, "deliver", peer.name,
                              (snap_id, seg.idx, "snapshot", source_name))
            return True
        return True

    def drain(self, limit: int = 5000) -> None:
        for _ in range(limit):
            if not self.step():
                return
