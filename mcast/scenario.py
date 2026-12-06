"""Reproduction scenarios: churn overlapping loss; central vs delegated repair."""

from __future__ import annotations

import json

from .core import Group, Peer, Policy, Snapshot

SEG = 6


def build_group(policy: Policy, snapshot_segments: int = SEG) -> tuple[Group, dict[str, Peer]]:
    g = Group(snapshot_segments=snapshot_segments)
    peers = {}
    for name in ("pub", "a", "b", "c"):
        peers[name] = Peer(name=name, policy=policy, joined_at=0)
        g.add_peer(peers[name])
    return g, peers


def churn_transmission(repair_mode: str, queue_cap: int = 4, seg: int = SEG) -> dict:
    """One transmission where two members' losses are each other's missing pieces.

    A misses segment 2 while B holds it; B misses 4 while A holds it.
    B leaves at tick 3 with a delegated repair of A's segment 2 still in flight,
    so the join/leave churn overlaps a critical-piece loss.
    """
    policy = Policy(queue_cap=queue_cap, delegate_cap=max(1, queue_cap // 2))
    g, p = build_group(policy, seg)
    snap = p["pub"].publish(tick=2, snap_id=100, n_segments=seg)
    for name in ("a", "b", "c"):
        p[name].snapshots.append(snap)

    loss = {"a": {2}, "b": {4}, "c": set()}
    g.transmit(p["pub"], snap.snap_id, tick=2, loss=loss, repair_mode=repair_mode)
    if repair_mode == "delegate":
        g.leave("b", tick=3)          # B departs mid-delegation
    p["newcomer"] = Peer("newcomer", policy=policy, joined_at=6)
    g.add_peer(p["newcomer"])
    g.request_snapshot(p["newcomer"], snap.snap_id, p["pub"], tick=6)
    g.drain()
    return summarise(g, snap, repair_mode, loss)


def stress_transmission(repair_mode: str, queue_cap: int, receivers: int,
                        per_receiver_loss: int = 3, seg: int = 8) -> dict:
    """Many receivers each lose different segments; scales repair backlog."""
    policy = Policy(queue_cap=queue_cap, delegate_cap=max(1, queue_cap // 2))
    g = Group(snapshot_segments=seg)
    pub = Peer("pub", policy=policy, joined_at=0)
    g.add_peer(pub)
    snap = pub.publish(tick=2, snap_id=200, n_segments=seg)
    loss: dict[str, set[int]] = {}
    names = []
    # spread loss so most missing pieces are held by at least one other member
    for r in range(receivers):
        name = f"r{r:02d}"
        peer = Peer(name=name, policy=policy, joined_at=0)
        peer.snapshots.append(snap)
        g.add_peer(peer)
        names.append(name)
        loss[name] = {(r + k) % seg for k in range(per_receiver_loss)}
    g.transmit(pub, snap.snap_id, tick=2, loss=loss, repair_mode=repair_mode)
    g.drain(limit=50000)
    return summarise(g, snap, repair_mode, loss, names)


def summarise(g: Group, snap: Snapshot, mode: str,
              loss: dict[str, set[int]] | None = None,
              receivers: list[str] | None = None) -> dict:
    seg = len(snap.segments)
    receivers = receivers or [n for n in g.peers if n != "pub"]
    rows = {}
    for name in g.peers:
        pr = g.peers[name]
        rows[name] = {
            "in_group": pr.in_group(g.clock),
            "held": sum(1 for i in snap.index if (snap.snap_id, i) in pr.have),
            "own": sum(1 for i in snap.index if (snap.snap_id, i) in pr.own),
            "repaired": sum(1 for i in snap.index if (snap.snap_id, i) in pr.repaired),
            "progress": round(pr.progress(snap.snap_id), 3),
            "queue_backlog": pr.queue.backlog,
            "queue_served": pr.queue.served,
            "queue_dropped": pr.queue.dropped,
            "requests_sent": pr.requests_sent,
            "requests_recv": pr.requests_recv,
        }
    # completion: in-group receivers that ended with every segment
    active = [n for n in receivers if g.peers[n].in_group(g.clock)]
    done = [n for n in active if rows[n]["held"] >= seg]
    missing_any = [n for n in active if rows[n]["held"] < seg]
    return {
        "mode": mode,
        "ticks": g.clock,
        "members": g.view(g.clock)["members"],
        "completion_rate": round(len(done) / len(active), 3) if active else 0.0,
        "complete": done,
        "incomplete": missing_any,
        "drops": g.drops,
        "drop_causes": _causes(g.drops),
        "backlog_total": sum(rows[n]["queue_backlog"] for n in rows),
        "served_total": sum(rows[n]["queue_served"] for n in rows),
        "dropped_total": sum(rows[n]["queue_dropped"] for n in rows),
        "peer_rows": rows,
        "log": g.log,
    }


def _causes(drops: list[dict]) -> dict[str, int]:
    out: dict[str, int] = {}
    for d in drops:
        out[d.get("cause", "?")] = out.get(d.get("cause", "?"), 0) + 1
    return out


def compare_repair_modes(queue_cap: int = 4) -> dict:
    return {
        "central": churn_transmission("central", queue_cap),
        "delegate": churn_transmission("delegate", queue_cap),
        "none": churn_transmission("none", queue_cap),
    }


def compare_scaling(caps: tuple[int, ...] = (1, 2, 4, 8), receivers: int = 6,
                    per_receiver_loss: int = 3, seg: int = 8) -> list[dict]:
    rows = []
    for mode in ("central", "delegate"):
        for cap in caps:
            rep = stress_transmission(mode, cap, receivers, per_receiver_loss, seg)
            rows.append({
                "mode": mode,
                "queue_cap": cap,
                "completion_rate": rep["completion_rate"],
                "backlog_total": rep["backlog_total"],
                "served_total": rep["served_total"],
                "dropped_total": rep["dropped_total"],
                "drop_causes": rep["drop_causes"],
                "ticks": rep["ticks"],
            })
    return rows


def main() -> None:
    print(json.dumps({"churn": compare_repair_modes()["delegate"],
                      "scaling": compare_scaling()}, indent=2, default=str))


if __name__ == "__main__":
    main()
