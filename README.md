# mcast — loopback group distribution with bounded repair delegation

A multicast-style distribution program that runs **only on this machine**. Every
socket is pinned to a loopback interface (`127.0.0.1`), and the code refuses to
bind anything else.

Two layers ship together:

| layer | file | purpose |
|---|---|---|
| deterministic model | `mcast/core.py`, `mcast/scenario.py` | members, snapshot index, bounded repair queue; reproducible churn + loss reproduction and central-vs-delegated comparison |
| live cluster | `mcast/node.py`, `mcast/wire.py`, `mcast/loopback.py` | real UDP multicast nodes on `239.10.10.10:45999` over loopback, JSON wire protocol |

## What it models

- **Member view** — who is in the group right now. The live node also advertises
  *which segments each member holds* (`view_segs`), so a requester can name one
  capable helper instead of flooding the group.
- **Snapshot index** — a snapshot is an ordered set of segments plus an index.
  Only the most recent `snapshot_ring` snapshots are retained; a request for an
  evicted id is answered with the newest retained one. A newcomer that joined
  after the multicast asks the publisher for the index and pulls the snapshot.
- **Bounded repair queue** — a FIFO of repair tasks with a hard capacity
  (`queue_cap`). Pushes past capacity are refused and the requester is told so
  (`SERVE accepted=false`). A slot is released on `ACK`, and a departure
  (`BYE`) frees the slots that peer was holding in *other* members' queues, so
  churn cannot wedge a bounded queue permanently.
- **Progress accounting** — `own` is set *only* by `publish`. Segments received
  as multicast, as a snapshot download, or as a repair go into `repaired` and
  never count toward publish progress.

## The reproduction

`churn_transmission` (deterministic, tick-based) sends one snapshot where
**loss overlaps churn**:

- tick 2 — publisher multicasts snapshot 100 (6 segments)
- A loses segment 2, B loses segment 4 — each owns what the other needs
- tick 3 — **B leaves** while a delegated repair for A is in flight
- tick 6 — **newcomer** joins and asks the publisher for the snapshot

Resulting completion (in-group receivers that ended with every segment):

| mode | completion | service | drops |
|---|---|---|---|
| `central` | 1.0 | publisher serves both repairs (backlog on the sender) | none |
| `delegate` | 1.0 | publisher serves 0, peer `c` takes over B's task | none |
| `none` | 0.5 | — | 2 × `no_repair` |

Run it:

```bash
python3 -m mcast.node report --queue-cap 4      # both reproductions as JSON
python3 -m unittest discover -s tests -v        # 35 tests
```

## Central vs delegated repair

`compare_scaling` keeps the same per-receiver loss pattern (6 receivers, 3 lost
segments each, 8-segment snapshot) and sweeps the queue cap:

```
mode      cap   completion   served   dropped   dominant drop cause
central    1       0.00         3       48     sender_queue_full (15)
central    2       0.17         4       45     sender_queue_full (14)
central    4       0.17         6       39     sender_queue_full (12)
central    8       0.50        10       27     sender_queue_full (8)
delegate   1       0.83        17        0     delegate_queues_full (1)
delegate   2       0.83        17        0     delegate_queues_full (1)
delegate   4       1.00        18        0     —
delegate   8       1.00        18        0     —
```

Two effects are visible and are the point of the comparison:

1. **Backlog** — central repair serialises every lost piece through one bounded
   queue; the publisher is the bottleneck and its backlog depth tracks `cap`.
   Delegation spreads the same work over peers, whose queues fill independently.
2. **Completion** — with the same small cap, delegation completes far more
   receivers because capacity is additive instead of centralised. Central only
   recovers once `cap` is large enough to hold most of the burst.

Delegation also has a real failure mode: if every receiver loses the *same*
segment, no capable peer exists (`no_capable_member`), and completion provably
falls below central. The tests pin both sides.

## Live cluster run

Each "node" is one process, a real multicast receiver/sender on loopback.

```bash
# delegated repair, 4 members, losses overlapping across members
python3 -m mcast.node run --mode delegate --members 4 --segments 6 \
  --loss 'pub-m0=2,4' --loss 'pub-m1=1,4' --loss 'pub-m2=0,3,5' \
  --queue-cap 4 --seconds 4

# mode × cap comparison, with late joiners that pull the snapshot
python3 -m mcast.node matrix --seconds 4 --caps 2,4 --modes central,delegate,none
```

Measured over loopback (4 members, 6 segments, 3 members holding losses;
`pub-m1..m3` are late joiners that pulled the snapshot):

```
mode      cap   early-completion   publisher peak backlog   publisher served   delegated served
central    2          0.50                    2                    4                 4
central    4          1.00                    4                    7                 7
delegate   2          1.00                    0                    0                 7
delegate   4          1.00                    0                    0                 7
none       2          0.00                    0                    0                 0
none       4          0.00                    0                    0                 0
```

"early-completion" counts members present for the multicast; late joiners are
excluded because a full snapshot pull would otherwise mask lost pieces.

## Safety: loopback only

`mcast/loopback.py` validates every interface address against `127.0.0.0/8` or
`::1` and raises on anything else. `IP_MULTICAST_IF` is pinned to the loopback
address, so traffic cannot leave the host even if the group address is routable.
Tested (`LoopbackGuardTests`).

## Layout

```
mcast/
  core.py      deterministic model: Peer, Snapshot, RepairQueue, Group
  scenario.py  churn reproduction + scaling sweep
  node.py      live UDP nodes, CLI (run / matrix / report)
  wire.py      JSON protocol
  loopback.py  loopback enforcement and socket setup
tests/
  test_group.py  model tests (queue bounds, view, index, progress, churn)
  test_node.py   protocol tests (view, index, progress, bounds, helper choice)
```
