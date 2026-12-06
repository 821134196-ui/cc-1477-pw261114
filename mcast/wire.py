"""JSON wire format for the loopback group. No external dependencies."""

from __future__ import annotations

import json
import time
import uuid

MULTICAST_GROUP = "239.10.10.10"
PORT = 45999
LOOPBACK_IFACE = "127.0.0.1"

# message types
HELLO = "hello"
BYE = "bye"
INDEX = "index"          # snapshot index announcement
INDEX_REQ = "index_req"  # newcomer asks for the index
SEGMENT = "segment"      # one snapshot segment
GAP = "gap"              # receiver noticed a hole, asks for repair
SERVE = "serve"          # repairer assignment/handoff
ACK = "ack"              # piece received
PING = "ping"


def encode(kind: str, node: str, **fields) -> bytes:
    body = {"kind": kind, "node": node, "sent": time.monotonic(), **fields}
    return json.dumps(body, separators=(",", ":")).encode()


def decode(blob: bytes) -> dict | None:
    try:
        msg = json.loads(blob.decode())
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(msg, dict) or "kind" not in msg or "node" not in msg:
        return None
    return msg


def snapshot_id() -> str:
    return uuid.uuid4().hex[:12]
