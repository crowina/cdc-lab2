"""Distributed node implementing Lamport/vector clocks, causal delivery,
replicated KV store, and Chandy-Lamport snapshots."""

import http.client
import json
import os
import threading
import time
import urllib.parse
import uuid
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PORT = int(os.environ.get("PORT", "8000"))


def parse_peers(raw: str) -> dict[str, tuple[str, int]]:
    peers: dict[str, tuple[str, int]] = {}
    for entry in raw.split(","):
        entry = entry.strip()
        if not entry:
            continue
        if "@" in entry:
            peer_id, addr = entry.split("@", 1)
        else:
            peer_id = entry.split(":", 1)[0]
            addr = entry
        host, port_s = addr.rsplit(":", 1)
        peers[peer_id] = (host, int(port_s))
    return peers


PEERS = parse_peers(os.environ.get("PEERS", ""))


def vc_compare(x: dict[str, int], y: dict[str, int]) -> str:
    keys = x.keys() | y.keys()
    x_le_y = all(x.get(k, 0) <= y.get(k, 0) for k in keys)
    y_le_x = all(y.get(k, 0) <= x.get(k, 0) for k in keys)
    if x_le_y and y_le_x:
        return "equal"
    if x_le_y:
        return "before"
    if y_le_x:
        return "after"
    return "concurrent"


class PeerChannel:
    """Reliable FIFO channel to a single peer backed by one background thread."""

    def __init__(self, peer_id: str, host: str, port: int) -> None:
        self.peer_id = peer_id
        self.host = host
        self.port = port
        self._cond = threading.Condition()
        self._queue: deque[tuple[int, dict]] = deque()
        self._next_seq = 1
        self._thread = threading.Thread(
            target=self._run, name=f"sender-{peer_id}", daemon=True
        )
        self._thread.start()

    def enqueue(self, payload: dict) -> None:
        with self._cond:
            seq = self._next_seq
            self._next_seq += 1
            self._queue.append((seq, payload))
            self._cond.notify()

    def _run(self) -> None:
        while True:
            with self._cond:
                while not self._queue:
                    self._cond.wait()
                batch_size = min(len(self._queue), 50)
                batch = [self._queue[i] for i in range(batch_size)]

            body = json.dumps(
                {
                    "from": NODE_ID,
                    "items": [{"seq": seq, "payload": payload} for seq, payload in batch],
                }
            ).encode()

            delivered = False
            conn = None
            try:
                conn = http.client.HTTPConnection(self.host, self.port, timeout=0.8)
                conn.request(
                    "POST",
                    "/internal/channel",
                    body=body,
                    headers={"Content-Type": "application/json"},
                )
                resp = conn.getresponse()
                resp.read()
                if resp.status == 200:
                    delivered = True
            except Exception:
                delivered = False
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass

            if delivered:
                with self._cond:
                    for _ in range(batch_size):
                        self._queue.popleft()
            else:
                time.sleep(0.1)


class NodeState:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.channels = {
            pid: PeerChannel(pid, host, port) for pid, (host, port) in PEERS.items()
        }
        self._last_seq: dict[str, int] = {pid: 0 for pid in PEERS}

        # Parts 1-3: Chat, Lamport clock, Vector clock, Causal delivery
        self._lamport = 0
        self._vc: dict[str, int] = {}
        self._log: list[dict] = []
        self._delivered_counts: dict[str, int] = {}
        self._pending_chat: list[dict] = []
        self._seen_chat_ids: set[str] = set()
        self._chat_seq = 0

        # Part 4: Replicated KV store
        self._kv: dict[str, list[dict]] = {}
        self._kv_counter: dict[str, int] = {}

        # Part 6: Bank accounts and Chandy-Lamport snapshots
        self._balance = 1000
        self._snapshots: dict[str, dict] = {}

    def _broadcast(self, payload: dict) -> None:
        for ch in self.channels.values():
            ch.enqueue(payload)

    # --- Parts 1-3: Chat ---

    def say(self, text: str) -> dict:
        with self._lock:
            self._lamport += 1
            self._vc[NODE_ID] = self._vc.get(NODE_ID, 0) + 1
            seen = dict(self._delivered_counts)
            self._chat_seq += 1
            msg_id = f"{NODE_ID}:{self._chat_seq}"
            msg_vc = dict(self._vc)

            entry = {
                "text": text,
                "from": NODE_ID,
                "lamport": self._lamport,
                "vc": msg_vc,
            }
            self._log.append(entry)
            self._delivered_counts[NODE_ID] = self._delivered_counts.get(NODE_ID, 0) + 1
            self._seen_chat_ids.add(msg_id)

            self._broadcast(
                {
                    "type": "chat",
                    "id": msg_id,
                    "text": text,
                    "from": NODE_ID,
                    "lamport": self._lamport,
                    "vc": msg_vc,
                    "seen": seen,
                }
            )
            return entry

    def get_log(self) -> list[dict]:
        with self._lock:
            return [
                {
                    "text": m["text"],
                    "from": m["from"],
                    "lamport": m["lamport"],
                    "vc": dict(m["vc"]),
                }
                for m in self._log
            ]

    def _can_deliver(self, payload: dict) -> bool:
        return all(
            self._delivered_counts.get(node, 0) >= count
            for node, count in payload["seen"].items()
        )

    def _deliver_chat(self, payload: dict) -> None:
        self._lamport = max(self._lamport, payload["lamport"]) + 1
        for node, count in payload["vc"].items():
            if count > self._vc.get(node, 0):
                self._vc[node] = count
        self._vc[NODE_ID] = self._vc.get(NODE_ID, 0) + 1

        self._log.append(
            {
                "text": payload["text"],
                "from": payload["from"],
                "lamport": payload["lamport"],
                "vc": dict(payload["vc"]),
            }
        )
        sender = payload["from"]
        self._delivered_counts[sender] = self._delivered_counts.get(sender, 0) + 1

    def _on_chat(self, payload: dict) -> None:
        msg_id = payload["id"]
        if msg_id in self._seen_chat_ids:
            return
        self._seen_chat_ids.add(msg_id)
        self._pending_chat.append(payload)

        progressed = True
        while progressed:
            progressed = False
            remaining = []
            for p in self._pending_chat:
                if self._can_deliver(p):
                    self._deliver_chat(p)
                    progressed = True
                else:
                    remaining.append(p)
            self._pending_chat = remaining

    # --- Part 4: Replicated KV Store ---

    def get_kv(self, key: str) -> list[dict]:
        with self._lock:
            return [
                {"value": v["value"], "vc": dict(v["vc"])}
                for v in self._kv.get(key, [])
            ]

    def put_kv(self, key: str, value: str, context: dict | None) -> dict:
        with self._lock:
            ctx = {k: int(v) for k, v in (context or {}).items() if int(v) > 0}
            next_c = max(ctx.get(NODE_ID, 0), self._kv_counter.get(key, 0)) + 1
            self._kv_counter[key] = next_c
            new_vc = dict(ctx)
            new_vc[NODE_ID] = next_c

            self._merge_kv(key, value, new_vc)
            self._broadcast(
                {"type": "kv", "key": key, "value": value, "vc": new_vc}
            )
            return {"value": value, "vc": new_vc}

    def _merge_kv(self, key: str, value: str, vc: dict[str, int]) -> None:
        clean_vc = {k: int(v) for k, v in vc.items() if int(v) > 0}
        versions = self._kv.setdefault(key, [])
        for existing in versions:
            if vc_compare(clean_vc, existing["vc"]) in ("before", "equal"):
                return
        versions[:] = [
            v for v in versions if vc_compare(v["vc"], clean_vc) != "before"
        ]
        versions.append({"value": value, "vc": clean_vc})

    # --- Part 6: Bank & Chandy-Lamport Snapshot ---

    def get_balance(self) -> int:
        with self._lock:
            return self._balance

    def transfer(self, to: str, amount: int) -> dict:
        with self._lock:
            if to == NODE_ID:
                return {"balance": self._balance}
            self._balance -= amount
            self.channels[to].enqueue(
                {"type": "transfer", "from": NODE_ID, "amount": amount}
            )
            return {"balance": self._balance}

    def start_snapshot(self) -> dict:
        sid = f"{NODE_ID}-{uuid.uuid4().hex[:8]}"
        with self._lock:
            self._init_snapshot(sid, sender_id=None)
        return {"id": sid}

    def get_snapshot(self, sid: str) -> dict | None:
        with self._lock:
            snap = self._snapshots.get(sid)
            if snap is None:
                return None
            return {
                "done": snap["done"],
                "balance": snap["balance"],
                "in_flight": {k: list(v) for k, v in snap["in_flight"].items()},
            }

    def _init_snapshot(self, sid: str, sender_id: str | None) -> None:
        recording = set(PEERS.keys())
        if sender_id is not None:
            recording.discard(sender_id)
        self._snapshots[sid] = {
            "balance": self._balance,
            "in_flight": {p: [] for p in PEERS},
            "recording": recording,
            "done": len(recording) == 0,
        }
        self._broadcast({"type": "marker", "id": sid, "from": NODE_ID})

    def _on_transfer(self, sender_id: str, amount: int) -> None:
        self._balance += amount
        for snap in self._snapshots.values():
            if sender_id in snap["recording"]:
                snap["in_flight"][sender_id].append(amount)

    def _on_marker(self, sender_id: str, sid: str) -> None:
        if sid not in self._snapshots:
            self._init_snapshot(sid, sender_id=sender_id)
        else:
            snap = self._snapshots[sid]
            snap["recording"].discard(sender_id)
            if not snap["recording"]:
                snap["done"] = True

    # --- Internal FIFO channel delivery ---

    def receive_channel(self, sender_id: str, items: list[dict]) -> None:
        with self._lock:
            for item in items:
                seq = item["seq"]
                if seq <= self._last_seq.get(sender_id, 0):
                    continue
                self._last_seq[sender_id] = seq
                payload = item["payload"]
                kind = payload["type"]
                if kind == "chat":
                    self._on_chat(payload)
                elif kind == "kv":
                    self._merge_kv(payload["key"], payload["value"], payload["vc"])
                elif kind == "transfer":
                    self._on_transfer(sender_id, payload["amount"])
                elif kind == "marker":
                    self._on_marker(sender_id, payload["id"])


STATE = NodeState()


class ReusableThreadingHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True


class Handler(BaseHTTPRequestHandler):
    def reply(self, status: int, body: dict) -> None:
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self) -> dict:
        length = int(self.headers.get("Content-Length", 0))
        return json.loads(self.rfile.read(length) or "{}")

    def _path(self) -> str:
        return urllib.parse.urlsplit(self.path).path

    def do_GET(self) -> None:
        path = self._path()
        if path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if path == "/log":
            return self.reply(200, {"messages": STATE.get_log()})
        if path.startswith("/kv/"):
            key = urllib.parse.unquote(path[len("/kv/"):])
            return self.reply(200, {"versions": STATE.get_kv(key)})
        if path == "/balance":
            return self.reply(200, {"balance": STATE.get_balance()})
        if path.startswith("/snapshot/"):
            sid = urllib.parse.unquote(path[len("/snapshot/"):])
            snap = STATE.get_snapshot(sid)
            if snap is None:
                return self.reply(404, {"error": "unknown snapshot"})
            return self.reply(200, snap)
        self.reply(404, {"error": "not found"})

    def do_POST(self) -> None:
        path = self._path()
        if path == "/say":
            data = self.body()
            return self.reply(200, STATE.say(data["text"]))
        if path == "/transfer":
            data = self.body()
            return self.reply(200, STATE.transfer(data["to"], int(data["amount"])))
        if path == "/snapshot":
            return self.reply(200, STATE.start_snapshot())
        if path == "/internal/channel":
            data = self.body()
            STATE.receive_channel(data["from"], data["items"])
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def do_PUT(self) -> None:
        path = self._path()
        if path.startswith("/kv/"):
            key = urllib.parse.unquote(path[len("/kv/"):])
            data = self.body()
            return self.reply(200, STATE.put_kv(key, data["value"], data.get("context")))
        self.reply(404, {"error": "not found"})

    def log_message(self, *args) -> None:
        pass


if __name__ == "__main__":
    ReusableThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
