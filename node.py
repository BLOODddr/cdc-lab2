"""One node: chat with Lamport and vector clocks, causal delivery, replicated store, snapshot.

All traffic between nodes goes through one FIFO, exactly-once channel per peer. One lock protects all state.
"""
import json
import os
import threading
import time
import uuid
from collections import deque
from http.client import HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote
from urllib.request import Request, urlopen

NODE_ID = os.environ["NODE_ID"]                 # e.g. "node-a"
PEERS = os.environ["PEERS"].split(",")          # e.g. ["node-b:8000", "node-c:8000"]
ADDRESS = {p.split(":")[0]: p for p in PEERS}   # "node-b" -> "node-b:8000"
NODES = [NODE_ID, *ADDRESS]

lock = threading.RLock()

# Channels
outbox = {p: deque() for p in ADDRESS}          # not yet acknowledged, oldest first
ready = {p: threading.Condition(lock) for p in ADDRESS}
next_seq = {p: 1 for p in ADDRESS}              # number of the next message to p
last_seq = {p: 0 for p in ADDRESS}              # number of the last message processed from p

# Chat
lamport = 0
vc = {n: 0 for n in NODES}
log = []
delivered = {n: 0 for n in NODES}               # messages from each node that are in the log
waiting = []                                    # received, but something before them is missing

# Store
store = {}                                      # key -> list of {"value", "vc"}
writes = {}                                     # key -> highest own counter used

# Bank and snapshots
balance = 1000
snapshots = {}                                  # id -> {"balance", "in_flight", "open"}


def send(peer, kind, body):
    """Queue a message for one peer. The caller holds the lock."""
    outbox[peer].append({"seq": next_seq[peer], "kind": kind, "body": body})
    next_seq[peer] += 1
    ready[peer].notify()


def broadcast(kind, body):
    for peer in ADDRESS:
        send(peer, kind, body)


def sender(peer):
    """Send the oldest messages until the peer acknowledges them. Only one thread per peer keeps the order."""
    while True:
        with lock:
            while not outbox[peer]:
                ready[peer].wait()
            batch = list(outbox[peer])[:100]
        data = json.dumps({"from": NODE_ID, "messages": batch}).encode()
        try:
            req = Request(f"http://{ADDRESS[peer]}/internal", data, {"Content-Type": "application/json"})
            with urlopen(req, timeout=1):
                pass
        except (OSError, HTTPException):
            time.sleep(0.2)                     # unreachable: try the same messages again
            continue
        with lock:
            for _ in batch:
                outbox[peer].popleft()


def receive(source, messages):
    with lock:
        for m in messages:
            if m["seq"] != last_seq[source] + 1:
                continue                        # duplicate: the acknowledgement was lost
            last_seq[source] = m["seq"]
            HANDLERS[m["kind"]](source, m["body"])


# ---------- chat (Parts 1-3) ----------

def say(text):
    global lamport
    with lock:
        lamport += 1
        vc[NODE_ID] += 1
        message = {"text": text, "from": NODE_ID, "lamport": lamport, "vc": dict(vc)}
        broadcast("chat", {"message": message, "seen": dict(delivered)})
        log.append(message)
        delivered[NODE_ID] += 1


def on_chat(source, body):
    waiting.append(body)
    deliver_waiting()


def deliver_waiting():
    """Show every waiting message whose earlier messages are all in the log."""
    global lamport
    while True:
        for item in waiting:
            if all(delivered[n] >= count for n, count in item["seen"].items()):
                break
        else:
            return
        waiting.remove(item)
        message = item["message"]
        lamport = max(lamport, message["lamport"]) + 1
        for n, count in message["vc"].items():
            vc[n] = max(vc[n], count)
        vc[NODE_ID] += 1
        log.append(message)
        delivered[message["from"]] += 1


# ---------- replicated store (Part 4) ----------

def not_after(x, y):
    """True if clock x is before clock y or equal to it."""
    return all(count <= y.get(n, 0) for n, count in x.items())


def add_version(key, new):
    versions = store.get(key, [])
    if any(not_after(new["vc"], v["vc"]) for v in versions):
        return                                  # we already have this version or a newer one
    store[key] = [v for v in versions if not not_after(v["vc"], new["vc"])] + [new]


def put(key, value, context):
    with lock:
        writes[key] = max(writes.get(key, 0), context.get(NODE_ID, 0)) + 1
        version = {"value": value, "vc": {**context, NODE_ID: writes[key]}}
        add_version(key, version)
        broadcast("kv", {"key": key, "version": version})


def on_kv(source, body):
    add_version(body["key"], body["version"])


# ---------- bank and snapshot (Part 6) ----------

def transfer(to, amount):
    global balance
    if to == NODE_ID:
        return
    with lock:
        balance -= amount
        send(to, "money", amount)


def on_money(source, amount):
    global balance
    balance += amount
    for snap in snapshots.values():
        if source in snap["open"]:              # sent before the marker: it was in flight
            snap["in_flight"][source].append(amount)


def record(snapshot_id):
    """Record own state, then send a marker on every channel. The caller holds the lock."""
    snapshots[snapshot_id] = {"balance": balance, "in_flight": {p: [] for p in ADDRESS}, "open": set(ADDRESS)}
    broadcast("marker", snapshot_id)


def on_marker(source, snapshot_id):
    if snapshot_id not in snapshots:
        record(snapshot_id)
    snapshots[snapshot_id]["open"].discard(source)


HANDLERS = {"chat": on_chat, "kv": on_kv, "money": on_money, "marker": on_marker}


# ---------- HTTP ----------

class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def do_GET(self):
        with lock:                              # build the answer under the lock, send it outside
            status, answer = 200, None
            if self.path == "/health":
                answer = {"node": NODE_ID}
            elif self.path == "/log":
                answer = {"messages": list(log)}
            elif self.path == "/balance":
                answer = {"balance": balance}
            elif self.path.startswith("/kv/"):
                answer = {"versions": list(store.get(unquote(self.path[4:]), []))}
            elif self.path.startswith("/snapshot/") and self.path[10:] in snapshots:
                snap = snapshots[self.path[10:]]
                answer = {"done": not snap["open"], "balance": snap["balance"],
                          "in_flight": {p: list(x) for p, x in snap["in_flight"].items()}}
            else:
                status, answer = 404, {"error": "not found"}
        self.reply(status, answer)

    def do_POST(self):
        body = self.body()
        answer = {}
        if self.path == "/internal":
            receive(body["from"], body["messages"])
        elif self.path == "/say":
            say(body["text"])
        elif self.path == "/transfer":
            transfer(body["to"], body["amount"])
        elif self.path == "/snapshot":
            answer = {"id": uuid.uuid4().hex}
            with lock:
                record(answer["id"])
        else:
            return self.reply(404, {"error": "not found"})
        self.reply(200, answer)

    def do_PUT(self):
        if not self.path.startswith("/kv/"):
            return self.reply(404, {"error": "not found"})
        body = self.body()
        put(unquote(self.path[4:]), body["value"], body.get("context") or {})
        self.reply(200, {})

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    request_queue_size = 128


for peer in ADDRESS:
    threading.Thread(target=sender, args=(peer,), daemon=True).start()
Server(("0.0.0.0", 8000), Handler).serve_forever()
