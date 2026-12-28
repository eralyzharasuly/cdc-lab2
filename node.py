"""Lab 2: logical clocks. Chat with causal order, replicated store, Chandy-Lamport snapshot."""
import json
import os
import threading
import time
import urllib.request
import uuid
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]                              # e.g. "node-a"
PEERS = dict((p.split(":")[0], p) for p in os.environ["PEERS"].split(","))   # {"node-b": "node-b:8000", ...}

lock = threading.Condition()        # one lock protects all the state below

# Channels between nodes: one FIFO queue per peer
outbox = {p: deque() for p in PEERS}
next_seq = {p: 0 for p in PEERS}    # number of the last item queued for this peer
last_seq = {p: 0 for p in PEERS}    # number of the last item handled from this peer

# Chat (Parts 1-3)
lamport = 0
vc = {}                             # vector clock of this node
log = []                            # shown messages
have = {}                           # how many messages from each node are in the log
waiting = []                        # messages that arrived before their causes

# Store (Part 4)
store = {}                          # key -> list of {"value", "vc"}
used = {}                           # key -> last own counter used for this key

# Bank and snapshots (Part 6)
balance = 1000
snapshots = {}                      # id -> {"balance", "in_flight", "open"}


def send(peer, kind, data):
    """Queue an item for a peer. Call only while holding the lock."""
    next_seq[peer] += 1
    outbox[peer].append({"from": NODE_ID, "seq": next_seq[peer], "kind": kind, "data": data})
    lock.notify_all()


def broadcast(kind, data):
    for peer in PEERS:
        send(peer, kind, data)


def sender(peer):
    """Deliver the queue of one peer in order. An item leaves the queue only after the peer confirms it."""
    url = f"http://{PEERS[peer]}/peer"
    while True:
        with lock:
            while not outbox[peer]:
                lock.wait()
            item = outbox[peer][0]
        try:
            req = urllib.request.Request(url, json.dumps(item).encode(), {"Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=1):
                pass
        except OSError:             # network is broken: try the same item again
            time.sleep(0.2)
            continue
        with lock:
            outbox[peer].popleft()


def say(text):
    global lamport
    lamport += 1
    vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
    message = {"text": text, "from": NODE_ID, "lamport": lamport, "vc": dict(vc)}
    broadcast("chat", {**message, "seen": dict(have)})
    log.append(message)
    have[NODE_ID] = have.get(NODE_ID, 0) + 1


def ready(message):
    return all(have.get(node, 0) >= count for node, count in message["seen"].items())


def show(message):
    global lamport
    lamport = max(lamport, message["lamport"]) + 1
    for node, count in message["vc"].items():
        vc[node] = max(vc.get(node, 0), count)
    vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
    log.append({k: message[k] for k in ("text", "from", "lamport", "vc")})
    have[message["from"]] = have.get(message["from"], 0) + 1


def deliver(message):
    waiting.append(message)
    while True:
        message = next((m for m in waiting if ready(m)), None)
        if message is None:
            return
        waiting.remove(message)
        show(message)


def not_after(x, y):
    """True if clock x is before y or equal to it."""
    return all(count <= y.get(node, 0) for node, count in x.items())


def merge(key, new):
    versions = store.get(key, [])
    if any(not_after(new["vc"], old["vc"]) for old in versions):
        return                      # we already have this version or a newer one
    store[key] = [old for old in versions if not not_after(old["vc"], new["vc"])] + [new]


def put(key, value, context):
    clock = dict(context)
    used[key] = max(used.get(key, 0), context.get(NODE_ID, 0)) + 1
    clock[NODE_ID] = used[key]
    version = {"value": value, "vc": clock}
    merge(key, version)
    broadcast("kv", {"key": key, "version": version})


def record(sid):
    """Record own state, start recording all incoming channels, send markers."""
    snapshots[sid] = {"balance": balance, "in_flight": {p: [] for p in PEERS}, "open": set(PEERS)}
    broadcast("marker", {"id": sid})


def receive(item):
    global balance
    source, kind, data = item["from"], item["kind"], item["data"]
    if item["seq"] <= last_seq[source]:
        return                      # duplicate: our answer was lost, so the sender sent it again
    last_seq[source] = item["seq"]
    if kind == "chat":
        deliver(data)
    elif kind == "kv":
        merge(data["key"], data["version"])
    elif kind == "money":
        balance += data["amount"]
        for snap in snapshots.values():
            if source in snap["open"]:
                snap["in_flight"][source].append(data["amount"])
    elif kind == "marker":
        if data["id"] not in snapshots:
            record(data["id"])
        snapshots[data["id"]]["open"].discard(source)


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
        with lock:                  # build the answer under the lock, write it to the network after
            status, answer = 200, None
            if self.path == "/health":
                answer = {"node": NODE_ID}
            elif self.path == "/log":
                answer = {"messages": list(log)}
            elif self.path.startswith("/kv/"):
                answer = {"versions": list(store.get(self.path[4:], []))}
            elif self.path == "/balance":
                answer = {"balance": balance}
            elif self.path.startswith("/snapshot/") and self.path[10:] in snapshots:
                snap = snapshots[self.path[10:]]
                answer = {"done": not snap["open"], "balance": snap["balance"],
                          "in_flight": {p: list(x) for p, x in snap["in_flight"].items()}}
            else:
                status, answer = 404, {"error": "not found"}
        self.reply(status, answer)

    def do_POST(self):
        global balance
        body = self.body()
        with lock:
            status, answer = 200, {}
            if self.path == "/peer":
                receive(body)
            elif self.path == "/say":
                say(body["text"])
            elif self.path == "/transfer" and body.get("to") in PEERS:
                balance -= body["amount"]
                send(body["to"], "money", {"amount": body["amount"]})
            elif self.path == "/snapshot":
                sid = uuid.uuid4().hex
                record(sid)
                answer = {"id": sid}
            else:
                status, answer = 404, {"error": "not found"}
        self.reply(status, answer)

    def do_PUT(self):
        body = self.body()
        if not self.path.startswith("/kv/"):
            return self.reply(404, {"error": "not found"})
        with lock:
            put(self.path[4:], body["value"], body.get("context", {}))
        self.reply(200, {})

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    request_queue_size = 128


for name in PEERS:
    threading.Thread(target=sender, args=(name,), daemon=True).start()
Server(("0.0.0.0", 8000), Handler).serve_forever()
