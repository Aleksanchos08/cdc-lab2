import json
import os
import time
import uuid
import queue
import threading
import urllib.request
import urllib.error

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = os.environ["PEERS"].split(",")

lamport_clock = 0
messages = []
seen_ids = set()
pending = []
kv_store = {}
kv_seen_ids = set()
kv_clock = 0
balance = 1000
transfer_seen_ids = set()
snapshots = {}

all_nodes = [NODE_ID] + [peer.split(":")[0] for peer in PEERS]

vector_clock = {node: 0 for node in all_nodes}

seen = {node: 0 for node in all_nodes}

lock = threading.Lock()

outgoing = {
    peer: queue.Queue()
    for peer in PEERS
}


def can_deliver(message):
    sender = message["from"]
    required = message["seen"]

    if required.get(sender, 0) != seen.get(sender, 0) + 1:
        return False

    for node, count in required.items():
        if node != sender and seen.get(node, 0) < count:
            return False

    return True


def deliver(message):
    global lamport_clock

    sender = message["from"]
    vc = message["vc"]

    lamport_clock = max(
        lamport_clock,
        message["lamport"]
    ) + 1

    for node in vector_clock:
        vector_clock[node] = max(
            vector_clock[node],
            vc.get(node, 0)
        )

    vector_clock[NODE_ID] += 1

    seen[sender] = seen.get(sender, 0) + 1

    messages.append(message)


def process_pending():
    changed = True

    while changed:
        changed = False

        for message in pending[:]:
            if can_deliver(message):
                deliver(message)
                pending.remove(message)
                changed = True

def dominates(a, b):
    greater = False

    for node, count in b.items():
        if a.get(node, 0) < count:
            return False
    for node, count in a.items():
        if count > b.get(node, 0):
            greater = True
    return greater

def apply_version(key, version):
    current = kv_store.setdefault(key, [])

    for old in current:
        old_vc = old["vc"]
        new_vc = version["vc"]

        if dominates(old_vc, new_vc) or old_vc == new_vc:
            return

    current[:] = [
        old for old in current
        if not dominates(version["vc"], old["vc"])
    ]

    current.append(version)

def begin_snapshot(sid, marker_sender=None):
    incoming = {
        peer.split(":")[0]
        for peer in PEERS
    }
    recording = set(incoming)

    if marker_sender is not None:
        recording.discard(marker_sender)

    snapshots[sid] = {
        "balance": balance,
        "in_flight": {
            node: []
            for node in incoming
        },
        "recording": recording,
        "done": len(recording) == 0
    }

    marker = {
        "type": "marker",
        "id": sid,
        "from": NODE_ID
    }

    for peer in PEERS:
        outgoing[peer].put(marker)

class Handler(BaseHTTPRequestHandler):

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        length = int(self.headers.get("Content-Length", 0))
        return json.loads(self.rfile.read(length) or b"{}")

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})

        if self.path == "/balance":
            with lock:
                current_balance = balance
            return self.reply(200, {"balance": current_balance})

        if self.path.startswith("/snapshot/"):
            sid = self.path[len("/snapshot/"):]

            with lock:
                if sid not in snapshots:
                    return self.reply(404, {"error": "snapshot not found"})
                snapshot = snapshots[sid]

                result = {
                    "done": snapshot["done"],
                    "balance": snapshot["balance"],
                    "in_flight": {
                        node : list(amounts)
                        for node, amounts in snapshot["in_flight"].items()
                    }
                }
            return self.reply(200, result)

        if self.path == "/log":
            with lock:
                result = list(messages)

            return self.reply(200, {"messages": result})

        if self.path.startswith("/kv/"):
            key = self.path[len("/kv/"):]

            with lock:
                versions = [
                    {
                        "value": v["value"],
                        "vc": dict(v["vc"])
                    }
                    for v in kv_store.get(key, [])
                ]

            return self.reply(200, {"versions": versions})

        return self.reply(404, {"error": "not found"})

    def do_POST(self):
        global lamport_clock, balance

        if self.path == "/transfer":
            data = self.body()
            target = data["to"]
            amount = data["amount"]
            peer = next(
                (
                    p for p in PEERS
                    if p.split(":")[0] == target
                ),
                None
            )
            if peer is None:
                return self.reply(400, {"error": "unknown target"})

            with lock:
                balance -= amount
                transfer = {
                    "type": "transfer",
                    "id": str(uuid.uuid4()),
                    "from": NODE_ID,
                    "amount": amount
                }
                outgoing[peer].put(transfer)
            return self.reply(200, {"ok": True})

        if self.path == "/snapshot":
            sid = str(uuid.uuid4())

            with lock:
                begin_snapshot(sid)

            return self.reply(200, {"id": sid})

        if self.path == "/say":
            data = self.body()
            text = data["text"]

            with lock:
                lamport_clock += 1
                vector_clock[NODE_ID] += 1
                seen[NODE_ID] += 1

                message = {
                    "id": str(uuid.uuid4()),
                    "text": text,
                    "from": NODE_ID,
                    "lamport": lamport_clock,
                    "vc": dict(vector_clock),
                    "seen": dict(seen)
                }

                messages.append(message)
                seen_ids.add(message["id"])
                process_pending()

            for peer in PEERS:
                outgoing[peer].put(message)

            return self.reply(200, {"ok": True})

        if self.path == "/receive":
            message = self.body()

            if message.get("type") == "transfer":
                with lock:
                    if message["id"] not in transfer_seen_ids:
                        transfer_seen_ids.add(message["id"])
                        sender = message["from"]
                        amount = message["amount"]

                        for snapshot in snapshots.values():
                            if sender in snapshot["recording"]:
                                snapshot["in_flight"][sender].append(amount)
                        balance += amount
                return self.reply(200, {"ok": True})

            if message.get("type") == "marker":
                sid = message["id"]
                sender = message["from"]

                with lock:
                    if sid not in snapshots:
                        begin_snapshot(sid, sender)
                    else:
                        snapshot = snapshots[sid]
                        snapshot["recording"].discard(sender)
                        snapshot["done"] = len(snapshot["recording"]) == 0
                return self.reply(200, {"ok": True})
            if message.get("type") == "kv":
                with lock:
                    if message["id"] not in kv_seen_ids:
                        kv_seen_ids.add(message["id"])
                        apply_version(message["key"], message["version"])

                return self.reply(200, {"ok": True})

            with lock:
                if message["id"] not in seen_ids:
                    seen_ids.add(message["id"])

                    if can_deliver(message):
                        deliver(message)
                        process_pending()
                    else:
                        pending.append(message)

            return self.reply(200, {"ok": True})

        return self.reply(404, {"error": "not found"})

    def do_PUT(self):
        global kv_clock

        if not self.path.startswith("/kv/"):
            return self.reply(404, {"error": "not found"})

        key = self.path[len("/kv/"):]
        data = self.body()

        value = data["value"]
        context = data.get("context", {})

        with lock:
            kv_clock = max(
                kv_clock,
                context.get(NODE_ID, 0)
            ) + 1

            version = {
                "value": value,
                "vc": dict(context)
            }

            version["vc"][NODE_ID] = kv_clock

            apply_version(key, version)

            replication = {
                "type": "kv",
                "id": str(uuid.uuid4()),
                "key": key,
                "version": version
            }

            kv_seen_ids.add(replication["id"])

        for peer in PEERS:
            outgoing[peer].put(replication)

        return self.reply(200, {"ok": True})

    def log_message(self, *args):
        pass


def sender(peer):
    url = "http://" + peer + "/receive"

    while True:
        message = outgoing[peer].get()

        while True:
            try:
                data = json.dumps(message).encode()

                request = urllib.request.Request(
                    url,
                    data=data,
                    headers={"Content-Type": "application/json"},
                    method="POST"
                )

                with urllib.request.urlopen(request, timeout=1) as response:
                    if response.status == 200:
                        break

            except (OSError, urllib.error.URLError):
                pass

            time.sleep(0.2)


for peer in PEERS:
    threading.Thread(
        target=sender,
        args=(peer,),
        daemon=True
    ).start()


ThreadingHTTPServer(
    ("0.0.0.0", 8000),
    Handler
).serve_forever()
