"""One node of the chat. Three copies of this program run as node-a, node-b and node-c."""
import http.client
import json
import os
import queue
import signal
import sys
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]                 # e.g. "node-a"
PEERS = os.environ["PEERS"].split(",")          # e.g. ["node-b:8000", "node-c:8000"]

lock = threading.Lock()                         # only one thread at a time may use the data below
lamport = 0                                     # Lamport clock of this node
vc = {NODE_ID: 0}                               # vector clock: node -> how many of its events we know about
log = []                                        # chat messages in the order this node shows them
in_log = {}                                     # node -> how many of its messages are in our log
waiting = []                                    # messages that came too early: something before them is missing
seen_ids = set()                                # ids of all messages we got (shown or waiting), to find duplicates
store = {}                                      # key -> list of versions {"value": ..., "vc": ...}
my_writes = {}                                  # key -> the last counter this node used for this key
outbox = {peer: queue.Queue() for peer in PEERS}    # requests waiting to be sent, one queue per peer


# ----------------------------------------------------------------------------- talking to the other nodes

def send_to_all(path, body):
    """Put the request into the queue of every peer. The sender threads do the real sending."""
    for peer in PEERS:
        outbox[peer].put((path, body))


def sender(peer):
    """Background thread, one per peer: send its queue in order, repeat each request until it arrives."""
    while True:
        path, body = outbox[peer].get()         # sleeps here while the queue is empty
        while not post(peer, path, body):
            time.sleep(0.2)                     # peer cannot be reached: try the same request again


def post(peer, path, body):
    """One try. True if the peer answered 200."""
    conn = http.client.HTTPConnection(peer, timeout=1)      # a cut network hangs, so wait 1 second at most
    try:
        conn.request("POST", path, json.dumps(body).encode())
        return conn.getresponse().status == 200
    except (OSError, http.client.HTTPException):            # timeout, connection refused, broken answer
        return False
    finally:
        conn.close()


# ----------------------------------------------------------------------------- chat

def say(text):
    """A client wrote a message on this node."""
    global lamport
    with lock:
        lamport += 1                                        # sending is an event
        vc[NODE_ID] += 1
        message = {"id": str(uuid.uuid4()), "text": text, "from": NODE_ID, "lamport": lamport,
                   "vc": dict(vc), "seen": dict(in_log)}    # dict(...) is a copy: our data will change later
        seen_ids.add(message["id"])
        add_to_log(message)
        send_to_all("/message", message)


def receive(message):
    """Another node sent us its message. Show it now, or keep it until nothing before it is missing."""
    with lock:
        if message["id"] in seen_ids:                       # a repeated copy is not an event: ignore it
            return
        seen_ids.add(message["id"])
        waiting.append(message)
        i = 0
        while i < len(waiting):
            if nothing_missing(waiting[i]):
                show(waiting.pop(i))
                i = 0                                       # others may have waited for this one: start again
            else:
                i += 1


def nothing_missing(message):
    """True if we have at least as many messages from every node as the sender had when it wrote this one."""
    return covers(in_log, message["seen"])


def covers(x, y):
    """True if x knows everything that y knows: no counter in y is larger than the same counter in x."""
    for node, count in y.items():
        if x.get(node, 0) < count:
            return False
    return True


def show(message):
    """Put a message from another node into the log. Only now it counts as received."""
    global lamport
    lamport = max(lamport, message["lamport"]) + 1          # receiving is an event
    for node, count in message["vc"].items():
        vc[node] = max(vc.get(node, 0), count)              # learn what the sender knew
    vc[NODE_ID] += 1
    add_to_log(message)


def add_to_log(message):
    log.append(message)
    in_log[message["from"]] = in_log.get(message["from"], 0) + 1


# ----------------------------------------------------------------------------- key-value store

def write(key, value, context):
    """A client wrote a value on this node. context is the clock of what the client has read before."""
    with lock:
        my_writes[key] = max(my_writes.get(key, 0), context.get(NODE_ID, 0)) + 1    # never use a counter twice
        version = {"value": value, "vc": {**context, NODE_ID: my_writes[key]}}
        add_version(key, version)
        send_to_all("/replicate", {"key": key, "version": version})


def add_version(key, new):
    """Add a version from a client or from another node. Newer replaces older, a conflict keeps both."""
    versions = store.get(key, [])
    for old in versions:
        if covers(old["vc"], new["vc"]):                    # we already have this version or a newer one
            return
    store[key] = [old for old in versions if not covers(new["vc"], old["vc"])] + [new]


# ----------------------------------------------------------------------------- HTTP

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
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if self.path == "/log":
            with lock:
                messages = [{"text": m["text"], "from": m["from"], "lamport": m["lamport"], "vc": m["vc"]}
                            for m in log]
            return self.reply(200, {"messages": messages})
        if self.path.startswith("/kv/"):
            with lock:
                versions = store.get(self.path.removeprefix("/kv/"), [])
            return self.reply(200, {"versions": versions})
        self.reply(404, {"error": "not found"})

    def do_POST(self):
        if self.path == "/say":                             # from a client
            say(self.body()["text"])
            return self.reply(200, {"ok": True})
        if self.path == "/message":                         # from another node
            receive(self.body())
            return self.reply(200, {"ok": True})
        if self.path == "/replicate":                       # from another node
            body = self.body()
            with lock:
                add_version(body["key"], body["version"])
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        if self.path.startswith("/kv/"):                    # from a client
            body = self.body()
            write(self.path.removeprefix("/kv/"), body["value"], body.get("context", {}))
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


signal.signal(signal.SIGTERM, lambda *args: sys.exit(0))      # "docker stop" sends SIGTERM: exit at once
for p in PEERS:
    threading.Thread(target=sender, args=(p,), daemon=True).start()
ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
