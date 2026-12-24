"""One node of the chat. Three copies of this program run as node-a, node-b and node-c."""
import http.client
import json
import os
import queue
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]                 # e.g. "node-a"
PEERS = os.environ["PEERS"].split(",")          # e.g. ["node-b:8000", "node-c:8000"]

lock = threading.Lock()                         # only one thread at a time may use the data below
lamport = 0                                     # Lamport clock of this node
vc = {NODE_ID: 0}                               # vector clock: node -> how many of its events we know about
log = []                                        # chat messages in the order this node received them
seen_ids = set()                                # ids of all messages in the log, to find duplicates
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
        message = {"id": str(uuid.uuid4()), "text": text, "from": NODE_ID,
                   "lamport": lamport, "vc": dict(vc)}      # dict(vc) is a copy: our clock will change later
        seen_ids.add(message["id"])
        log.append(message)
        send_to_all("/message", message)


def receive(message):
    """Another node sent us its message."""
    global lamport
    with lock:
        if message["id"] in seen_ids:                       # a repeated copy is not an event: ignore it
            return
        lamport = max(lamport, message["lamport"]) + 1      # receiving is an event
        for node, count in message["vc"].items():
            vc[node] = max(vc.get(node, 0), count)          # learn what the sender knew
        vc[NODE_ID] += 1
        seen_ids.add(message["id"])
        log.append(message)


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
        self.reply(404, {"error": "not implemented"})       # TODO: /kv/<key> (Part 4)

    def do_POST(self):
        if self.path == "/say":                             # from a client
            say(self.body()["text"])
            return self.reply(200, {"ok": True})
        if self.path == "/message":                         # from another node
            receive(self.body())
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
        self.reply(404, {"error": "not implemented"})       # TODO: /kv/<key> (Part 4)

    def log_message(self, *args):
        pass


for p in PEERS:
    threading.Thread(target=sender, args=(p,), daemon=True).start()
ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
