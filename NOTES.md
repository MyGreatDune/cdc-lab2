

Team: Amirkhan Oral

**How to run my image:**

`compose.yml` starts three copies of the image: node-a, node-b and node-c on ports 8001, 8002 and 8003.

```bash
IMAGE=ghcr.io/mygreatdune/cdc-lab2:c9dd83353cde016a35a1b0e0113b7654087aa452 docker compose up -d
curl -X POST localhost:8001/say -d '{"text": "hi"}'    # write on node-a
curl localhost:8002/log                                # read on node-b
docker compose down
```

On a MacOS, add `DOCKER_DEFAULT_PLATFORM=linux/amd64` before `docker compose up -d`.

**One design decision and why:**

Every node has one queue and one background thread for each peer. A request from a client only puts the
message into the queues, so the client gets an answer at once, even when the network is cut. The thread sends
its queue in order and repeats each message until the peer answers 200. I use a separate thread for each peer,
because when node-c is cut off, node-b must still get its messages without delay.

**One bug I had, how I found it, and a link to the commit that fixed it:**

The nodes did not react to `docker stop`. I started the three nodes by hand, and `docker compose down` took
about 4 seconds. Then `docker compose ps -a` showed `Exited (137)`: Docker had waited and then killed the program.
Python runs as process 1 in the container, and Linux does not stop process 1 on SIGTERM if the program has no
handler for this signal. I added a handler. Now the nodes stop in 0.2 seconds with exit code 0.

Fix: https://github.com/MyGreatDune/cdc-lab2/commit/c9dd83353cde016a35a1b0e0113b7654087aa452
