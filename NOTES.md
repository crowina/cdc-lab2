# Notes

Team: akhmetali (solo)

**How to run my image:**

Pull and run a three-node cluster with Docker Compose using the published image for a commit SHA:

```bash
docker pull ghcr.io/crowina/cdc-lab2:<commit-sha>
IMAGE=ghcr.io/crowina/cdc-lab2:<commit-sha> docker compose up
```

Or run a single node directly:

```bash
docker run --rm -p 8001:8000 \
  -e NODE_ID=node-a \
  -e PEERS="node-b:8000,node-c:8000" \
  ghcr.io/crowina/cdc-lab2:<commit-sha>
```

The node listens on port `8000` and exposes `/health`, `/say`, `/log`, `/kv/<key>`, `/balance`, `/transfer`, `/snapshot`, and `/snapshot/<id>`.

**One design decision and why:**

I used one persistent background sender thread and a sequence-numbered FIFO queue per peer (`PeerChannel` in `node.py`) with batched HTTP POSTs to `/internal/channel`, instead of spawning a new thread per message or retry.

1. **Bounded threads under partitions:** `compose.yml` sets `pids_limit: 256`. With one thread per peer (two background threads total), long partitions or heavy traffic bursts in Part 5 cannot exhaust process limits.
2. **Strict FIFO channels for Chandy-Lamport:** Every peer link assigns monotonically increasing sequence numbers and the receiver ignores `seq <= last_seq[sender]`. Because transfers and snapshot markers share the same FIFO queue and are enqueued under the same lock that mutates local balance/snapshot state, a transfer sent before a marker is guaranteed to arrive before that marker even across a network partition.
3. **Fast client responses:** Client handlers mutate local state, enqueue to peer queues without blocking on network I/O, and return immediately. Background senders use a `0.8s` HTTP timeout with `0.1s` retry backoff so blackholed links (`ip neigh`) never stall client requests or healthy peer links.

**One bug I had, how I found it, and a link to the commit that fixed it:**

During initial implementation of the replicated KV store and causal delivery, two subtle edge cases had to be handled carefully: (1) ensuring a node never reuses the same per-key vector clock counter even when a client sends an empty or stale `context`, tracked via a monotonic `_kv_counter[key]` alongside `context`, and (2) ensuring causal `seen` counts are captured *before* incrementing the sender's own `delivered_counts` so receivers do not deadlock waiting for the message itself. Both were caught while verifying Parts 3–5 against partition and chaos tests and fixed in the main implementation commit: https://github.com/crowina/cdc-lab2/commit/6ebf246
