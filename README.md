# Live detector batching

A local TCP service accepts JSON lines with signed 16-bit detector samples. `offer` appends a sample, returning a completed batch when full. `flush` releases a partial batch. `resize` updates the generation and batch size using compare-and-set. A partial batch holds its original size until completion. Each session has its own batch counter and at most 64 samples; disconnected partial batches are lost. Clients and operators use a trusted loopback service.

Python 3.11 standard library. The synthetic demo completes `[11,12,13]` under generation 0 and `[21,22]` under generation 1 on the same connection, rejecting a stale change.

```sh
python3 -B -m unittest -v
python3 -B demo.py
python3 -B batcher.py --port 7700
```

## Upgradeable mode

Pass `--upgradeable` to keep serving the same JSON-line protocol while the
executing process can be replaced without dropping any TCP stream. With
`--port 0` the service prints its chosen port on the first stdout line:

```sh
python3 -B batcher.py --upgradeable --port 0
# {"port": 41327}
```

The mode serves up to 8 concurrent connections. Per connection it preserves at
most 32 sent-but-unanswered complete requests plus the single incomplete line
after them, and keeps the original 2048-byte line limit. Listening and
connection file descriptors are passed to the successor with `SCM_RIGHTS`, so
the kernel retains every stream, its unread replies, its half-received
request, each partial batch (with its bound generation and size), the samples
in it and the per-connection batch counter.

### Control operations

Any connection may send `status`:

```json
{"op": "status"}
```

It returns the real executing `pid`, the handover number `release`, the
maximum supported batch `capacity`, and the current global `generation` and
`size`. Initial values are `release=0`, `capacity=64`.

An operator replaces the executing process with `handover`. Both fields are
integers and `capacity` must be in 1–64:

```json
{"op": "handover", "expected": 0, "capacity": 32}
```

- `expected` must equal the current `release`, otherwise the reply is
  `{"error": "stale_release"}`. Concurrent handovers carrying the same number
  can succeed at most once.
- If the global batch size or the bound size of any open partial batch exceeds
  the target capacity, the reply is
  `{"error": "capacity_conflict"}`. The old process, release number, stream
  data and send/receive progress all stay valid; the same release number can
  be retried after the conflict is resolved.
- On success the control reply contains the incremented `release` and the
  successor `pid`. The new process executes sampling on both existing and new
  connections; the old process exits within three seconds of the receipt.
- A generation-matched `resize` above the active capacity also returns
  `capacity_conflict`, leaving the generation and size unchanged.

Every legal command before and after a handover is executed once in its
connection's line order and answered once. Handovers never wait for an idle
connection to finish a half line or for a client to read a backlog, and the
control connection receives the result within three seconds; new clients can
connect on the same port while the switch is in progress.
