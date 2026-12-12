# Live detector batching

A local TCP service accepts JSON lines with signed 16-bit detector samples. `offer` appends a sample, returning a completed batch when full. `flush` releases a partial batch. `resize` updates the generation and batch size using compare-and-set. A partial batch holds its original size until completion. Each session has its own batch counter and at most 64 samples; disconnected partial batches are lost. Clients and operators use a trusted loopback service.

Python 3.11 standard library. The synthetic demo completes `[11,12,13]` under generation 0 and `[21,22]` under generation 1 on the same connection, rejecting a stale change.

```sh
python3 -B -m unittest -v
python3 -B demo.py
python3 -B batcher.py --port 7700
```

## Shared spool mode

`--spool-dir DIR` adds a durable, ordered spool next to the original
protocol, so a standalone QC consumer and an archive consumer can each take
every completed batch independently:

```sh
python3 -B batcher.py --spool-dir /var/lib/batcher --spool-samples 32768 --port 0
# {"port": 41297}
```

`--spool-samples Q` is an integer in 64–32768 (default 32768). It is the
sample-credit budget and must be the same on every restart. A directory is
owned by exactly one service process; a second process on the same directory
refuses to start. `--port 0` prints `{"port": <actual>}` on the first stdout
line. Loopback TCP, the 2048-byte request-line limit and the original
`offer`/`flush`/`resize` replies are unchanged, and `--upgradeable` keeps its
own behaviour.

Every non-empty batch that completes (full, or released by a non-empty
`flush`) enters one global ticket order numbered from 1. Two consumers,
`qc` and `archive`, pull from and confirm that order:

```json
{"op": "pull", "consumer": "qc", "limit": 16}
{"items": [{"ticket": 1, "batch": 1, "generation": 0, "samples": [1, 2, 3]}]}

{"op": "ack", "consumer": "qc", "through": 1}
{"acked": 1}
```

`pull` returns up to `limit` (1–16) unconfirmed items, oldest ticket first,
from the consumer's confirmed position; an empty list means nothing is owed.
`ack` confirms that consumer's prefix through ticket `through` and returns
its current confirmed position; re-reporting at or behind the position does
not advance it. A *new* confirmation must lie within what the same TCP
connection has already pulled, otherwise the reply is
`{"error": "not_pulled"}`. Other malformed `pull`/`ack` arguments return
`{"error": "invalid_request"}`.

A retained batch keeps its credits until *both* consumers have confirmed it.
Each open partial batch reserves its bound whole-batch size, so 64-sample
batches fill a Q=32768 budget with 512 retained batches. A retained batch or
an open partial batch also occupies one of 512 slots. When a new batch would
exceed either limit the reply is `{"error": "spool_full"}` and neither the
sample nor the connection's batch counter advances. A batch already open
keeps filling, or `flush`es early (returning the unused credits) even when
the spool is now full; an empty `flush` still returns a null completion.
Disconnecting returns only that connection's partial-batch reservation.

Confirmed positions, ticket numbers, the policy, and every batch still owed
to either consumer survive a forced kill and a restart on the same directory.
Open partial batches belong to their original TCP connection and are never
carried across a restart.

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
