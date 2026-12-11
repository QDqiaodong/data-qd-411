# Live detector batching

A local TCP service accepts JSON lines with signed 16-bit detector samples. `offer` appends a sample, returning a completed batch when full. `flush` releases a partial batch. `resize` updates the generation and batch size using compare-and-set. A partial batch holds its original size until completion. Each session has its own batch counter and at most 64 samples; disconnected partial batches are lost. Clients and operators use a trusted loopback service.

Python 3.11 standard library. The synthetic demo completes `[11,12,13]` under generation 0 and `[21,22]` under generation 1 on the same connection, rejecting a stale change.

```sh
python3 -B -m unittest -v
python3 -B demo.py
python3 -B batcher.py --port 7700
```
