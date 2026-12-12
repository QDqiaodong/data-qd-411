"""Loopback batching service with a durable, shared spool.

Normal mode extended with ``--spool-dir``/``--spool-samples``: every
completed non-empty batch is appended to one global ticket order that both
``qc`` and ``archive`` consumers may pull independently.  The protocol keeps
the original ``offer``, ``flush`` and ``resize`` replies and adds ``pull`` and
``ack``.
"""
import json
import socketserver

from spool import CONSUMERS, Spool, SpoolError


class SpoolSession:
    """Per-connection batch state plus this connection's pull history."""

    def __init__(self, spool):
        self.spool = spool
        self.samples = []
        self.bound = None
        self.sequence = 0
        # Highest ticket this very connection has pulled per consumer.  An
        # acknowledgement may only cover tickets this stream has seen.
        self.pulled = {consumer: 0 for consumer in CONSUMERS}
        self.detached = False

    # ------------------------------------------------------------------ batch

    def _drain(self):
        if not self.samples:
            return None
        self.sequence += 1
        result = {
            'batch': self.sequence,
            'generation': self.bound[0],
            'samples': self.samples,
        }
        bound = self.bound
        samples = self.samples
        self.samples = []
        self.bound = None
        self.spool.commit(bound, result, samples)
        return result

    def apply(self, obj):
        if not isinstance(obj, dict):
            raise ValueError('expected request object')
        operation = obj.get('op')
        if operation == 'resize':
            return self.spool.resize(obj.get('expected'), obj.get('size'))
        if operation == 'flush':
            return {'completed': self._drain()}
        if operation == 'pull':
            return self._pull(obj.get('consumer'), obj.get('limit'))
        if operation == 'ack':
            return self._ack(obj.get('consumer'), obj.get('through'))
        value = obj.get('sample')
        if operation != 'offer' or type(value) is not int or not -32768 <= value <= 32767:
            raise ValueError('expected signed 16-bit sample')
        if self.bound is None:
            bound = self.spool.try_open()
            if bound is None:
                # Capacity is exhausted: neither the sample nor this
                # connection's batch counter advances.
                return {'error': 'spool_full'}
            self.bound = bound
        self.samples.append(value)
        completed = (self._drain()
                     if len(self.samples) == self.bound[1] else None)
        return {'completed': completed, 'pending': len(self.samples)}

    # ------------------------------------------------------------- consumers

    def _pull(self, consumer, limit):
        if consumer not in CONSUMERS or type(limit) is not int or not 1 <= limit <= 16:
            return {'error': 'invalid_request'}
        items = self.spool.pull(consumer, limit)
        if items:
            self.pulled[consumer] = max(
                self.pulled[consumer], items[-1]['ticket'])
        return {'items': items}

    def _ack(self, consumer, through):
        if consumer not in CONSUMERS or type(through) is not int or through < 0:
            return {'error': 'invalid_request'}
        status, position = self.spool.ack(
            consumer, through, self.pulled[consumer])
        if status == 'not_pulled':
            return {'error': 'not_pulled'}
        return {'acked': position}

    # ----------------------------------------------------------------- detach

    def detach(self):
        """Connection ended: only this stream's half reservation is returned."""
        if self.detached:
            return
        self.detached = True
        if self.bound is not None:
            self.spool.release_half(self.bound[1])
            self.bound = None
            self.samples = []


class SpoolConnection(socketserver.StreamRequestHandler):
    def handle(self):
        session = SpoolSession(self.server.spool)
        try:
            while raw := self.rfile.readline(2049):
                if len(raw) > 2048 or not raw.endswith(b'\n'):
                    self.reply({'error': 'request exceeds limit'})
                    return
                try:
                    result = session.apply(json.loads(raw))
                except (ValueError, RecursionError) as error:
                    result = {'error': str(error)}
                self.reply(result)
        finally:
            session.detach()

    def reply(self, result):
        self.wfile.write(json.dumps(result).encode() + b'\n')


class SpoolServer(socketserver.ThreadingTCPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, port, spool):
        self.spool = spool
        super().__init__(('127.0.0.1', port), SpoolConnection)

    @property
    def port(self):
        return self.server_address[1]


def run_spool(directory, samples, port):
    spool = Spool(directory, samples)
    try:
        with SpoolServer(port, spool) as server:
            if port == 0:
                import sys
                sys.stdout.write(
                    json.dumps({'port': server.port}) + '\n')
                sys.stdout.flush()
            server.serve_forever()
    finally:
        spool.close()


__all__ = ['SpoolServer', 'SpoolSession', 'SpoolError', 'run_spool']
