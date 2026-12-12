"""Live batching of integer detector samples on persistent TCP sessions."""
import argparse
import json
import socketserver
from threading import Lock


class Policy:
    def __init__(self):
        self.state = (0, 3)
        self.lock = Lock()

    def snapshot(self):
        with self.lock:
            return self.state

    def resize(self, expected, size):
        if type(expected) is not int or type(size) is not int or not 1 <= size <= 64:
            raise ValueError('invalid generation or batch size')
        with self.lock:
            if expected != self.state[0]:
                raise ValueError('stale policy')
            self.state = expected + 1, size
            return {'generation': expected + 1, 'size': size}


class Session:
    def __init__(self, policy):
        self.policy = policy
        self.samples = []
        self.bound = None
        self.sequence = 0

    def drain(self):
        if not self.samples:
            return None
        self.sequence += 1
        result = {'batch': self.sequence, 'generation': self.bound[0], 'samples': self.samples}
        self.samples = []
        self.bound = None
        return result

    def apply(self, obj):
        if not isinstance(obj, dict):
            raise ValueError('expected request object')
        operation = obj.get('op')
        if operation == 'resize':
            return self.policy.resize(obj.get('expected'), obj.get('size'))
        if operation == 'flush':
            return {'completed': self.drain()}
        value = obj.get('sample')
        if operation != 'offer' or type(value) is not int or not -32768 <= value <= 32767:
            raise ValueError('expected signed 16-bit sample')
        if self.bound is None:
            self.bound = self.policy.snapshot()
        self.samples.append(value)
        completed = self.drain() if len(self.samples) == self.bound[1] else None
        return {'completed': completed, 'pending': len(self.samples)}


class Connection(socketserver.StreamRequestHandler):
    def handle(self):
        session = Session(self.server.policy)
        while raw := self.rfile.readline(2049):
            if len(raw) > 2048 or not raw.endswith(b'\n'):
                self.reply({'error': 'request exceeds limit'})
                return
            try:
                result = session.apply(json.loads(raw))
            except (ValueError, RecursionError) as error:
                result = {'error': str(error)}
            self.reply(result)

    def reply(self, result):
        self.wfile.write(json.dumps(result).encode() + b'\n')


class Server(socketserver.ThreadingTCPServer):
    daemon_threads = True

    def __init__(self, port):
        self.policy = Policy()
        super().__init__(('127.0.0.1', port), Connection)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--port', type=int, default=7700)
    parser.add_argument('--upgradeable', action='store_true')
    parser.add_argument('--takeover-fd', type=int, default=None)
    parser.add_argument('--spool-dir', default=None)
    parser.add_argument('--spool-samples', type=int, default=32768)
    args = parser.parse_args()
    if args.spool_dir is not None:
        if args.upgradeable or args.takeover_fd is not None:
            parser.error('--spool-dir cannot be combined with --upgradeable')
        if not 64 <= args.spool_samples <= 32768:
            parser.error('--spool-samples must be between 64 and 32768')
        import spool_service

        try:
            spool_service.run_spool(
                args.spool_dir, args.spool_samples, args.port)
        except spool_service.SpoolError as error:
            parser.exit(1, f'{parser.prog}: error: {error}\n')
    elif args.upgradeable or args.takeover_fd is not None:
        import upgrade

        if args.takeover_fd is not None:
            upgrade.take_over(args.takeover_fd)
        else:
            upgrade.run_upgradeable(args.port)
    else:
        with Server(args.port) as server:
            server.serve_forever()
