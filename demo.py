from contextlib import contextmanager
import json
import socket
from threading import Thread
from batcher import Server


@contextmanager
def running():
    with Server(0) as server:
        thread = Thread(target=server.serve_forever, kwargs={'poll_interval': .02})
        thread.start()
        try:
            yield server.server_address
        finally:
            server.shutdown()
            thread.join()


@contextmanager
def connection(address):
    with socket.create_connection(address, timeout=3) as sock, sock.makefile('rwb') as stream:
        def send(op, **fields):
            stream.write(json.dumps({'op': op, **fields}).encode() + b'\n')
            stream.flush()
            return json.loads(stream.readline())
        yield send


def main():
    with running() as address, connection(address) as send:
        assert send('offer', sample=11)['pending'] == 1
        assert send('resize', expected=0, size=2) == {'generation': 1, 'size': 2}
        assert send('offer', sample=12)['pending'] == 2
        assert send('offer', sample=13)['completed'] == {'batch': 1, 'generation': 0, 'samples': [11, 12, 13]}
        assert 'error' in send('resize', expected=0, size=5)
        assert send('offer', sample=21)['pending'] == 1
        assert send('offer', sample=22)['completed'] == {'batch': 2, 'generation': 1, 'samples': [21, 22]}
        print('Same TCP connection completed [11, 12, 13] at generation 0 and [21, 22] at generation 1')


if __name__ == '__main__':
    main()
