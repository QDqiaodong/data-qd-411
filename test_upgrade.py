"""End-to-end tests for the upgradeable handover service."""
import json
import os
import signal
import socket
import subprocess
import sys
import time
import unittest

SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                      'batcher.py')


def _wait_for(predicate, timeout=5.0, message='condition not met'):
    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        try:
            value = predicate()
            if value:
                return value
        except Exception as error:  # pragma: no cover - retry helper
            last_error = error
        time.sleep(0.02)
    raise AssertionError(f'{message}: {last_error}')


class UpgradeHarness:
    def __init__(self, env=None):
        self.proc = subprocess.Popen(
            [sys.executable, '-B', SCRIPT,
             '--upgradeable', '--port', '0'],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            start_new_session=True,
            env={**os.environ, **(env or {})})
        try:
            first = self.proc.stdout.readline().decode()
            if not first:
                raise AssertionError(
                    'service exited before readiness: '
                    + self.proc.stderr.read().decode(errors='replace'))
            self.port = json.loads(first)['port']
        except Exception:
            self._terminate()
            self.proc.stdout.close()
            self.proc.stderr.close()
            raise

    def connect(self):
        sock = socket.create_connection(('127.0.0.1', self.port), timeout=5)
        sock.settimeout(5)
        # Match the deployment framing: each client write is its own
        # segment so a half line stays a distinct receive boundary.
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        return LineClient(sock)

    def _terminate(self):
        if self.proc.poll() is None:
            os.killpg(os.getpgid(self.proc.pid), signal.SIGTERM)
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                os.killpg(os.getpgid(self.proc.pid), signal.SIGKILL)
                self.proc.wait()
        # Successors are reparented to PID 1 when the old process exits, so
        # reap any takeover processes left holding the same service port.
        subprocess.run(['pkill', '-f', 'batcher.py --upgradeable'],
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    def close(self):
        self._terminate()
        self.proc.stdout.close()
        self.proc.stderr.close()
        if self.proc.returncode not in (0, -15, -9):
            raise AssertionError('unexpected service exit')


class LineClient:
    def __init__(self, sock):
        self.sock = sock
        self.buffer = b''

    def send_raw(self, raw):
        self.sock.sendall(raw)

    def send(self, obj):
        self.sock.sendall(json.dumps(obj).encode() + b'\n')

    def read(self):
        while b'\n' not in self.buffer:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError('connection closed by service')
            self.buffer += chunk
        line, _, self.buffer = self.buffer.partition(b'\n')
        return json.loads(line)

    def close(self):
        self.sock.close()


class HandoverTests(unittest.TestCase):
    def setUp(self):
        self.harness = UpgradeHarness()
        self.clients = []

    def tearDown(self):
        for client in self.clients:
            client.close()
        self.harness.close()

    def client(self):
        client = self.harness.connect()
        self.clients.append(client)
        return client

    def handover(self, client, expected, capacity):
        client.send({'op': 'handover', 'expected': expected,
                     'capacity': capacity})
        return client.read()

    def wait_pid_gone(self, pid):
        def gone():
            # os.kill(pid, 0) still succeeds on an unreaped zombie whose
            # parent has exited; inspect the real state via /proc instead.
            stat_path = f'/proc/{pid}/stat'
            try:
                with open(stat_path) as handle:
                    fields = handle.read().split()
            except FileNotFoundError:
                return True
            # The process state is the third field (after the comm field,
            # which is parenthesised and may contain spaces).
            return fields[2] == 'Z'
        _wait_for(gone, message=f'old process {pid} did not exit')

    # ------------------------------------------------------------- acceptance

    def test_full_acceptance_scenario(self):
        c1 = self.client()
        c2 = self.client()

        # Two samples of an old-generation half batch on each stream
        # (generation 0, bound size 3).
        c1.send({'op': 'offer', 'sample': 10})
        c1.send({'op': 'offer', 'sample': 11})
        self.assertEqual(c1.read()['pending'], 1)
        self.assertEqual(c1.read()['pending'], 2)
        c2.send({'op': 'offer', 'sample': 30})
        c2.send({'op': 'offer', 'sample': 31})
        self.assertEqual(c2.read()['pending'], 1)
        self.assertEqual(c2.read()['pending'], 2)

        # A generation change with an open old partial batch; it keeps its
        # bound size 3 while new batches use size 2.
        c2.send({'op': 'resize', 'expected': 0, 'size': 2})
        self.assertEqual(c2.read(), {'generation': 1, 'size': 2})
        c2.send({'op': 'offer', 'sample': 32})
        old_batch = c2.read()['completed']
        self.assertEqual(old_batch,
                         {'batch': 1, 'generation': 0, 'samples': [30, 31, 32]})
        # A new-generation half batch on the second stream.
        c2.send({'op': 'offer', 'sample': 33})
        self.assertEqual(c2.read()['pending'], 1)

        # Lower the global batch size to the target capacity.
        c1.send({'op': 'resize', 'expected': 1, 'size': 2})
        self.assertEqual(c1.read(), {'generation': 2, 'size': 2})

        # The old-generation partial batch (bound size 3) still exceeds 2.
        rejected = self.handover(c1, 0, 2)
        self.assertEqual(rejected, {'error': 'capacity_conflict'})

        # Nothing was disturbed: the old batch completes with its samples.
        c1.send({'op': 'offer', 'sample': 12})
        completed = c1.read()['completed']
        self.assertEqual(completed,
                         {'batch': 1, 'generation': 0, 'samples': [10, 11, 12]})

        # The sampling stream now holds an unread completion reply and an
        # incomplete line.  The operator drives the handover from a separate
        # control connection, so no further request segment is appended to
        # the half line; on site the line remainder is only written after
        # the old process exits.
        before_pid = self._current_pid(c2)
        c1.send({'op': 'offer', 'sample': 39})
        self.assertEqual(c1.read()['pending'], 1)   # drains; ACK boundary now
        c1.send({'op': 'offer', 'sample': 40})      # completion left unread
        c1.send_raw(b'{"op":"offer","sample":4')    # deliberately incomplete
        time.sleep(0.3)
        control = self.client()
        start = time.monotonic()
        ack = self.handover(control, 0, 2)

        # The control connection receives the ack within 3 seconds.
        new_pid = ack['pid']
        self.assertEqual(ack['release'], 1)
        self.assertNotEqual(new_pid, before_pid)
        self.assertLess(time.monotonic() - start, 3.0)
        self.wait_pid_gone(before_pid)
        self.assertLess(time.monotonic() - start, 3.0)

        # Stream order on c1: the pre-handover completion is preserved.
        first = c1.read()
        self.assertEqual(first['completed'],
                         {'batch': 2, 'generation': 2, 'samples': [39, 40]})

        # Finish the half line only after the old process is gone.  It opens
        # generation-2 batch 3 and the next offer completes it.
        c1.send_raw(b'1}\n')
        self.assertEqual(c1.read()['pending'], 1)
        c1.send({'op': 'offer', 'sample': 42})
        second = c1.read()
        self.assertEqual(second['completed'],
                         {'batch': 3, 'generation': 2, 'samples': [41, 42]})

        # The other stream still completes the batch opened before handover.
        c2.send({'op': 'offer', 'sample': 34})
        batch = c2.read()['completed']
        self.assertEqual(batch,
                         {'batch': 2, 'generation': 1, 'samples': [33, 34]})

        # A fresh client on the same port.
        c3 = self.client()
        c3.send({'op': 'status'})
        self.assertEqual(c3.read(), {
            'pid': new_pid,
            'release': 1,
            'capacity': 2,
            'generation': 2,
            'size': 2,
        })

        # Oversized resize is rejected by the new capacity, state unchanged.
        c3.send({'op': 'resize', 'expected': 2, 'size': 4})
        self.assertEqual(c3.read(), {'error': 'capacity_conflict'})
        c3.send({'op': 'status'})
        status = c3.read()
        self.assertEqual(status['generation'], 2)
        self.assertEqual(status['size'], 2)

        # The in-force batch size can still be filled on the new connection.
        c3.send({'op': 'offer', 'sample': 70})
        c3.send({'op': 'offer', 'sample': 71})
        self.assertEqual(c3.read()['pending'], 1)
        self.assertEqual(c3.read()['completed'],
                         {'batch': 1, 'generation': 2, 'samples': [70, 71]})

    # --------------------------------------------------------- extra coverage

    def test_status_initial_values(self):
        client = self.client()
        client.send({'op': 'status'})
        status = client.read()
        self.assertEqual(status['release'], 0)
        self.assertEqual(status['capacity'], 64)
        self.assertEqual(status['generation'], 0)
        self.assertEqual(status['size'], 3)
        self.assertIsInstance(status['pid'], int)
        self.assertGreater(status['pid'], 0)

    def test_stale_release(self):
        client = self.client()
        reply = self.handover(client, 99, 4)
        self.assertEqual(reply, {'error': 'stale_release'})
        client.send({'op': 'status'})
        self.assertEqual(client.read()['release'], 0)

    def test_invalid_handover_arguments(self):
        client = self.client()
        client.send({'op': 'handover', 'expected': 0, 'capacity': 0})
        self.assertEqual(client.read(), {'error': 'invalid handover'})
        client.send({'op': 'handover', 'expected': 0, 'capacity': 65})
        self.assertEqual(client.read(), {'error': 'invalid handover'})
        client.send({'op': 'status'})
        self.assertEqual(client.read()['release'], 0)

    def test_capacity_conflict_on_global_size(self):
        client = self.client()
        client.send({'op': 'resize', 'expected': 0, 'size': 10})
        self.assertEqual(client.read(), {'generation': 1, 'size': 10})
        reply = self.handover(client, 0, 8)
        self.assertEqual(reply, {'error': 'capacity_conflict'})
        # Resolve and retry with the same release number.
        client.send({'op': 'resize', 'expected': 1, 'size': 8})
        self.assertEqual(client.read(), {'generation': 2, 'size': 8})
        reply = self.handover(client, 0, 8)
        self.assertEqual(reply['release'], 1)
        self.assertIsInstance(reply['pid'], int)

    def test_repeated_handover_increments_release(self):
        client = self.client()
        first = self.handover(client, 0, 64)
        self.assertEqual(first['release'], 1)
        second = self.handover(client, 1, 64)
        self.assertEqual(second['release'], 2)
        third = self.handover(client, 2, 32)
        self.assertEqual(third['release'], 3)
        self.assertEqual(third['capacity'], 32)
        client.send({'op': 'status'})
        self.assertEqual(client.read()['release'], 3)

    def test_same_release_pipeline_succeeds_once(self):
        client = self.client()
        client.send({'op': 'handover', 'expected': 0, 'capacity': 64})
        client.send({'op': 'handover', 'expected': 0, 'capacity': 64})
        first = client.read()
        second = client.read()
        self.assertEqual(first['release'], 1)
        self.assertEqual(second, {'error': 'stale_release'})
        client.send({'op': 'status'})
        self.assertEqual(client.read()['release'], 1)

    def test_handover_failure_keeps_old_process_and_state(self):
        # A dedicated harness whose successor spawn is forced to fail via an
        # environment switch read inside the service subprocess.
        harness = UpgradeHarness(
            env={'BATCHER_FORCE_HANDOVER_FAILURE': '1'})
        self.addCleanup(harness.close)
        client = harness.connect()
        client.send({'op': 'offer', 'sample': 5})
        self.assertEqual(client.read()['pending'], 1)
        client.send({'op': 'handover', 'expected': 0, 'capacity': 64})
        self.assertEqual(client.read(), {'error': 'handover_failed'})
        client.send({'op': 'status'})
        status = client.read()
        self.assertEqual(status['release'], 0)
        self.assertIsInstance(status['pid'], int)
        # Session state and the connection remain usable.
        client.send({'op': 'offer', 'sample': 6})
        self.assertEqual(client.read()['pending'], 2)
        client.send({'op': 'offer', 'sample': 7})
        completed = client.read()['completed']
        self.assertEqual(completed['samples'], [5, 6, 7])
        client.close()

    def test_new_client_during_handover(self):
        client = self.client()
        client.send({'op': 'handover', 'expected': 0, 'capacity': 64})
        # Open a fresh connection on the same port before the control reply
        # is read, i.e. while the switch is still in progress.
        later = self.client()
        later.send({'op': 'status'})
        reply = client.read()
        self.assertEqual(reply['release'], 1)
        status = later.read()
        self.assertEqual(status['release'], 1)
        self.assertEqual(status['pid'], reply['pid'])

    def test_eight_concurrent_connections(self):
        clients = [self.client() for _ in range(8)]
        for index, client in enumerate(clients):
            client.send({'op': 'offer', 'sample': index})
        for index, client in enumerate(clients):
            self.assertEqual(client.read()['pending'], 1)

    def test_inflight_cap_and_half_line_are_preserved(self):
        # Pure logic test: a socket whose writes always block forces replies
        # to accumulate in the userspace queue, exercising the 32-request
        # ceiling without depending on loopback kernel buffer sizes.
        import selectors
        import upgrade

        class CountingSession:
            def __init__(self):
                self.count = 0

            def apply(self, obj):
                self.count += 1
                return {'completed': None, 'pending': self.count}

        class BlockingSocket:
            def send(self, data):
                raise BlockingIOError()

        server = upgrade.UpgradeServer.__new__(upgrade.UpgradeServer)
        server.policy = upgrade.UpgradePolicy()
        server.release = 0
        server.selector = selectors.DefaultSelector()
        server.conns = []
        conn = upgrade.Conn(BlockingSocket(), CountingSession())
        # Avoid touching the real selector when the read flag flips.
        server._refresh = lambda connection: None
        server.conns.append(conn)

        blob = b''.join(
            json.dumps({'op': 'offer', 'sample': i}).encode() + b'\n'
            for i in range(35))
        server._absorb(conn, blob)
        self.assertEqual(len(conn.pending_lines), 35)
        server._drain_pending(conn)
        self.assertEqual(len(conn.queue), 32)
        self.assertEqual(len(conn.pending_lines), 3)
        self.assertFalse(conn.read_enabled)

        # A following incomplete line is retained even while reads are paused.
        server._absorb(conn, b'{"op":"half"')
        self.assertTrue(conn.half_line_open)
        self.assertEqual(conn.line_buf, b'{"op":"half"')
        self.assertEqual(len(conn.queue), 32)

    def test_pipelined_requests_and_handover_preserves_order(self):
        client = self.client()
        for value in range(32):
            client.send({'op': 'offer', 'sample': value})
        replies = [client.read() for _ in range(32)]
        self.assertEqual([reply['pending'] for reply in replies[:2]], [1, 2])
        self.assertEqual(replies[2]['completed']['samples'], [0, 1, 2])
        reply = self.handover(client, 0, 64)
        self.assertEqual(reply['release'], 1)
        client.send({'op': 'flush'})
        flushed = client.read()['completed']
        # Three batches of three were emitted; the remainder is batch 11.
        self.assertEqual(flushed['batch'], 11)
        self.assertEqual(flushed['samples'], [30, 31])

    def test_line_limit_enforced(self):
        client = self.client()
        client.send_raw(b'{"op":"offer","sample":0}' + b' ' * 2040 + b'\n')
        self.assertEqual(client.read(), {'error': 'request exceeds limit'})

    def test_bad_requests_do_not_crash_service(self):
        client = self.client()
        other = self.client()
        # These are protocol/value errors, answered without closing the
        # stream and without disturbing any other connection.
        for raw in (b'[1,2,3]\n', b'{bad json\n',
                    b'{"op":"offer","sample":40000}\n',
                    b'{"op":"offer"}\n'):
            client.send_raw(raw)
            self.assertIn('error', client.read())
        client.send({'op': 'offer', 'sample': -32768})
        self.assertEqual(client.read()['pending'], 1)
        other.send({'op': 'status'})
        self.assertEqual(other.read()['release'], 0)

    def test_oversize_line_closes_only_that_stream(self):
        bad = self.client()
        good = self.client()
        bad.send_raw(b'{"op":"offer","sample":0}' + b' ' * 2040 + b'\n')
        self.assertEqual(bad.read(), {'error': 'request exceeds limit'})
        good.send({'op': 'status'})
        self.assertEqual(good.read()['release'], 0)

    def test_original_mode_unchanged(self):
        from batcher import Server
        from threading import Thread
        with Server(0) as server:
            thread = Thread(target=server.serve_forever,
                            kwargs={'poll_interval': .02})
            thread.start()
            try:
                with socket.create_connection(server.server_address,
                                              timeout=5) as sock:
                    stream = sock.makefile('rwb')
                    stream.write(json.dumps({'op': 'offer',
                                             'sample': 5}).encode() + b'\n')
                    stream.flush()
                    self.assertEqual(json.loads(stream.readline())['pending'],
                                     1)
            finally:
                server.shutdown()
                thread.join()

    def _current_pid(self, client):
        client.send({'op': 'status'})
        return client.read()['pid']


if __name__ == '__main__':
    unittest.main(verbosity=2)
