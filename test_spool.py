"""End-to-end tests for the durable shared spool mode."""
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest

SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                      'batcher.py')


class SpoolHarness:
    def __init__(self, directory, q, port=0):
        self.directory = directory
        self.q = q
        self._spawn(port)

    def _spawn(self, port):
        self.proc = subprocess.Popen(
            [sys.executable, '-B', SCRIPT,
             '--spool-dir', self.directory,
             '--spool-samples', str(self.q),
             '--port', str(port)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            start_new_session=True)
        first = self.proc.stdout.readline().decode()
        if not first:
            raise AssertionError(
                'service exited before readiness: '
                + self.proc.stderr.read().decode(errors='replace'))
        self.port = json.loads(first)['port']

    def connect(self, timeout=5):
        sock = socket.create_connection(('127.0.0.1', self.port),
                                        timeout=timeout)
        sock.settimeout(timeout)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        return LineClient(sock)

    def wchar(self):
        with open(f'/proc/{self.proc.pid}/io') as handle:
            for line in handle:
                if line.startswith('wchar:'):
                    return int(line.split()[1])
        raise AssertionError('no wchar in /proc/io')

    def directory_size(self):
        total = 0
        for name in os.listdir(self.directory):
            path = os.path.join(self.directory, name)
            if os.path.isfile(path):
                total += os.path.getsize(path)
        return total

    def force_kill(self):
        os.killpg(os.getpgid(self.proc.pid), signal.SIGKILL)
        self.proc.wait()
        self.proc.stdout.close()
        self.proc.stderr.close()

    def restart(self, port=0):
        self.proc.stdout.close()
        self.proc.stderr.close()
        self._spawn(port)

    def close(self):
        if self.proc.poll() is None:
            os.killpg(os.getpgid(self.proc.pid), signal.SIGTERM)
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                os.killpg(os.getpgid(self.proc.pid), signal.SIGKILL)
                self.proc.wait()
        try:
            self.proc.stdout.close()
        except Exception:
            pass
        try:
            self.proc.stderr.close()
        except Exception:
            pass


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


class SpoolTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.mkdtemp(prefix='spool-test-')
        self.addCleanup(shutil.rmtree, self.directory, ignore_errors=True)
        self.harness = SpoolHarness(self.directory, 64)
        self.addCleanup(self.harness.close)
        self.clients = []
        self.addCleanup(self._close_clients)

    def _close_clients(self):
        for client in self.clients:
            try:
                client.close()
            except OSError:
                pass

    def client(self):
        client = self.harness.connect()
        self.clients.append(client)
        return client

    # -------------------------------------------------------------- protocol

    def test_pull_ack_roundtrip(self):
        producer = self.client()
        qc = self.client()
        archive = self.client()
        producer.send({'op': 'resize', 'expected': 0, 'size': 2})
        self.assertEqual(producer.read(), {'generation': 1, 'size': 2})
        producer.send({'op': 'offer', 'sample': 1})
        producer.send({'op': 'offer', 'sample': 2})
        self.assertEqual(producer.read()['pending'], 1)
        self.assertEqual(producer.read()['completed'],
                         {'batch': 1, 'generation': 1, 'samples': [1, 2]})
        qc.send({'op': 'pull', 'consumer': 'qc', 'limit': 16})
        self.assertEqual(qc.read()['items'],
                         [{'ticket': 1, 'batch': 1, 'generation': 1,
                           'samples': [1, 2]}])
        qc.send({'op': 'ack', 'consumer': 'qc', 'through': 1})
        self.assertEqual(qc.read(), {'acked': 1})
        qc.send({'op': 'ack', 'consumer': 'qc', 'through': 1})
        self.assertEqual(qc.read(), {'acked': 1})
        qc.send({'op': 'pull', 'consumer': 'qc', 'limit': 16})
        self.assertEqual(qc.read(), {'items': []})
        # The batch stays visible to the lagging side.
        archive.send({'op': 'pull', 'consumer': 'archive', 'limit': 16})
        self.assertEqual(len(archive.read()['items']), 1)

    def test_invalid_pull_ack_arguments(self):
        client = self.client()
        for obj in (
            {'op': 'pull', 'consumer': 'other', 'limit': 1},
            {'op': 'pull', 'consumer': 'qc', 'limit': 0},
            {'op': 'pull', 'consumer': 'qc', 'limit': 17},
            {'op': 'pull', 'consumer': 'qc', 'limit': '3'},
            {'op': 'ack', 'consumer': 'qc', 'through': -1},
            {'op': 'ack', 'consumer': 'qc', 'through': 1.5},
            {'op': 'ack', 'consumer': 'x', 'through': 1},
        ):
            client.send(obj)
            self.assertEqual(client.read(), {'error': 'invalid_request'}, obj)

    def test_ack_requires_this_connections_pull(self):
        producer = self.client()
        producer.send({'op': 'offer', 'sample': 5})
        producer.send({'op': 'offer', 'sample': 6})
        producer.send({'op': 'offer', 'sample': 7})
        self.assertEqual(producer.read()['pending'], 1)
        self.assertEqual(producer.read()['pending'], 2)
        self.assertEqual(producer.read()['completed']['batch'], 1)

        other = self.client()
        other.send({'op': 'ack', 'consumer': 'qc', 'through': 1})
        self.assertEqual(other.read(), {'error': 'not_pulled'})
        other.send({'op': 'pull', 'consumer': 'qc', 'limit': 16})
        self.assertEqual(len(other.read()['items']), 1)
        other.send({'op': 'ack', 'consumer': 'qc', 'through': 2})
        self.assertEqual(other.read(), {'error': 'not_pulled'})
        other.send({'op': 'ack', 'consumer': 'qc', 'through': 1})
        self.assertEqual(other.read(), {'acked': 1})

    def test_empty_flush_emits_no_ticket(self):
        client = self.client()
        client.send({'op': 'flush'})
        self.assertEqual(client.read(), {'completed': None})
        client.send({'op': 'pull', 'consumer': 'qc', 'limit': 16})
        self.assertEqual(client.read(), {'items': []})
        client.send({'op': 'offer', 'sample': 9})
        client.send({'op': 'flush'})
        self.assertEqual(client.read()['pending'], 1)
        self.assertEqual(client.read()['completed']['batch'], 1)
        client.send({'op': 'pull', 'consumer': 'qc', 'limit': 16})
        self.assertEqual(client.read()['items'][0]['ticket'], 1)

    def test_partial_batch_holds_binding_until_full(self):
        producer = self.client()
        other = self.client()
        producer.send({'op': 'offer', 'sample': 1})
        producer.send({'op': 'resize', 'expected': 0, 'size': 1})
        self.assertEqual(producer.read()['pending'], 1)
        self.assertEqual(producer.read(), {'generation': 1, 'size': 1})
        producer.send({'op': 'offer', 'sample': 2})
        self.assertEqual(producer.read()['pending'], 2)
        producer.send({'op': 'flush'})
        self.assertEqual(producer.read()['completed'],
                         {'batch': 1, 'generation': 0, 'samples': [1, 2]})
        other.send({'op': 'offer', 'sample': 3})
        self.assertEqual(other.read()['completed']['generation'], 1)

    def test_line_limit_and_bad_json(self):
        oversized = self.client()
        oversized.send_raw(
            b'{"op":"offer","sample":0}' + b' ' * 2040 + b'\n')
        self.assertEqual(oversized.read(),
                         {'error': 'request exceeds limit'})
        other = self.client()
        other.send_raw(b'{bad json\n')
        self.assertIn('error', other.read())
        other.send({'op': 'pull', 'consumer': 'qc', 'limit': 16})
        self.assertEqual(other.read(), {'items': []})

    # ------------------------------------------------------------ acceptance

    def test_q64_capacity_scenario(self):
        harness = SpoolHarness(tempfile.mkdtemp(prefix='spool-q64-'), 64)
        self.addCleanup(harness.close)
        self.addCleanup(shutil.rmtree, harness.directory, ignore_errors=True)

        a = harness.connect()
        b = harness.connect()
        qc = harness.connect()
        archive = harness.connect()

        # A half batch of bound size 40 on the first connection.
        a.send({'op': 'resize', 'expected': 0, 'size': 40})
        self.assertEqual(a.read(), {'generation': 1, 'size': 40})
        a.send({'op': 'offer', 'sample': 100})
        self.assertEqual(a.read()['pending'], 1)

        # Shrink the global size to 24; A keeps its bound size 40.
        b.send({'op': 'resize', 'expected': 1, 'size': 24})
        self.assertEqual(b.read(), {'generation': 2, 'size': 24})

        # B opens a new batch and flushes a one-sample completed batch.
        b.send({'op': 'offer', 'sample': 7})
        self.assertEqual(b.read()['pending'], 1)
        b.send({'op': 'flush'})
        self.assertEqual(b.read()['completed'],
                         {'batch': 1, 'generation': 2, 'samples': [7]})

        # qc sees ticket 1 and acks it alone; archive lags.
        qc.send({'op': 'pull', 'consumer': 'qc', 'limit': 16})
        self.assertEqual(qc.read()['items'][0]['ticket'], 1)
        qc.send({'op': 'ack', 'consumer': 'qc', 'through': 1})
        self.assertEqual(qc.read(), {'acked': 1})

        # 64 - 40 (half) - 1 (retained) = 23 credits, so a new size-24
        # batch cannot open.
        c = harness.connect()
        c.send({'op': 'offer', 'sample': 8})
        self.assertEqual(c.read(), {'error': 'spool_full'})
        # The rejected offer did not advance the batch counter.
        c.send({'op': 'flush'})
        self.assertEqual(c.read(), {'completed': None})

        # The bound-size-40 batch can still fill and complete under pressure.
        expected_a = [100]
        completed = None
        for value in range(39):
            expected_a.append(value)
            a.send({'op': 'offer', 'sample': value})
            reply = a.read()
            if len(expected_a) < 40:
                self.assertEqual(reply['pending'], len(expected_a))
            else:
                completed = reply['completed']
        self.assertEqual(completed,
                         {'batch': 1, 'generation': 1, 'samples': expected_a})

        # Force kill and restart on the same directory.
        harness.force_kill()
        harness.restart()
        qc2 = harness.connect()
        archive2 = harness.connect()

        # qc's position (1) persisted: only ticket 2 remains owed to it, and
        # it carries the original int16 samples.
        qc2.send({'op': 'pull', 'consumer': 'qc', 'limit': 16})
        items = qc2.read()['items']
        self.assertEqual(items, [{'ticket': 2, 'batch': 1,
                                  'generation': 1, 'samples': expected_a}])

        # archive still sees both tickets in the original numbering.
        archive2.send({'op': 'pull', 'consumer': 'archive', 'limit': 16})
        archive_items = archive2.read()['items']
        self.assertEqual([item['ticket'] for item in archive_items], [1, 2])
        self.assertEqual(archive_items[0]['samples'], [7])
        self.assertEqual(archive_items[1]['samples'], expected_a)

        # Confirming both sides releases capacity for a fresh batch.
        archive2.send({'op': 'ack', 'consumer': 'archive', 'through': 2})
        self.assertEqual(archive2.read(), {'acked': 2})
        qc2.send({'op': 'ack', 'consumer': 'qc', 'through': 2})
        self.assertEqual(qc2.read(), {'acked': 2})
        d = harness.connect()
        d.send({'op': 'resize', 'expected': 2, 'size': 24})
        self.assertEqual(d.read(), {'generation': 3, 'size': 24})
        d.send({'op': 'offer', 'sample': 1})
        self.assertEqual(d.read()['pending'], 1)

        for client in (a, b, qc, archive, c, qc2, archive2, d):
            client.close()

    # ---------------------------------------------------------- fill/refill

    def test_full_capacity_refill_cycle_and_restart(self):
        directory = tempfile.mkdtemp(prefix='spool-full-')
        harness = SpoolHarness(directory, 32768)
        self.addCleanup(harness.close)
        self.addCleanup(shutil.rmtree, directory, ignore_errors=True)

        producer = harness.connect(timeout=30)
        qc = harness.connect(timeout=30)
        archive = harness.connect(timeout=30)
        clients = [producer, qc, archive]
        self.addCleanup(lambda: [c.close() for c in clients])

        # Batch size 64.
        producer.send({'op': 'resize', 'expected': 0, 'size': 64})
        self.assertEqual(producer.read(), {'generation': 1, 'size': 64})

        expected = []
        # The spec measures wchar from just before the first round's first
        # ack; starting here (before the fill) is a stricter superset.
        start_wchar = harness.wchar()

        def emit(value):
            producer.send({'op': 'offer', 'sample': value})
            return producer.read()

        # Fill 512 batches of 64 samples each, staying within int16.
        batch_values = []
        for batch in range(1, 513):
            base = (batch % 400) * 70 - 16000
            samples = [base + i for i in range(64)]
            batch_values.append(samples)
            for index, value in enumerate(samples):
                reply = emit(value)
                if index < 63:
                    self.assertEqual(reply['pending'], index + 1)
                else:
                    self.assertEqual(reply['completed']['samples'], samples)
            expected.append(samples)

        # Full: neither credits nor slots remain.
        producer.send({'op': 'offer', 'sample': -1})
        self.assertEqual(producer.read(), {'error': 'spool_full'})

        first_fill_size = harness.directory_size()
        self.assertLessEqual(first_fill_size, 120 * 1024)

        def pull_next(client, consumer, limit=16):
            """Pull the next unconfirmed slice for this consumer."""
            client.send({'op': 'pull', 'consumer': consumer, 'limit': limit})
            return client.read()['items']

        def ack(client, consumer, through):
            client.send({'op': 'ack', 'consumer': consumer,
                         'through': through})
            reply = client.read()
            self.assertEqual(reply['acked'], through)
            return reply

        next_value = -16000

        # 128 rounds: both sides confirm one batch, then one is refilled.
        for round_index in range(128):
            ticket = round_index + 1
            # qc confirms the oldest owed batch.
            qc_items = pull_next(qc, 'qc')
            self.assertEqual(qc_items[0]['ticket'], ticket)
            self.assertEqual(qc_items[0]['samples'], expected[ticket - 1])
            ack(qc, 'qc', ticket)
            # archive independently confirms the same batch.
            archive_items = pull_next(archive, 'archive')
            self.assertEqual(archive_items[0]['ticket'], ticket)
            self.assertEqual(archive_items[0]['samples'],
                             expected[ticket - 1])
            ack(archive, 'archive', ticket)
            self.assertLessEqual(harness.directory_size(), 120 * 1024)

            samples = [next_value + i for i in range(64)]
            next_value = -16000 + ((round_index + 1) % 400) * 70
            for index, value in enumerate(samples):
                reply = emit(value)
                if index < 63:
                    self.assertEqual(reply['pending'], index + 1)
            completed = reply['completed']
            self.assertEqual(completed['samples'], samples)
            expected.append(samples)
            self.assertLessEqual(harness.directory_size(), 120 * 1024)

        # Both positions are 128. qc pulls one more slice: tickets 129..144.
        qc_slice = pull_next(qc, 'qc')
        self.assertEqual([item['ticket'] for item in qc_slice],
                         list(range(129, 145)))
        self.assertEqual([item['samples'] for item in qc_slice],
                         expected[128:144])

        wchar_used = harness.wchar() - start_wchar
        self.assertLessEqual(wchar_used, 4 * 1024 * 1024)

        # Only qc confirms ticket 129, then the service is killed.
        ack(qc, 'qc', 129)
        harness.force_kill()
        harness.restart()

        # archive, whose position is still 128, can pull ticket 129 through
        # the newest ticket 640 without gaps.
        archive2 = harness.connect(timeout=30)
        self.addCleanup(archive2.close)
        expected_ticket = 129
        while True:
            items = pull_next(archive2, 'archive')
            if not items:
                break
            for item in items:
                self.assertEqual(item['ticket'], expected_ticket)
                self.assertEqual(item['samples'],
                                 expected[expected_ticket - 1])
                expected_ticket += 1
            ack(archive2, 'archive', items[-1]['ticket'])
        self.assertEqual(expected_ticket, 641)

        # qc persisted only its ack of 129, so it still owes 130..640.
        qc2 = harness.connect(timeout=30)
        self.addCleanup(qc2.close)
        qc_ticket = 130
        while True:
            items = pull_next(qc2, 'qc')
            if not items:
                break
            for item in items:
                self.assertEqual(item['ticket'], qc_ticket)
                self.assertEqual(item['samples'], expected[qc_ticket - 1])
                qc_ticket += 1
            qc2.send({'op': 'ack', 'consumer': 'qc',
                      'through': items[-1]['ticket']})
            self.assertEqual(qc2.read(), {'acked': items[-1]['ticket']})
        self.assertEqual(qc_ticket, 641)

        # With every slot freed, one new batch can be produced; its ticket
        # continues the global sequence at 641.
        producer2 = harness.connect(timeout=30)
        self.addCleanup(producer2.close)
        producer2.send({'op': 'offer', 'sample': 4242})
        producer2.send({'op': 'flush'})
        self.assertEqual(producer2.read()['pending'], 1)
        self.assertEqual(producer2.read()['completed'],
                         {'batch': 1, 'generation': 1, 'samples': [4242]})
        qc2.send({'op': 'pull', 'consumer': 'qc', 'limit': 16})
        newest = qc2.read()['items']
        self.assertEqual(newest, [{'ticket': 641, 'batch': 1,
                                   'generation': 1, 'samples': [4242]}])

    # ------------------------------------------------------------- lifecycle

    def test_resize_persists_across_restart(self):
        client = self.client()
        client.send({'op': 'resize', 'expected': 0, 'size': 24})
        self.assertEqual(client.read(), {'generation': 1, 'size': 24})
        client.send({'op': 'offer', 'sample': 1})
        self.assertEqual(client.read()['pending'], 1)
        self.harness.force_kill()
        self.harness.restart()

        fresh = self.client()
        # The successful resize survived; a stale generation is refused.
        fresh.send({'op': 'resize', 'expected': 0, 'size': 8})
        self.assertEqual(fresh.read(), {'error': 'stale policy'})
        fresh.send({'op': 'resize', 'expected': 1, 'size': 8})
        self.assertEqual(fresh.read(), {'generation': 2, 'size': 8})
        # New batches use the persisted size; the crashed half batch is gone.
        fresh.send({'op': 'offer', 'sample': 2})
        self.assertEqual(fresh.read()['pending'], 1)

    def test_concurrent_contention_never_oversubscribes(self):
        # Q=64 with size 24: exactly two half batches fit (48), a third cannot
        # reserve.  Racing many connections must never admit more than the
        # budget allows.
        directory = tempfile.mkdtemp(prefix='spool-race-')
        harness = SpoolHarness(directory, 64)
        self.addCleanup(harness.close)
        self.addCleanup(shutil.rmtree, directory, ignore_errors=True)
        clients = [harness.connect(timeout=10) for _ in range(8)]
        self.addCleanup(lambda: [c.close() for c in clients])
        clients[0].send({'op': 'resize', 'expected': 0, 'size': 24})
        self.assertEqual(clients[0].read(), {'generation': 1, 'size': 24})
        for client in clients:
            client.send({'op': 'offer', 'sample': 1})
        replies = [client.read() for client in clients]
        accepted = [r for r in replies if r.get('pending') == 1]
        rejected = [r for r in replies if r.get('error') == 'spool_full']
        self.assertEqual(len(accepted), 2)
        self.assertEqual(len(rejected), 6)

    def test_directory_is_exclusive_and_q_bound(self):
        # A second process on the same directory fails to start.
        proc = subprocess.Popen(
            [sys.executable, '-B', SCRIPT, '--spool-dir', self.directory,
             '--spool-samples', '64', '--port', '0'],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        try:
            out, err = proc.communicate(timeout=10)
            self.assertNotEqual(proc.returncode, 0)
            self.assertIn(b'in use', err)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()

    def test_same_q_required_on_restart(self):
        self.harness.force_kill()
        proc = subprocess.Popen(
            [sys.executable, '-B', SCRIPT, '--spool-dir', self.directory,
             '--spool-samples', '128', '--port', '0'],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        try:
            out, err = proc.communicate(timeout=10)
            self.assertNotEqual(proc.returncode, 0)
            self.assertIn(b'spool-samples', err)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()

    def test_disconnect_returns_only_its_half_reservation(self):
        harness = SpoolHarness(tempfile.mkdtemp(prefix='spool-half-'), 64)
        self.addCleanup(harness.close)
        self.addCleanup(shutil.rmtree, harness.directory, ignore_errors=True)

        a = harness.connect()
        a.send({'op': 'resize', 'expected': 0, 'size': 40})
        self.assertEqual(a.read(), {'generation': 1, 'size': 40})
        a.send({'op': 'offer', 'sample': 1})
        self.assertEqual(a.read()['pending'], 1)

        b = harness.connect()
        b.send({'op': 'resize', 'expected': 1, 'size': 24})
        self.assertEqual(b.read(), {'generation': 2, 'size': 24})
        b.send({'op': 'offer', 'sample': 2})
        self.assertEqual(b.read()['pending'], 1)  # 40 + 24 == 64, full.

        c = harness.connect()
        c.send({'op': 'offer', 'sample': 3})
        self.assertEqual(c.read(), {'error': 'spool_full'})

        # Disconnecting A releases only its 40; B's 24 stays reserved.
        a.close()
        time.sleep(0.2)
        c.send({'op': 'offer', 'sample': 4})
        self.assertEqual(c.read()['pending'], 1)  # 24 + 1 fits
        # Only 64 - 24 - 1 = 39 credits remain, so a size-40 batch is too big.
        d = harness.connect()
        d.send({'op': 'offer', 'sample': 5})
        self.assertEqual(d.read(), {'error': 'spool_full'})
        for client in (b, c, d):
            client.close()

    def test_slot_limit_independent_of_credits(self):
        # Q=32768 gives ample sample credit, but only 512 slots exist.  Use
        # size 1 so 512 retained one-sample batches exhaust slots while
        # credits are still plentiful.
        directory = tempfile.mkdtemp(prefix='spool-slots-')
        harness = SpoolHarness(directory, 32768)
        self.addCleanup(harness.close)
        self.addCleanup(shutil.rmtree, directory, ignore_errors=True)
        producer = harness.connect(timeout=30)
        self.addCleanup(producer.close)
        producer.send({'op': 'resize', 'expected': 0, 'size': 1})
        self.assertEqual(producer.read(), {'generation': 1, 'size': 1})
        for value in range(512):
            producer.send({'op': 'offer', 'sample': value % 30000})
            self.assertEqual(producer.read()['completed']['batch'],
                             value + 1)
        producer.send({'op': 'offer', 'sample': 1})
        self.assertEqual(producer.read(), {'error': 'spool_full'})

        # Confirming on both sides frees a slot for exactly one more batch.
        qc = harness.connect(timeout=30)
        archive = harness.connect(timeout=30)
        self.addCleanup(qc.close)
        self.addCleanup(archive.close)
        for consumer, client in (('qc', qc), ('archive', archive)):
            client.send({'op': 'pull', 'consumer': consumer, 'limit': 16})
            self.assertEqual(client.read()['items'][0]['ticket'], 1)
            client.send({'op': 'ack', 'consumer': consumer, 'through': 1})
            self.assertEqual(client.read(), {'acked': 1})
        producer.send({'op': 'offer', 'sample': 9})
        self.assertEqual(producer.read()['completed']['batch'], 513)
        producer.send({'op': 'offer', 'sample': 9})
        self.assertEqual(producer.read(), {'error': 'spool_full'})


if __name__ == '__main__':
    unittest.main(verbosity=2)
