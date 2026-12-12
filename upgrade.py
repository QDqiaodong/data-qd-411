"""Upgradeable loopback batching service.

Same JSON-line protocol as ``batcher.py``.  In addition to the original
behaviour this module supports process handover: the executing process can be
replaced while every TCP stream, half-received request, unread reply and
partial batch is preserved.  Connection and listening file descriptors are
moved to the successor with ``SCM_RIGHTS`` over a Unix domain socket.
"""
import array
import json
import os
import selectors
import socket
import struct
import subprocess
import sys

from batcher import Session

LINE_LIMIT = 2048
MAX_INFLIGHT = 32
BACKLOG = 32
READY_TIMEOUT = 2.5
_PASS_FD_SLOTS = 256


class CapacityConflict(Exception):
    """Raised when a resize targets a size above the active capacity."""


class UpgradePolicy:
    """Global generation/size policy with an additional capacity ceiling."""

    def __init__(self, generation=0, size=3, capacity=64):
        self.generation = generation
        self.size = size
        self.capacity = capacity

    def snapshot(self):
        return self.generation, self.size

    def resize(self, expected, size):
        if type(expected) is not int or type(size) is not int or not 1 <= size <= 64:
            raise ValueError('invalid generation or batch size')
        if expected != self.generation:
            raise ValueError('stale policy')
        if size > self.capacity:
            raise CapacityConflict()
        self.generation = expected + 1
        self.size = size
        return {'generation': expected + 1, 'size': size}


class Conn:
    """One live TCP stream with its session and preserved byte buffers."""

    def __init__(self, sock, session):
        self.sock = sock
        self.session = session
        # Bytes of the request line currently being assembled.  A segment
        # that ended without a newline opens a half line; the following
        # segments belong to that line until a newline arrives, even when a
        # later segment also starts a brand new request in its tail.
        self.line_buf = b''
        self.half_line_open = False
        # Complete lines waiting for a free in-flight reply slot.
        self.pending_lines = []
        self.queue = []
        self.queue_bytes = 0
        self.read_enabled = True
        self.closing = False

    def queue_reply(self, raw):
        self.queue.append(raw)
        self.queue_bytes += len(raw)


class UpgradeServer:
    def __init__(self):
        self.policy = UpgradePolicy()
        self.release = 0
        self.selector = selectors.DefaultSelector()
        self.listen = None
        self.conns = []

    # ------------------------------------------------------------------ setup

    @classmethod
    def bind(cls, port):
        server = cls()
        server.listen = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.listen.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.listen.setblocking(False)
        server.listen.bind(('127.0.0.1', port))
        server.listen.listen(BACKLOG)
        server.selector.register(
            server.listen, selectors.EVENT_READ, ('listen', None))
        return server

    @classmethod
    def restore(cls, state, fds):
        server = cls()
        server.policy = UpgradePolicy(**state['policy'])
        server.release = state['release']
        server.listen = socket.socket(
            fileno=fds[state['listen_fd_index']])
        server.listen.setblocking(False)
        server.selector.register(
            server.listen, selectors.EVENT_READ, ('listen', None))
        for item in state['conns']:
            sock = socket.socket(fileno=fds[item['fd_index']])
            sock.setblocking(False)
            try:
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass
            session = Session(server.policy)
            session.samples = list(item['samples'])
            bound = item['bound']
            session.bound = tuple(bound) if bound is not None else None
            session.sequence = item['sequence']
            conn = Conn(sock, session)
            conn.line_buf = bytes.fromhex(item['recv_buf'])
            conn.half_line_open = bool(item.get('half_line_open', False))
            conn.pending_lines = [
                bytes.fromhex(line) for line in item['pending_lines']]
            pending = bytes.fromhex(item['send_q'])
            if pending:
                conn.queue_reply(pending)
            conn.closing = item.get('closing', False)
            server.conns.append(conn)
            server.selector.register(sock, server._events(conn),
                                     ('conn', conn))
        # Lines already completed before the handover are processed now;
        # an incomplete line stays in line_buf until its remainder arrives.
        for conn in list(server.conns):
            server._drain_pending(conn)
        return server

    @property
    def port(self):
        return self.listen.getsockname()[1]

    # ------------------------------------------------------------------ loop

    def run(self):
        while True:
            for key, mask in self.selector.select():
                kind, conn = key.data
                if kind == 'listen':
                    self._accept_all()
                    continue
                # Isolate a faulty stream so one bad connection cannot take
                # down the shared event loop serving the others.
                try:
                    if mask & selectors.EVENT_READ and conn in self.conns:
                        self._on_readable(conn)
                    if conn in self.conns and mask & selectors.EVENT_WRITE:
                        self._on_writable(conn)
                except Exception:
                    self._close_conn(conn)

    def _accept_all(self):
        while True:
            try:
                sock, _ = self.listen.accept()
            except BlockingIOError:
                return
            sock.setblocking(False)
            # Immediate segment delivery on loopback: a half line and the
            # next request are not held back by Nagle/delayed-ACK merging.
            try:
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass
            conn = Conn(sock, Session(self.policy))
            self.conns.append(conn)
            self.selector.register(sock, selectors.EVENT_READ,
                                   ('conn', conn))

    def _events(self, conn):
        events = 0
        if conn.read_enabled and not conn.closing:
            events |= selectors.EVENT_READ
        if conn.queue:
            events |= selectors.EVENT_WRITE
        return events

    def _refresh(self, conn):
        self.selector.modify(conn.sock, self._events(conn),
                             ('conn', conn))

    def _on_readable(self, conn):
        try:
            data = conn.sock.recv(65536)
        except OSError:
            self._close_conn(conn)
            return
        if not data:
            self._close_conn(conn)
            return
        self._absorb(conn, data)
        self._drain_pending(conn)

    def _absorb(self, conn, data):
        """Fold one received segment into the line state.

        A segment is the unit delivered by a single ``recv``.  When a half
        line is open, the next segment is its continuation; only bytes after
        the first newline inside it can start subsequent requests.
        """
        if conn.half_line_open:
            conn.line_buf += data
            if b'\n' not in data:
                return  # still assembling the same request line
            line, _, remainder = conn.line_buf.partition(b'\n')
            conn.pending_lines.append(line)
            conn.half_line_open = False
            conn.line_buf = b''
            data = remainder
        self._split_segment(conn, data)

    def _split_segment(self, conn, data):
        parts = data.split(b'\n')
        conn.pending_lines.extend(parts[:-1])
        tail = parts[-1]
        if tail:
            conn.line_buf = tail
            conn.half_line_open = True
        else:
            conn.line_buf = b''
            conn.half_line_open = False

    def _drain_pending(self, conn):
        while conn.pending_lines and not conn.closing:
            if len(conn.queue) >= MAX_INFLIGHT:
                break
            line = conn.pending_lines.pop(0)
            if len(line) > LINE_LIMIT:
                self._reply(conn, {'error': 'request exceeds limit'})
                conn.closing = True
                break
            try:
                obj = json.loads(line)
            except (ValueError, RecursionError) as error:
                self._reply(conn, {'error': str(error)})
                continue
            result = self._dispatch(conn, obj)
            if result is not None:
                self._reply(conn, result)
        if (conn in self.conns and conn.read_enabled
                and len(conn.queue) >= MAX_INFLIGHT):
            # Backpressure: stop reading.  Any line already in line_buf is
            # the single allowed incomplete request; it is preserved across
            # the pause and across a handover.
            conn.read_enabled = False
            self._refresh(conn)

    def _dispatch(self, conn, obj):
        try:
            if not isinstance(obj, dict):
                raise ValueError('expected request object')
            op = obj.get('op')
            if op == 'status':
                return {
                    'pid': os.getpid(),
                    'release': self.release,
                    'capacity': self.policy.capacity,
                    'generation': self.policy.generation,
                    'size': self.policy.size,
                }
            if op == 'handover':
                return self._handle_handover(conn, obj)
            return conn.session.apply(obj)
        except CapacityConflict:
            return {'error': 'capacity_conflict'}
        except (ValueError, RecursionError) as error:
            return {'error': str(error)}

    def _handle_handover(self, conn, obj):
        expected = obj.get('expected')
        capacity = obj.get('capacity')
        if (type(expected) is not int or type(capacity) is not int
                or not 1 <= capacity <= 64):
            return {'error': 'invalid handover'}
        if expected != self.release:
            return {'error': 'stale_release'}
        if self.policy.size > capacity:
            return {'error': 'capacity_conflict'}
        for other in self.conns:
            bound = other.session.bound
            if bound is not None and bound[1] > capacity:
                return {'error': 'capacity_conflict'}
        return self._handover(conn, capacity)

    def _on_writable(self, conn):
        while conn.queue:
            try:
                written = conn.sock.send(conn.queue[0])
            except BlockingIOError:
                break
            except OSError:
                self._close_conn(conn)
                return
            if written == 0:
                break
            head = conn.queue[0][written:]
            if head:
                conn.queue[0] = head
            else:
                conn.queue.pop(0)
        if not conn.queue:
            if conn.closing:
                self._close_conn(conn)
                return
            if not conn.read_enabled:
                conn.read_enabled = True
                self._refresh(conn)
            else:
                self._refresh(conn)
        elif not conn.read_enabled and len(conn.queue) < MAX_INFLIGHT:
            conn.read_enabled = True
            self._refresh(conn)
        self._drain_pending(conn)

    def _reply(self, conn, obj):
        conn.queue_reply(json.dumps(obj).encode() + b'\n')
        self._refresh(conn)

    def _close_conn(self, conn):
        if conn not in self.conns:
            return
        self.conns.remove(conn)
        try:
            self.selector.unregister(conn.sock)
        except (KeyError, ValueError):
            pass
        try:
            conn.sock.close()
        except OSError:
            pass

    # ---------------------------------------------------------------- handover

    def _handover(self, control, capacity):
        new_release = self.release + 1
        proc = None
        parent_sock = child_sock = None
        try:
            parent_sock, child_sock = socket.socketpair(
                socket.AF_UNIX, socket.SOCK_STREAM)
            fds = [self.listen.fileno()]
            fds.extend(conn.sock.fileno() for conn in self.conns)
            # These descriptors carry close-on-exec from the previous
            # takeover; SCM_RIGHTS delivery needs them inheritable, so clear
            # the flag temporarily and restore it once the child exists.
            for descriptor in fds:
                os.set_inheritable(descriptor, True)
            try:
                proc = subprocess.Popen(
                    self._successor_argv(child_sock.fileno()),
                    pass_fds=(child_sock.fileno(),),
                    stdin=subprocess.DEVNULL)
            finally:
                for descriptor in fds:
                    try:
                        os.set_inheritable(descriptor, False)
                    except OSError:
                        pass
            success = json.dumps({
                'release': new_release,
                'pid': proc.pid,
                'capacity': capacity,
            }).encode() + b'\n'
            state = self._build_state(
                capacity, new_release, fds, control, success)
            parent_sock.sendmsg(
                [b'\x00'],
                [(socket.SOL_SOCKET, socket.SCM_RIGHTS,
                  array.array('i', fds))])
            payload = json.dumps(state).encode()
            parent_sock.sendall(struct.pack('>I', len(payload)) + payload)
            parent_sock.settimeout(READY_TIMEOUT)
            if _recv_exact(parent_sock, 5) != b'READY':
                raise ConnectionError('successor did not become ready')
            # The successor now owns every stream.  Detach every descriptor
            # from the selector before closing it, then terminate at once so
            # the old process cannot touch the sockets any longer.
            for conn in self.conns:
                try:
                    self.selector.unregister(conn.sock)
                except (KeyError, ValueError):
                    pass
            try:
                self.selector.unregister(self.listen)
            except (KeyError, ValueError):
                pass
            for conn in self.conns:
                try:
                    conn.sock.close()
                except OSError:
                    pass
            try:
                self.listen.close()
            except OSError:
                pass
            try:
                self.selector.close()
            except OSError:
                pass
            os._exit(0)
        except Exception:
            if proc is not None:
                proc.kill()
                proc.wait()
            return {'error': 'handover_failed'}
        finally:
            if child_sock is not None:
                try:
                    child_sock.close()
                except OSError:
                    pass
            if parent_sock is not None:
                try:
                    parent_sock.close()
                except OSError:
                    pass

    def _build_state(self, capacity, new_release, fds, control, success):
        items = []
        for index, conn in enumerate(self.conns, start=1):
            pending = b''.join(conn.queue)
            if conn is control:
                pending += success
            items.append({
                'fd_index': index,
                'samples': list(conn.session.samples),
                'bound': (list(conn.session.bound)
                          if conn.session.bound is not None else None),
                'sequence': conn.session.sequence,
                'recv_buf': conn.line_buf.hex(),
                'half_line_open': conn.half_line_open,
                'pending_lines': [line.hex() for line in conn.pending_lines],
                'send_q': pending.hex(),
                'closing': conn.closing,
            })
        return {
            'policy': {
                'generation': self.policy.generation,
                'size': self.policy.size,
                'capacity': capacity,
            },
            'release': new_release,
            'listen_fd_index': 0,
            'conns': items,
        }

    @staticmethod
    def _successor_argv(takeover_fd):
        script = os.path.join(
            os.path.dirname(os.path.abspath(__file__)), 'batcher.py')
        if os.environ.get('BATCHER_FORCE_HANDOVER_FAILURE'):
            return ['/nonexistent/successor-binary-xyz']
        return [
            sys.executable, '-B', script,
            '--upgradeable', '--port', '0',
            '--takeover-fd', str(takeover_fd),
        ]


def _recv_exact(sock, size):
    chunks = []
    remaining = size
    while remaining:
        chunk = sock.recv(remaining)
        if not chunk:
            raise ConnectionError('takeover socket closed early')
        chunks.append(chunk)
        remaining -= len(chunk)
    return b''.join(chunks)


def take_over(takeover_fd):
    """Entry point for a freshly spawned successor process."""
    control = socket.socket(fileno=takeover_fd)
    # A one-byte buffer consumes exactly the marker that accompanied the
    # ancillary data without eating stream bytes from the state payload.
    _, ancillary, _, _ = control.recvmsg(
        1, socket.CMSG_SPACE(4 * _PASS_FD_SLOTS))
    passed = []
    for level, kind, data in ancillary:
        if level == socket.SOL_SOCKET and kind == socket.SCM_RIGHTS:
            descriptors = array.array('i')
            descriptors.frombytes(data)
            for descriptor in descriptors:
                # Inherited sockets must not leak into the next successor.
                os.set_inheritable(descriptor, False)
                passed.append(descriptor)
    length = struct.unpack('>I', _recv_exact(control, 4))[0]
    state = json.loads(_recv_exact(control, length))
    server = UpgradeServer.restore(state, passed)
    control.sendall(b'READY')
    control.close()
    server.run()


def run_upgradeable(port):
    server = UpgradeServer.bind(port)
    if port == 0:
        sys.stdout.write(json.dumps({'port': server.port}) + '\n')
        sys.stdout.flush()
    server.run()
