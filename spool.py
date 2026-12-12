"""Durable ordered spool shared by independent sampling, QC and archive peers.

Completed batches are appended to one global ticket order.  Both consumers
advance their own confirmed position; a retained batch (and its sample
credits) is released only once *both* consumers have confirmed it.

The on-disk representation is deliberately small and updated in place:

``spool.data``
    ``SLOT_LIMIT`` fixed regions of ``SAMPLES_PER_SLOT`` little-endian int16
    values.  A retained batch owns one whole region.  Because the largest
    batch is ``SAMPLES_PER_SLOT`` samples, this is also the largest possible
    number of retained samples at once (``Q <= 32768``).

``spool.meta``
    A fixed-size header (policy, next ticket, consumer positions) followed by
    one fixed-size record per storage slot.

Individual writes are a few dozen bytes, so the total bytes written by the
service stays far below the 4 MiB budget even across hundreds of rounds.
"""
import fcntl
import os
import struct
import threading

MAGIC = b'BSPOOL\x00\x01'
VERSION = 1
SLOT_LIMIT = 512
SAMPLES_PER_SLOT = 64
SLOT_BYTES = SAMPLES_PER_SLOT * 2
DATA_SIZE = SLOT_LIMIT * SLOT_BYTES

# magic, version, q, next_ticket, qc_pos, archive_pos, generation, size
HEADER = struct.Struct('<8sIIQQQQI4x')
# used, ticket, generation, batch, length
ENTRY = struct.Struct('<B3xQIIH2x')
META_SIZE = HEADER.size + SLOT_LIMIT * ENTRY.size

CONSUMERS = ('qc', 'archive')


class SpoolError(Exception):
    """Raised when the state directory cannot be used."""


class Spool:
    def __init__(self, directory, q):
        if type(q) is not int or not 64 <= q <= 32768:
            raise SpoolError('spool samples must be between 64 and 32768')
        self.directory = directory
        self.q = q
        self.lock = threading.Lock()
        self.half_credits = 0
        self.half_count = 0
        self.retained_credits = 0
        self.retained_count = 0
        self.next_ticket = 0
        self.qc_pos = 0
        self.archive_pos = 0
        self.generation = 0
        self.size = 3
        self.entries = {}
        self.free_slots = []
        try:
            os.makedirs(directory, exist_ok=True)
        except OSError as error:
            raise SpoolError(f'cannot create spool directory: {error}') from error
        self.lock_path = os.path.join(directory, 'spool.lock')
        self.meta_path = os.path.join(directory, 'spool.meta')
        self.data_path = os.path.join(directory, 'spool.data')
        try:
            self.lock_fd = os.open(
                self.lock_path, os.O_RDWR | os.O_CREAT, 0o644)
        except OSError as error:
            raise SpoolError(f'cannot open spool lock: {error}') from error
        try:
            fcntl.flock(self.lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as error:
            os.close(self.lock_fd)
            raise SpoolError(
                'spool directory is already in use by another process') from error
        try:
            self.data_fd = os.open(
                self.data_path, os.O_RDWR | os.O_CREAT, 0o644)
            self.meta_fd = os.open(
                self.meta_path, os.O_RDWR | os.O_CREAT, 0o644)
        except OSError as error:
            raise SpoolError(f'cannot open spool files: {error}') from error
        try:
            self._load_or_create()
        except Exception:
            self.close()
            raise

    # ------------------------------------------------------------- persistence

    def _load_or_create(self):
        meta_size = os.fstat(self.meta_fd).st_size
        header_bytes = (os.pread(self.meta_fd, HEADER.size, 0)
                        if meta_size >= HEADER.size else b'')
        if not header_bytes or header_bytes[:8] != MAGIC:
            self._create()
            return
        (_, version, q, next_ticket, qc_pos, archive_pos,
         generation, size) = HEADER.unpack(header_bytes)
        if version != VERSION:
            raise SpoolError(f'unsupported spool version {version}')
        if q != self.q:
            raise SpoolError(
                f'spool was created with --spool-samples {q}, not {self.q}')
        if not 1 <= size <= 64:
            raise SpoolError('corrupt spool size')
        # Make sure both files cover their full fixed extent; a truncated
        # tail is treated as empty slots.
        if os.fstat(self.data_fd).st_size < DATA_SIZE:
            os.ftruncate(self.data_fd, DATA_SIZE)
        if meta_size < META_SIZE:
            os.ftruncate(self.meta_fd, META_SIZE)
        raw = os.pread(self.meta_fd, SLOT_LIMIT * ENTRY.size, HEADER.size)
        used_slots = set()
        highest = 0
        for slot in range(SLOT_LIMIT):
            offset = slot * ENTRY.size
            if offset + ENTRY.size > len(raw):
                break
            used, ticket, gen, batch, length = ENTRY.unpack_from(raw, offset)
            if not used or ticket == 0 or not 1 <= length <= SAMPLES_PER_SLOT:
                continue
            used_slots.add(slot)
            self.entries[slot] = (ticket, gen, batch, length)
            self.retained_credits += length
            highest = max(highest, ticket)
        self.retained_count = len(self.entries)
        self.free_slots = [slot for slot in range(SLOT_LIMIT)
                           if slot not in used_slots]
        self.next_ticket = max(next_ticket, highest)
        self.qc_pos = qc_pos
        self.archive_pos = archive_pos
        self.generation = generation
        self.size = size
        # Batches already confirmed by both sides need not occupy a slot.
        self._free_settled_locked()

    def _create(self):
        os.ftruncate(self.data_fd, DATA_SIZE)
        os.ftruncate(self.meta_fd, META_SIZE)
        os.pwrite(self.meta_fd, b'\x00' * (SLOT_LIMIT * ENTRY.size),
                  HEADER.size)
        self.next_ticket = 0
        self.qc_pos = 0
        self.archive_pos = 0
        self.generation = 0
        self.size = 3
        self.entries = {}
        self.retained_credits = 0
        self.retained_count = 0
        self.free_slots = list(range(SLOT_LIMIT))
        self._write_header()

    def _write_header(self):
        blob = HEADER.pack(
            MAGIC, VERSION, self.q, self.next_ticket,
            self.qc_pos, self.archive_pos, self.generation, self.size)
        os.pwrite(self.meta_fd, blob, 0)

    def _free_settled_locked(self):
        threshold = min(self.qc_pos, self.archive_pos)
        if threshold <= 0:
            return
        empty = ENTRY.pack(0, 0, 0, 0, 0)
        for slot, (ticket, _, _, length) in list(self.entries.items()):
            if ticket <= threshold:
                self.retained_credits -= length
                self.retained_count -= 1
                del self.entries[slot]
                self.free_slots.append(slot)
                # Clear the on-disk record so it cannot be resurrected as a
                # retained batch on the next start.
                os.pwrite(self.meta_fd, empty,
                          HEADER.size + slot * ENTRY.size)

    # --------------------------------------------------------------- capacity

    def try_open(self):
        """Atomically reserve credits and a slot for a new partial batch.

        Returns the bound ``(generation, size)`` on success or ``None`` when
        either the sample credit or the slot limit is exhausted.  The caller
        must have checked that no batch is bound on its connection.
        """
        with self.lock:
            size = self.size
            if (self.retained_credits + self.half_credits + size > self.q):
                return None
            if self.retained_count + self.half_count + 1 > SLOT_LIMIT:
                return None
            self.half_credits += size
            self.half_count += 1
            return self.generation, size

    def release_half(self, bound_size):
        """Return the reservation of a half batch that will never complete."""
        with self.lock:
            self.half_credits = max(0, self.half_credits - bound_size)
            self.half_count = max(0, self.half_count - 1)

    def commit(self, bound, batch, samples):
        """Turn an open half batch into a retained, ticketed batch."""
        generation, bound_size = bound
        length = len(samples)
        with self.lock:
            self.half_credits = max(0, self.half_credits - bound_size)
            self.half_count = max(0, self.half_count - 1)
            slot = self.free_slots.pop()
            ticket = self.next_ticket + 1
            self.next_ticket = ticket
            self.entries[slot] = (
                ticket, generation, batch['batch'], length)
            self.retained_credits += length
            self.retained_count += 1
            data = struct.pack('<%dh' % length, *samples)
            os.pwrite(self.data_fd, data, slot * SLOT_BYTES)
            os.pwrite(
                self.meta_fd,
                ENTRY.pack(1, ticket, generation, batch['batch'], length),
                HEADER.size + slot * ENTRY.size)
            self._write_header()
            return ticket

    # ----------------------------------------------------------------- policy

    def resize(self, expected, size):
        if (type(expected) is not int or type(size) is not int
                or not 1 <= size <= 64):
            raise ValueError('invalid generation or batch size')
        with self.lock:
            if expected != self.generation:
                raise ValueError('stale policy')
            self.generation = expected + 1
            self.size = size
            self._write_header()
            return {'generation': self.generation, 'size': self.size}

    # --------------------------------------------------------------- consumers

    def pull(self, consumer, limit):
        with self.lock:
            position = (self.qc_pos if consumer == 'qc'
                        else self.archive_pos)
            selected = sorted(
                ((slot, entry) for slot, entry in self.entries.items()
                 if entry[0] > position),
                key=lambda pair: pair[1][0])[:limit]
            items = []
            for slot, (ticket, generation, batch, length) in selected:
                # Read under the lock so a concurrent ack/commit cannot
                # recycle the slot between selecting and reading it.
                raw = os.pread(self.data_fd, length * 2, slot * SLOT_BYTES)
                usable = len(raw) // 2
                samples = list(struct.unpack(
                    '<%dh' % usable, raw[:usable * 2]))
                items.append({
                    'ticket': ticket,
                    'batch': batch,
                    'generation': generation,
                    'samples': samples,
                })
            return items

    def ack(self, consumer, through, pulled_max):
        """Advance a consumer's confirmed prefix.

        Returns ``('ok', position)`` or ``('not_pulled', position)``.  A
        re-report at or behind the current position is accepted without
        advancing; only a *new* confirmation must not exceed what this
        connection has actually pulled.
        """
        with self.lock:
            if consumer == 'qc':
                position = self.qc_pos
            else:
                position = self.archive_pos
            if through <= position:
                return 'ok', position
            if through > pulled_max:
                return 'not_pulled', position
            if consumer == 'qc':
                self.qc_pos = through
            else:
                self.archive_pos = through
            self._write_header()
            self._free_settled_locked()
            return 'ok', through

    # ------------------------------------------------------------------ close

    def close(self):
        for name in ('data_fd', 'meta_fd', 'lock_fd'):
            descriptor = getattr(self, name, None)
            if descriptor is not None:
                try:
                    os.close(descriptor)
                except OSError:
                    pass
                setattr(self, name, None)
