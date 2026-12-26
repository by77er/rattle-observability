"""Optional Linux x86-64 loopback timestamps for the paced HTTP/2 benchmark."""

import errno
import select
import socket
import struct
import time


# Linux SO_TIMESTAMPING with software TX/RX, byte offsets and no packet payload.
# OPT_ID_TCP starts counting at the next write even if warmup bytes are unacked.
TIMESTAMPING = 37
FLAGS = (1 << 1) | (1 << 3) | (1 << 4) | (1 << 7) | (1 << 11) | (1 << 16)
IP_RECVERR = 11


def offset():
    # Convert the kernel's realtime clock to the pacing clock using the tightest bracket.
    samples = []
    for _ in range(10):
        start = time.monotonic_ns()
        wall = time.time_ns()
        end = time.monotonic_ns()
        samples.append((end - start, wall - (start + end) // 2))
    return min(samples)[1]


def stamp(ancillary):
    (raw,) = [data for level, kind, data in ancillary
              if level == socket.SOL_SOCKET and kind == TIMESTAMPING]
    sec, ns = struct.unpack_from("=qq", raw)
    return sec * 1_000_000_000 + ns


class PacketTimes:
    """Wrap a connected socket after warmup. Time each write and response read."""

    def __init__(self, conn):
        self.conn = conn
        self.origin = offset()
        self.sent = 0
        self.tx = {}
        self.rx = {}
        self.last = None
        self.ids = []
        self.construction = []
        self.started = None
        conn.setsockopt(socket.SOL_SOCKET, TIMESTAMPING, FLAGS)
        self.poll = select.poll()
        self.poll.register(conn, select.POLLIN)

    def fileno(self):
        return self.conn.fileno()

    def setsockopt(self, *args):
        self.conn.setsockopt(*args)

    def readable(self, timeout):
        # An asynchronous transmit timestamp alone can wake select(). Never wait
        # for a reply to a group that has not yet been sent.
        if not select.select([self.conn], [], [], timeout)[0]:
            return False
        for _, flags in self.poll.poll(0):
            if flags & select.POLLERR:
                self.drain()
            return bool(flags & (select.POLLIN | select.POLLHUP))
        return False

    def drain(self):
        # A positive Python timeout polls for ordinary data even with MSG_DONTWAIT.
        timeout = self.conn.gettimeout()
        self.conn.setblocking(False)
        try:
            self.read_events()
        finally:
            self.conn.settimeout(timeout)

    def read_events(self):
        while True:
            try:
                _, meta, flags, _ = self.conn.recvmsg(0, 256, socket.MSG_ERRQUEUE | socket.MSG_DONTWAIT)
            except BlockingIOError:
                return
            assert not flags & socket.MSG_CTRUNC
            (info,) = [data for level, kind, data in meta
                       if level == socket.SOL_IP and kind == IP_RECVERR]
            error, origin, _, _, _, event, byte = struct.unpack_from("=IBBBBII", info)
            if (error, origin, event) != (errno.ENOMSG, 4, 0):
                raise ValueError(("unexpected TCP timestamp event", error, origin, event, byte))
            # Keep the first transmission if Linux timestamps a retransmit.
            self.tx.setdefault(byte, stamp(meta) - self.origin)

    def sendall(self, data):
        if self.started is not None:
            self.construction.append(time.thread_time_ns() - self.started)
            self.started = None
        self.conn.sendall(data)
        self.sent += len(data)

    def recv(self, size):
        data, meta, flags, _ = self.conn.recvmsg(size, 256)
        if data:
            read = time.monotonic_ns()
            assert not flags & socket.MSG_CTRUNC
            self.last = (stamp(meta) - self.origin, read)
        return data

    def start_group(self):
        self.started = time.thread_time_ns()

    def sent_group(self):
        self.ids.append(self.sent - 1)
        self.drain()

    def received(self, stream):
        # For coalesced replies this is the timestamp of the last packet in the read.
        self.rx[stream] = self.last

    def finish(self, streams, starts, width):
        self.drain()
        self.conn.setsockopt(socket.SOL_SOCKET, TIMESTAMPING, 0)
        if abs(offset() - self.origin) > 50_000:
            raise ValueError("wall clock changed during measurement")
        if any(key not in self.tx for key in self.ids):
            raise ValueError("missing TCP transmit timestamp for a group")
        sends = [self.tx[key] for key in self.ids]
        self.group_tx = [tx + self.origin for tx in sends]
        assert len(sends) == len(self.construction)
        groups = {}
        for i, key in enumerate(streams):
            groups.setdefault(self.rx[key], set()).add(i // width)
        return dict(construct_cpu_ns=self.construction,
                    to_tx_ns=[tx - start for tx, start in zip(sends, starts, strict=True)],
                    wire_ns=[self.rx[key][0] - sends[i // width]
                             for i, key in enumerate(streams)],
                    read_ns=[self.rx[key][1] - self.rx[key][0] for key in streams],
                    mixed_reads=[i for i, k in enumerate(streams) if len(groups[self.rx[k]]) > 1])

    def handler_windows(self, spans, width):
        # With one group outstanding and complete delivery, the next group's
        # spans start after the previous replies. No per-stream join is needed.
        ordered = sorted(spans)
        assert len(ordered) == len(self.group_tx) * width
        windows = []
        for i, tx in enumerate(self.group_tx):
            group = ordered[i * width:(i + 1) * width]
            windows.append([group[0][0] - tx, max(end for _, end in group) - tx])
        return windows
