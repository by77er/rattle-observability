"""Check the Linux loopback timestamps independently of server scheduling."""

import socket
import time

from check import HOST
from packet_time import PacketTimes
from sessions import stages


def check():
    with socket.socket() as listener:
        listener.bind((HOST, 0))
        listener.listen(1)
        with socket.create_connection(listener.getsockname(), timeout=3) as client, listener.accept()[0] as peer:
            peer.settimeout(3)
            client.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            peer.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            client.sendall(b"w")
            assert peer.recv(1) == b"w"
            packets = PacketTimes(client)
            starts, ends = [], []
            for group in range(4):
                starts.append(time.monotonic_ns())
                packets.start_group()
                if group == 0:
                    time.sleep(.025)
                packets.sendall(b"x")
                packets.sent_group()
                assert peer.recv(1) == b"x"
                if group == 1:
                    time.sleep(.025)
                peer.sendall(b"y")
                while not packets.readable(.5):
                    if time.monotonic_ns() - starts[-1] > 3_000_000_000:
                        raise TimeoutError("missing loopback response")
                if group == 2:
                    time.sleep(.025)
                assert packets.recv(1) == b"y"
                if group == 3:
                    time.sleep(.025)
                ends.append(time.monotonic_ns())
                packets.received(group)
            row = packets.finish(range(4), starts, 1)
            assert client.gettimeout() == 3
            row.update(width=1, latency_ns=[end - start for end, start in zip(ends, starts)])
            for i, times in enumerate(stages(row)):
                assert times[i] >= 24_000_000, (i, times)
            assert not row["mixed_reads"]
    print("Transmission, loopback, read and decode delays detected")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions must be enabled")
    check()
