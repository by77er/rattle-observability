"""Check a streaming response across HTTP/2 flow control, resets and connection loss."""

import socket
import time

from check import Client, HISTOGRAM, HOST, samples, server


def expect_counts(scraper, completed, resets):
    # The peer's reset and a scrape can arrive on independent connections.
    deadline = time.monotonic() + 2
    while True:
        values = samples(scraper.scrape())
        observed = (values["rattle_http_responses_total"], values["rattle_http_resets_total"])
        if observed == (completed, resets):
            assert values[HISTOGRAM + "_count"] == completed + resets
            assert values["rattle_http_missed_total"] == 0
            return
        if time.monotonic() > deadline:
            raise AssertionError((observed, (completed, resets)))
        time.sleep(0.01)


def blocked(client):
    stream = client.request("/stream")
    while stream not in client.headers:
        client.receive()
    assert client.headers[stream][":status"] == "200"
    assert stream not in client.ended
    assert not client.data[stream]
    return stream


def exercise(enabled):
    options = [] if enabled else ["--disabled"]
    with server(*options) as port:
        with socket.create_connection((HOST, port), timeout=5) as control:
            scraper = Client(control)
            with socket.create_connection((HOST, port), timeout=5) as connection:
                client = Client(connection, pause=True)
                first = blocked(client)
                second = blocked(client)
                expect_counts(scraper, 0, 0)

                # Finish the later stream while the earlier one still has zero credit.
                client.h2.increment_flow_control_window(64, stream_id=second)
                client.flush()
                body = client.wait(second)
                assert body == b"first\nlast\n"
                trailers = client.trailers[second]
                assert trailers == {"x-end": "complete"}
                expect_counts(scraper, int(enabled), 0)

                client.h2.reset_stream(first, error_code=8)
                client.flush()
                expect_counts(scraper, int(enabled), int(enabled))
                blocked(client)
                # Drop the TCP connection with another unfinished stream.

            expect_counts(scraper, int(enabled), 2 * int(enabled))
            scraper.wait(scraper.request("/"), 204)
            expect_counts(scraper, 2 * int(enabled), 2 * int(enabled))
            return body, trailers


if __name__ == "__main__":
    enabled_reply = exercise(True)
    disabled_reply = exercise(False)
    assert enabled_reply == disabled_reply
    print("HTTP/2 trailers, overlapping streams, peer reset and connection loss passed")
