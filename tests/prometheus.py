"""Run a disposable Prometheus process against the Rattle h2c server.

The loopback TLS relay only negotiates h2 and copies bytes. It cannot parse,
rewrite or translate HTTP. No certificates or scrape data survive this test.
"""

import argparse
import asyncio
import json
from pathlib import Path
import socket
import ssl
import subprocess
import tempfile
from urllib.request import urlopen

from check import Client, HOST, free_port, running, server


async def copy(reader, writer):
    while data := await reader.read(65536):
        writer.write(data)
        await writer.drain()


async def relay(reader, writer, port, negotiated):
    upstream = None
    try:
        assert writer.get_extra_info("ssl_object").selected_alpn_protocol() == "h2"
        negotiated.set()
        source, upstream = await asyncio.open_connection(HOST, port)
        sent = asyncio.create_task(copy(reader, upstream))
        received = asyncio.create_task(copy(source, writer))
        try:
            await asyncio.wait([sent, received], return_when=asyncio.FIRST_COMPLETED)
        finally:
            sent.cancel()
            received.cancel()
            await asyncio.gather(sent, received, return_exceptions=True)
    finally:
        if upstream is not None:
            upstream.close()
        writer.close()


def tls_context(folder):
    key = folder / "server.key"
    certificate = folder / "server.crt"
    subprocess.run([
        "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
        "-subj", "/CN=localhost", "-addext", f"subjectAltName=IP:{HOST}",
        "-keyout", key, "-out", certificate,
    ], check=True, stderr=subprocess.PIPE, timeout=15)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(certificate, key)
    context.set_alpn_protocols(["h2"])
    return context


def query(port, name):
    with urlopen(f"http://{HOST}:{port}/api/v1/query?query={name}", timeout=2) as response:
        result = json.load(response)
    assert result["status"] == "success"
    series = result["data"]["result"]
    if not series:
        return None
    assert len(series) == 1
    return float(series[0]["value"][1])


async def check(binary, folder, port):
    negotiated = asyncio.Event()
    endpoint = await asyncio.start_server(
        lambda reader, writer: relay(reader, writer, port, negotiated),
        HOST, 0, ssl=tls_context(folder),
    )
    async with endpoint:
        tls_port = endpoint.sockets[0].getsockname()[1]
        api = free_port()
        config = folder / "prometheus.yml"
        config.write_text(f"""global:
  scrape_interval: 1s
  scrape_timeout: 900ms
scrape_configs:
  - job_name: rattle
    scheme: https
    enable_http2: true
    scrape_protocols: [PrometheusText0.0.4]
    tls_config:
      ca_file: server.crt
    static_configs:
      - targets: ["{HOST}:{tls_port}"]
""")
        with running([
            binary, f"--config.file={config}", f"--storage.tsdb.path={folder / 'data'}",
            f"--web.listen-address={HOST}:{api}", "--log.level=warn",
        ]) as process:
            await asyncio.wait_for(negotiated.wait(), timeout=20)
            for _ in range(40):
                if process.poll() is not None:
                    raise RuntimeError("Prometheus exited")
                await asyncio.sleep(0.25)
                count = await asyncio.to_thread(query, api, "rattle_http_responses_total")
                if count == 2:
                    break
            else:
                raise TimeoutError("Prometheus did not ingest the expected responses")
            assert await asyncio.to_thread(query, api, "up") == 1
            assert await asyncio.to_thread(query, api, "rattle_http_server_errors_total") == 1
            assert await asyncio.to_thread(query, api, "rattle_http_duration_seconds_count") == 2
            print("Prometheus scraped over h2 and queried two responses, one 5xx and two durations")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prometheus", default="prometheus")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as directory, server() as port:
        with socket.create_connection((HOST, port), timeout=4) as connection:
            client = Client(connection)
            client.wait(client.request("/"), 204)
            client.wait(client.request("/fail"), 503)
        asyncio.run(check(args.prometheus, Path(directory), port))
