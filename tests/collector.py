"""Verify all three exported signals after a real Collector has decoded them."""

import argparse
from pathlib import Path
import socket
import subprocess
import tempfile
import time

from check import HOST, ROOT, free_port, running
from wire import (
    ExportLogsServiceRequest,
    ExportMetricsServiceRequest,
    ExportTraceServiceRequest,
    check_signals,
)


EXPORTER = ROOT / "bazel-bin/examples/export/export"
SIGNALS = ("traces", "logs", "metrics")


def configuration(folder, port):
    # One protobuf file per signal makes duplicate exports observable.
    lines = [
        "receivers:",
        "  otlp:",
        "    protocols:",
        "      grpc:",
        f"        endpoint: {HOST}:{port}",
        "exporters:",
    ]
    for signal in SIGNALS:
        lines.extend([
            f"  file/{signal}:",
            f"    path: '{folder / signal}.pb'",
            "    format: proto",
            "    flush_interval: 100ms",
        ])
    lines.extend([
        "service:",
        "  telemetry:",
        "    metrics:",
        "      level: none",
        "  pipelines:",
    ])
    for signal in SIGNALS:
        lines.extend([
            f"    {signal}:",
            "      receivers: [otlp]",
            f"      exporters: [file/{signal}]",
        ])
    config = folder / "collector.yaml"
    config.write_text("\n".join(lines) + "\n")
    return config


def wait_for_receiver(process, port):
    for _ in range(200):
        if process.poll() is not None:
            raise RuntimeError(f"Collector exited with {process.returncode}")
        try:
            with socket.create_connection((HOST, port), timeout=1):
                return
        except ConnectionRefusedError:
            time.sleep(0.05)
    raise TimeoutError("Collector did not open its OTLP/gRPC receiver")


def read_message(path, message):
    # The file exporter prefixes each protobuf message with its size in network byte order.
    data = path.read_bytes()
    assert len(data) > 4, path
    assert int.from_bytes(data[:4], "big") == len(data) - 4, f"expected one record in {path}"
    return message.FromString(data[4:])


def wait_for_files(folder):
    files = [folder / f"{name}.pb" for name in SIGNALS]
    for _ in range(100):
        if all(path.is_file() and path.stat().st_size for path in files):
            return
        time.sleep(0.05)
    raise TimeoutError("Collector did not flush all three signals")


def read_signals(folder):
    return (
        read_message(folder / "traces.pb", ExportTraceServiceRequest),
        read_message(folder / "logs.pb", ExportLogsServiceRequest),
        read_message(folder / "metrics.pb", ExportMetricsServiceRequest),
    )


def collect(binary, folder):
    port = free_port()
    config = configuration(folder, port)
    with running([binary, "--config", config]) as process:
        wait_for_receiver(process, port)
        output = subprocess.check_output([EXPORTER, str(port)], text=True, timeout=20)
        assert output.splitlines() == ["trace ok", "logs ok", "metrics ok"], output
        wait_for_files(folder)

    check_signals(*read_signals(folder))
    print("Collector received one span, one log and one cumulative point with a matching exemplar")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--collector", default="otelcol")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as folder:
        collect(args.collector, Path(folder))
