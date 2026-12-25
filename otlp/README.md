# OTLP wire fixture

The [Bazel target](BUILD.bazel) generates one Rattle crate from the eight upstream OpenTelemetry Protocol v1.12.0 schemas. They share one definition of the common values and resource. The [module](../MODULE.bazel) pins the source archive, its digest and the Rattle generator. No generated Rattle source is checked in.

Build the fixture separately. The recorder and Prometheus encoder have no protobuf or gRPC dependency.

```sh
bazel build //tests/otlp:otlp_fixture
python3 tests/wire.py
```

The [fixture](../tests/otlp/src/main.rt) writes the raw protobuf body of one unary export request to standard output. Select `trace`, `logs` or `metrics`. Use the Python packages in [tests/requirements.txt](../tests/requirements.txt) to decode the requests with a separate implementation.

All three messages describe one synthetic 35 ms HTTP call. The [wire check](../tests/wire.py) compares the trace and span identifiers in a server span, a log record and an exemplar. The point is a cumulative monotonic sum with no identifying attributes. These IDs belong on the exemplar, never on the time series.

This is a serialization experiment. The binary is built without proofs. It has no queue, peer connection, retry behavior, compression, propagation or Collector acknowledgment. Real export needs an explicit mapping from local recorder state to resources and instruments, checked integer conversions, memory and time budgets, and independent Collector tests.
