# OTLP wire fixture

The [Bazel target](BUILD.bazel) generates one Rattle crate from the eight upstream OpenTelemetry Protocol v1.12.0 schemas. They share one definition of the common values and resource. The [module](../MODULE.bazel) pins the source archive, its digest and the Rattle generator. No generated Rattle source is checked in.

Build the fixture separately. The recorder and Prometheus encoder have no protobuf or gRPC dependency.

```sh
bazel build //tests/otlp:otlp_fixture
python3 tests/wire.py
```

The [fixture](../tests/otlp/src/main.rt) writes the raw protobuf body of one unary export request to standard output. Select `trace`, `logs` or `metrics`. Use the Python packages in [tests/requirements.txt](../tests/requirements.txt) to decode the requests with a separate implementation.

All three messages describe one synthetic 35 ms HTTP call. The [wire check](../tests/wire.py) compares the trace and span identifiers in a server span, a log record and an exemplar. The point is a cumulative monotonic sum with no identifying attributes. These IDs belong on the exemplar, never on the time series.

The [request constructors](../tests/otlp/requests/src/lib.rt) also supply the [loopback export CLI](../examples/export/src/main.rt). The independent fixture checks serialization only. The [export adapter](../export/README.md) handles actual RPCs and projects real sampled durations separately from this synthetic sum. Its reply classifier is checked independently. The fixture, generated transport and example network path have no end-to-end proof.
