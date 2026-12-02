"""Regenerates the binary OTLP fixtures with the official `opentelemetry-proto` Python package.

The fixtures are encoded by Google's protobuf runtime from the upstream `.proto` definitions, so
they check `lumen-pulse-otlp`'s hand-declared field tags against an independent encoder. They
also set fields Lumen Pulse does not read (trace state, flags, dropped counts, schema URLs, link
attributes) to prove those are skipped cleanly.

    python3 -m venv .venv && .venv/bin/pip install opentelemetry-proto
    .venv/bin/python crates/lumen-pulse-otlp/tests/fixtures/generate.py
"""

from pathlib import Path

from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceRequest
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest
from opentelemetry.proto.common.v1.common_pb2 import (
    AnyValue,
    ArrayValue,
    InstrumentationScope,
    KeyValue,
    KeyValueList,
)
from opentelemetry.proto.logs.v1.logs_pb2 import LogRecord, ResourceLogs, ScopeLogs
from opentelemetry.proto.resource.v1.resource_pb2 import Resource
from opentelemetry.proto.trace.v1.trace_pb2 import ResourceSpans, ScopeSpans, Span, Status

OUT = Path(__file__).parent
TRACE_ID = bytes.fromhex("5b8efff798038103d269b633813fc60c")
ROOT = bytes.fromhex("eee19b7ec3c1b174")
CHILD = bytes.fromhex("eee19b7ec3c1b173")
T0 = 1_544_712_660_000_000_000


def kv(key, **value):
    return KeyValue(key=key, value=AnyValue(**value))


resource = Resource(
    attributes=[kv("service.name", string_value="checkout"), kv("host.name", string_value="vps-1")],
    dropped_attributes_count=1,
)
scope = InstrumentationScope(name="io.opentelemetry.http", version="1.2.3", dropped_attributes_count=2)

traces = ExportTraceServiceRequest(
    resource_spans=[
        ResourceSpans(
            resource=resource,
            schema_url="https://opentelemetry.io/schemas/1.26.0",
            scope_spans=[
                ScopeSpans(
                    scope=scope,
                    schema_url="https://opentelemetry.io/schemas/1.26.0",
                    spans=[
                        Span(
                            trace_id=TRACE_ID,
                            span_id=ROOT,
                            trace_state="vendor=1",
                            flags=0x101,
                            name="POST /api/orders",
                            kind=Span.SPAN_KIND_SERVER,
                            start_time_unix_nano=T0,
                            end_time_unix_nano=T0 + 412_000_000,
                            attributes=[
                                kv("http.response.status_code", int_value=504),
                                kv("http.route", string_value="/api/orders"),
                                kv("retryable", bool_value=True),
                                kv("load", double_value=0.75),
                                kv("payload", bytes_value=b"\x00\xffok"),
                                kv("tags", array_value=ArrayValue(values=[AnyValue(string_value="a"), AnyValue(int_value=-7)])),
                                kv("nested", kvlist_value=KeyValueList(values=[kv("inner", string_value="v")])),
                            ],
                            dropped_attributes_count=3,
                            events=[
                                Span.Event(
                                    time_unix_nano=T0 + 400_000_000,
                                    name="exception",
                                    attributes=[kv("exception.message", string_value="gateway timeout")],
                                    dropped_attributes_count=1,
                                )
                            ],
                            dropped_events_count=4,
                            links=[
                                Span.Link(
                                    trace_id=bytes.fromhex("0af7651916cd43dd8448eb211c80319c"),
                                    span_id=bytes.fromhex("b7ad6b7169203331"),
                                    trace_state="k=v",
                                    attributes=[kv("link.kind", string_value="follows")],
                                    flags=1,
                                )
                            ],
                            dropped_links_count=5,
                            status=Status(code=Status.STATUS_CODE_ERROR, message="upstream deadline exceeded"),
                        ),
                        Span(
                            trace_id=TRACE_ID,
                            span_id=CHILD,
                            parent_span_id=ROOT,
                            name="SELECT orders",
                            kind=Span.SPAN_KIND_CLIENT,
                            start_time_unix_nano=T0 + 5_000_000,
                            end_time_unix_nano=T0 + 45_500_000,
                            attributes=[kv("db.system", string_value="sqlite")],
                            status=Status(code=Status.STATUS_CODE_OK),
                        ),
                    ],
                )
            ],
        )
    ]
)

logs = ExportLogsServiceRequest(
    resource_logs=[
        ResourceLogs(
            resource=resource,
            scope_logs=[
                ScopeLogs(
                    scope=scope,
                    log_records=[
                        LogRecord(
                            time_unix_nano=T0 + 400_000_000,
                            observed_time_unix_nano=T0 + 401_000_000,
                            severity_number=17,
                            severity_text="ERROR",
                            body=AnyValue(string_value="payment gateway deadline exceeded after 400ms"),
                            attributes=[kv("attempt", int_value=3)],
                            dropped_attributes_count=1,
                            flags=1,
                            trace_id=TRACE_ID,
                            span_id=ROOT,
                            event_name="payment.timeout",
                        ),
                        LogRecord(
                            observed_time_unix_nano=T0 + 500_000_000,
                            severity_number=9,
                            body=AnyValue(kvlist_value=KeyValueList(values=[kv("cache", string_value="miss")])),
                        ),
                    ],
                )
            ],
        )
    ]
)

(OUT / "traces.binpb").write_bytes(traces.SerializeToString())
(OUT / "logs.binpb").write_bytes(logs.SerializeToString())
print("wrote", OUT / "traces.binpb", OUT / "logs.binpb")
