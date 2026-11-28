"""OpenTelemetry tracing shared by every service.

When OTEL_EXPORTER_OTLP_ENDPOINT is set, spans are batched and exported over
OTLP/HTTP (to Jaeger in docker-compose). When it is not set, the global no-op
tracer is used, so instrumented code costs nothing in tests.

Trace context crosses process boundaries three ways in this system:
  * HTTP (gateway -> inference -> Ollama): W3C ``traceparent`` header, injected
    by the httpx instrumentation and extracted by the FastAPI instrumentation;
  * the async ingestion queue: ``traceparent`` stored in the Redis Stream
    message and extracted by the worker (see ``inject`` / ``extract``);
  * the browser: the gateway returns ``X-Trace-Id`` so the UI can fetch it.
"""

from __future__ import annotations

import os
from typing import Optional

from opentelemetry import propagate, trace


def setup_tracing(service_name: str) -> trace.Tracer:
    endpoint = os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT")
    if endpoint:
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor

        provider = TracerProvider(resource=Resource.create({"service.name": service_name}))
        provider.add_span_processor(BatchSpanProcessor(
            OTLPSpanExporter(endpoint=f"{endpoint.rstrip('/')}/v1/traces"),
            schedule_delay_millis=500,  # traces appear in the UI within ~1 s
        ))
        trace.set_tracer_provider(provider)
    return trace.get_tracer(service_name)


def current_trace_id() -> Optional[str]:
    ctx = trace.get_current_span().get_span_context()
    return format(ctx.trace_id, "032x") if ctx.is_valid else None


def inject() -> dict:
    """Current trace context as a plain dict (for a queue message)."""
    carrier: dict = {}
    propagate.inject(carrier)
    return carrier


def extract(carrier: dict):
    return propagate.extract(carrier)
