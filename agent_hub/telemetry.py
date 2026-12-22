"""Optional OpenTelemetry instrumentation for Agent Communication Hub."""

from __future__ import annotations

import logging
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, Iterator

from opentelemetry import trace

if TYPE_CHECKING:
    from fastapi import FastAPI
    from agent_hub.config import HubSettings

logger = logging.getLogger(__name__)
_tracer = trace.get_tracer("agent_hub")


@contextmanager
def trace_span(name: str, **attributes: Any) -> Iterator[Any]:
    """Start an OpenTelemetry span if configured (zero-cost no-op otherwise)."""
    with _tracer.start_as_current_span(name) as span:
        for key, value in attributes.items():
            if value is not None:
                span.set_attribute(key, str(value) if not isinstance(value, (bool, int, float, str)) else value)
        yield span


def configure_telemetry(app: FastAPI, settings: HubSettings) -> bool:
    """Configure optional OpenTelemetry tracing & FastAPI instrumentation.

    Returns True if OpenTelemetry SDK was initialized, False otherwise.
    """
    if not settings.otel_enabled:
        return False

    try:
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor, ConsoleSpanExporter
    except ImportError:
        logger.warning(
            "HUB_OTEL_ENABLED=true but opentelemetry-sdk is not installed. "
            "Install optional extra with: pip install 'agent-comm-hub[otel]'"
        )
        return False

    resource = Resource.create({"service.name": settings.otel_service_name})
    provider = TracerProvider(resource=resource)

    if settings.otel_exporter_otlp_endpoint:
        try:
            from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter

            exporter = OTLPSpanExporter(endpoint=settings.otel_exporter_otlp_endpoint)
            provider.add_span_processor(BatchSpanProcessor(exporter))
            logger.info(
                "OpenTelemetry OTLP exporter enabled -> %s",
                settings.otel_exporter_otlp_endpoint,
            )
        except ImportError:
            logger.warning(
                "opentelemetry-exporter-otlp not installed; falling back to ConsoleSpanExporter"
            )
            provider.add_span_processor(BatchSpanProcessor(ConsoleSpanExporter()))
    else:
        provider.add_span_processor(BatchSpanProcessor(ConsoleSpanExporter()))
        logger.info("OpenTelemetry ConsoleSpanExporter enabled (no OTLP endpoint set)")

    trace.set_tracer_provider(provider)

    try:
        from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor

        FastAPIInstrumentor.instrument_app(app)
        logger.info("OpenTelemetry FastAPI instrumentation enabled")
    except ImportError:
        logger.debug("opentelemetry-instrumentation-fastapi not installed; skipping HTTP auto-instrumentation")

    return True
