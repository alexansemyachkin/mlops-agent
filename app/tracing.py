# Трассировка: каждый этап запроса пишется (1) в OpenTelemetry -> Jaeger для просмотра
# и (2) в JSON-список, который сохраняется в requests.trace (для eval и экспорта).
import json
import time
from contextlib import contextmanager

from app import settings

_tracer = None
if settings.OTEL_ENDPOINT:
    from opentelemetry import trace as otel
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor

    provider = TracerProvider(resource=Resource.create({"service.name": "nimbus-agent"}))
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=f"{settings.OTEL_ENDPOINT}/v1/traces")))
    otel.set_tracer_provider(provider)
    _tracer = otel.get_tracer("nimbus-agent")

SECRET_KEYS = {"authorization", "token", "api_key", "x-service-token"}


def _clean(v):
    # в трассу не попадают секреты; длинные значения режем
    if isinstance(v, dict):
        return {k: ("***" if k.lower() in SECRET_KEYS else _clean(x)) for k, x in v.items()}
    if isinstance(v, list):
        return [_clean(x) for x in v]
    if isinstance(v, str) and len(v) > 4000:
        return v[:4000] + "...[cut]"
    return v


class Trace:
    def __init__(self, request_id, root_attrs):
        self.request_id = request_id
        self.t0 = time.perf_counter()
        self.spans = []
        self._root_cm = None
        self._root = None
        if _tracer:
            self._root_cm = _tracer.start_as_current_span("chat_request")
            self._root = self._root_cm.__enter__()
            self._root.set_attribute("request_id", request_id)
            for k, v in root_attrs.items():
                self._root.set_attribute(k, str(v))
        self.event("request_start", **root_attrs)

    @property
    def otel_trace_id(self):
        if self._root is None:
            return None
        return format(self._root.get_span_context().trace_id, "032x")

    def event(self, name, **attrs):
        self.spans.append({"name": name, "t_ms": round((time.perf_counter() - self.t0) * 1000, 1),
                           **_clean(attrs)})

    @contextmanager
    def span(self, name, **attrs):
        rec = {"name": name, "t_ms": round((time.perf_counter() - self.t0) * 1000, 1), **_clean(attrs)}
        self.spans.append(rec)
        start = time.perf_counter()
        otel_cm = _tracer.start_as_current_span(name) if _tracer else None
        otel_span = otel_cm.__enter__() if otel_cm else None
        try:
            yield rec
            rec.setdefault("status", "ok")
        except BaseException as e:
            rec["status"] = "error"
            rec["error"] = f"{type(e).__name__}: {e}"[:500]
            raise
        finally:
            rec["duration_ms"] = round((time.perf_counter() - start) * 1000, 1)
            if otel_span is not None:
                for k, v in rec.items():
                    if k != "name":
                        otel_span.set_attribute(k, v if isinstance(v, (int, float, bool, str)) else json.dumps(v, ensure_ascii=False)[:4000])
                otel_cm.__exit__(None, None, None)

    def close(self, **attrs):
        self.event("request_end", **attrs)
        if self._root_cm:
            for k, v in attrs.items():
                self._root.set_attribute(k, str(v))
            self._root_cm.__exit__(None, None, None)
