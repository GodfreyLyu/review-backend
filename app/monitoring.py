# Purpose: Expose HTTP, admission, and rejection metrics plus database-backed queue observations.
# Notes: Counters are process-local; queue_depth counts queued reviews, capacity limits all active.
# Keep labels bounded and content-free; collection failures must not change admission behavior.

"""Content-free API observations; worker and inference health are separate."""

import time
from functools import wraps

from prometheus_client import CollectorRegistry, Counter, Histogram, generate_latest
from prometheus_client.core import GaugeMetricFamily

from app.logging import SAFE_ERROR_CODES, SAFE_ROUTES
from app.persistence.storage import Store

HTTP_METHODS = frozenset({"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"})
HTTP_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10)


# Purpose: Wrap metric updates so observability failures do not change business behavior.
# References: Decorates app/monitoring.py:Metrics.http_response, submitted, rejected.
def best_effort(method):
    """Observability failure must not change admission behavior."""

    # Purpose: Invoke a metric update while suppressing instrumentation exceptions.
    # References: Returned by app/monitoring.py:best_effort as the wrapper for Metrics metric update
    # methods.
    @wraps(method)
    def record(*args, **kwargs):
        try:
            return method(*args, **kwargs)
        except Exception:
            return None

    return record


class QueueCollector:
    # Purpose: Bind the database adapter and configured active capacity used by queue observations.
    # References: app/monitoring.py:Metrics.__init__.
    def __init__(self, store: Store, capacity: int) -> None:
        self.store, self.capacity = store, capacity

    # Purpose: Yield queue capacity, depth, age, and collection-success metrics from the database
    # snapshot.
    # References: Prometheus registry collection via app/monitoring.py:Metrics.render,
    # after registration in Metrics.__init__.
    def collect(self):
        yield GaugeMetricFamily(
            "review_queue_capacity", "Configured outstanding review capacity.", value=self.capacity
        )
        try:
            depth, oldest = self.store.queue_snapshot()
        except Exception:
            yield GaugeMetricFamily(
                "review_metrics_collection_success",
                "Whether the queue snapshot was collected.",
                value=0,
            )
            return
        yield GaugeMetricFamily("review_queue_depth", "Persisted waiting reviews.", value=depth)
        yield GaugeMetricFamily(
            "review_queue_oldest_age_seconds",
            "Age of the oldest waiting review.",
            value=max(0, time.time() - oldest) if oldest is not None else 0,
        )
        yield GaugeMetricFamily(
            "review_metrics_collection_success",
            "Whether the queue snapshot was collected.",
            value=1,
        )


class Metrics:
    # Purpose: Create the per-application registry, queue collector, counters, and HTTP latency
    # histogram.
    # References: app/main.py:create_app.
    def __init__(self, store: Store, capacity: int) -> None:
        self.registry = CollectorRegistry()
        self.registry.register(QueueCollector(store, capacity))
        self.http_requests = Counter(
            "review_http_requests_total",
            "API responses excluding metrics scrapes.",
            ("method", "route", "status"),
            registry=self.registry,
        )
        self.http_duration = Histogram(
            "review_http_request_duration_seconds",
            "Time until response headers start.",
            ("method", "route"),
            buckets=HTTP_BUCKETS,
            registry=self.registry,
        )
        self.submissions = Counter(
            "review_submissions_total",
            "New reviews admitted by this API process.",
            registry=self.registry,
        )
        self.rejections = Counter(
            "review_rejections_total",
            "Admission rejections by this API process.",
            ("reason",),
            registry=self.registry,
        )

    # Purpose: Record bounded HTTP request labels and elapsed time until response headers start.
    # References: app/api/middleware.py:RequestGuard.__call__.safe_send.
    @best_effort
    def http_response(self, method: str, route: str | None, status: int, duration: float) -> None:
        method = method if method in HTTP_METHODS else "OTHER"
        route = route if route in SAFE_ROUTES else "unknown"
        status = str(status) if 100 <= status <= 599 else "unknown"
        self.http_requests.labels(method, route, status).inc()
        self.http_duration.labels(method, route).observe(max(0, duration))

    # Purpose: Count a newly admitted review in this API process.
    # References: app/application/admission.py:ReviewService.submit.
    @best_effort
    def submitted(self) -> None:
        self.submissions.inc()

    # Purpose: Count an admission rejection under an approved reason label.
    # References: app/application/admission.py:ReviewService.submit.
    @best_effort
    def rejected(self, reason: str) -> None:
        self.rejections.labels(reason if reason in SAFE_ERROR_CODES else "internal_error").inc()

    # Purpose: Generate Prometheus exposition bytes from the application registry.
    # References: app/api/routes/metrics.py:metrics.
    def render(self) -> bytes:
        return generate_latest(self.registry)
