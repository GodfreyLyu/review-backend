# Purpose: Expose HTTP liveness and database/schema readiness checks.
# Notes: Readiness failures return 503; neither check verifies Kafka, worker, or inference health.

"""HTTP process liveness and database/schema readiness."""

from fastapi import APIRouter, Request, Response

from app.api.dependencies import ReviewStore
from app.health import check_readiness

router = APIRouter(prefix="/health")


# Purpose: Report that the HTTP process can respond without probing external dependencies.
# References: FastAPI GET /health/live via router registration in app/main.py:create_app;
# deploy/backend.yaml:API livenessProbe.
@router.get("/live")
def live() -> dict[str, str]:
    return {"status": "alive"}


# Purpose: Report database/schema readiness and set HTTP 503 when the storage check fails.
# References: FastAPI GET /health/ready via router registration in app/main.py:create_app;
# compose.yaml:api.healthcheck; deploy/backend.yaml:API readinessProbe;
# tests/functional/test_pipeline.py:stack readiness polling.
# Other HTTP coverage: tests/functional/test_pipeline.py:
# test_real_api_outbox_kafka_worker_persistence,
# test_real_kafka_and_postgres_temporary_outages_recover;
# tests/functional/test_persistence.py:test_api_history_auth_csrf_isolation_and_no_worker.
@router.get("/ready")
def ready(request: Request, response: Response, store: ReviewStore) -> dict[str, str]:
    observation = check_readiness(store)
    if observation.error_code:
        response.status_code = 503
        request.state.error_code = observation.error_code
    return {"status": observation.status}
