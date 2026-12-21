# Purpose: Serve Prometheus metrics for HTTP traffic and database-backed queue observations.
# Notes: No session is required and OpenAPI hides this endpoint; restrict scrape access.

"""Internal Prometheus exposition, independent of sessions and readiness probes."""

from fastapi import APIRouter, Response
from prometheus_client import CONTENT_TYPE_LATEST

from app.api.dependencies import Monitoring

router = APIRouter()


# Purpose: Render this application's Prometheus registry with its exposition content type.
# References: FastAPI GET /metrics via router registration in app/main.py:create_app.
@router.get("/metrics", include_in_schema=False)
def metrics(monitoring: Monitoring) -> Response:
    return Response(monitoring.render(), headers={"Content-Type": CONTENT_TYPE_LATEST})
