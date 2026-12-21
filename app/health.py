# Purpose: Translate database and migration checks into the API readiness state.
# Notes: A ready result does not establish Kafka, worker, or inference service health.

"""API readiness observes only its database and schema, independently of workers."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Readiness:
    status: str
    error_code: str | None = None


# Purpose: Probe storage and map success or failure to the API readiness result.
# References: app/api/routes/health.py:ready; app/api/routes/runtime.py:runtime;
# tests/unit/test_admission.py:test_readiness_depends_on_database_only.
def check_readiness(store) -> Readiness:
    try:
        store.ping()
    except Exception:
        return Readiness(status="storage_unavailable", error_code="storage_unavailable")
    return Readiness(status="ready")
