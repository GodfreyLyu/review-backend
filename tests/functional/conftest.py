# Purpose: Set up real PostgreSQL, migrations, storage and settings for functional tests.
# Notes: The store fixture truncates business tables; BACKEND_TEST_DATABASE_URL must name a test DB.
# Use a dedicated database whose name contains test, run its tests serially and never use app data.
# Tests skip when no test database URL is provided.
"""Dedicated PostgreSQL test database only; never migrate or truncate application data."""

import os
from urllib.parse import urlsplit

import pytest

from app.config import Settings
from app.persistence.storage import Store


# Purpose: Read the explicit test database URL and reject a database name without test before setup.
# References: pytest fixture injection in tests/functional/conftest.py: database, store and
# settings.
@pytest.fixture
def database_url():
    url = os.getenv("BACKEND_TEST_DATABASE_URL")
    if not url:
        pytest.skip("BACKEND_TEST_DATABASE_URL is required for PostgreSQL functional tests")
    name = urlsplit(url).path.rsplit("/", 1)[-1]
    if "test" not in name.lower():
        pytest.fail("Functional database name must contain 'test'; refusing destructive setup")
    return url


# Purpose: Expose the validated test database URL to the real pipeline fixture.
# References: pytest fixture injection in tests/functional/test_pipeline.py: stack.
@pytest.fixture
def database(database_url):
    return database_url


# Purpose: Apply migrations, truncate test business tables and recreate the shared inference slot.
# References: pytest fixture injection in tests/functional/test_pipeline.py: stack; also the test
# functions in tests/functional/test_persistence.py.
@pytest.fixture
def store(database_url):
    result = Store(database_url)
    result.initialize()
    with result.connection(write=True) as db:
        db.execute(
            "TRUNCATE outbox,kafka_dlq,rate_limits,sessions,inference_slots,reviews,users CASCADE"
        )
        db.execute("INSERT INTO inference_slots VALUES ('default',NULL)")
    yield result


# Purpose: Provide test-only application settings bound to the isolated PostgreSQL database.
# References: pytest fixture injection in tests/functional/test_persistence.py:
# test_api_history_auth_csrf_isolation_and_no_worker and
# test_sessions_shared_across_api_replicas_and_logout_revokes_them.
@pytest.fixture
def settings(database_url):
    return Settings(
        environment="test",
        database_url=database_url,
        signing_secret="functional-test-secret-" * 3,
        allowed_origin="http://testserver",
        cookie_secure=False,
        kafka_bootstrap_servers=os.getenv(
            "BACKEND_TEST_KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:59092"
        ),
        thrift_host="127.0.0.1",
        queue_capacity=8,
        login_rate_limit=100,
        submission_rate_limit=60,
        worker_lease_seconds=3,
    )
