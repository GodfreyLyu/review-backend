# Purpose: Register HTTP test accounts and copy the returned CSRF token into client headers.
# Notes: Callers must configure an allowed Origin; this helper does not start inference services.
"""HTTP test helpers; no inference implementation is imported."""


# Purpose: Register a test account, assert success and install its CSRF token on the client.
# References: tests/functional/test_persistence.py:
# test_api_history_auth_csrf_isolation_and_no_worker and
# test_sessions_shared_across_api_replicas_and_logout_revokes_them.
def register(client, name="alice", password="correct-horse-battery"):
    response = client.post("/api/v1/auth/register", json={"login_id": name, "password": password})
    assert response.status_code == 201, response.text
    client.headers["X-CSRF-Token"] = response.json()["csrf_token"]
    return response
