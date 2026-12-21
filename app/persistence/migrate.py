# Purpose: Apply and verify the versioned SQL migrations packaged with the backend.
# 001_initial.sql creates the initial tables, indexes and shared inference slot.
# 002_execution_budget.sql adds the first-start timestamp and fixed execution deadline.
# Notes: Run before deployment; changed checksums and a newer database schema are rejected.
# SHA-256 covers historical SQL bytes, so even comments break validation; add numbered migrations.
"""Explicit migration command; API/worker processes never create schemas implicitly."""

from app.config import Settings
from app.persistence.storage import Store


# Purpose: Load configuration and explicitly apply or verify packaged database migrations.
# References: pyproject.toml:project.scripts.review-migrate (CLI entrypoint).
# app/persistence/migrate.py:__main__ module guard.
# compose.yaml:migrate; .run/Database_Migrate.run.xml.
def main() -> None:
    config = Settings()
    Store(config.database_url).initialize()
    print("PostgreSQL migrations applied and verified.")


if __name__ == "__main__":
    main()
