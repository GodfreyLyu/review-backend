-- Purpose: Create the dedicated review_backend_test database for local functional tests.
-- Notes: Runs only when initializing an empty PostgreSQL volume; tests must never use application data.

-- Runs only on a new, isolated local PostgreSQL volume.
CREATE DATABASE review_backend_test OWNER review;
