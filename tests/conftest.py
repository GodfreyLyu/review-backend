# Purpose: Define the root fixture boundary so unit tests remain independent of a database.
# Notes: Keep real PostgreSQL setup and cleanup in functional/conftest.py, outside global fixtures.
"""Unit tests need no database; functional fixtures live in tests/functional."""
