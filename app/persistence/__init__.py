# Purpose: Group PostgreSQL adapters for accounts, tasks, execution state and message handoff.
# Notes: Apply schema changes through explicit migrations; startup never creates or alters tables.
"""PostgreSQL persistence adapters and versioned migrations."""
