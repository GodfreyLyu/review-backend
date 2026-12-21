# Purpose: Define the account storage interface and query or create users in PostgreSQL.
# Notes: Accept password hashes only; map duplicate logins to errors and keep credentials off Kafka.
"""User persistence in PostgreSQL; credentials are never included in review messages."""

import time
from typing import Protocol
from uuid import uuid4

from psycopg.errors import UniqueViolation

from app.domain import UserRecord
from app.errors import AppError
from app.persistence.storage import Store


class UserStore(Protocol):
    # Purpose: Declare an account-storage availability check for implementations of this protocol.
    # References: No current in-repository callers.
    # Protocol implemented by app/persistence/users.py:PostgresUsers.ping.
    def ping(self) -> None: ...
    # Purpose: Declare account lookup by login identifier without requiring a specific adapter.
    # References: Protocol for calls from app/api/auth.py:require_session;
    # app/api/routes/auth.py:login.
    # Implemented by app/persistence/users.py:PostgresUsers.get.
    def get(self, login_id: str) -> UserRecord | None: ...
    # Purpose: Declare account creation from a login identifier and an already hashed password.
    # References: Protocol for calls from app/api/routes/auth.py:register.
    # Implemented by app/persistence/users.py:PostgresUsers.create.
    def create(self, login_id: str, password_hash: str) -> UserRecord: ...


class PostgresUsers:
    # Purpose: Attach the shared PostgreSQL store to the account adapter.
    # References: Constructed by app/main.py:create_app.
    # tests/functional/test_persistence.py:user.
    def __init__(self, store: Store) -> None:
        self.store = store

    # Purpose: Delegate database availability and schema-version checks to Store.
    # References: No current in-repository callers.
    # Implements app/persistence/users.py:UserStore.ping.
    def ping(self) -> None:
        self.store.ping()

    # Purpose: Fetch a user row by login identifier, returning None when no account exists.
    # References: app/api/auth.py:require_session; app/api/routes/auth.py:login.
    # Implements app/persistence/users.py:UserStore.get.
    def get(self, login_id: str) -> UserRecord | None:
        with self.store.connection() as db:
            return db.execute("SELECT * FROM users WHERE login_id=%s", (login_id,)).fetchone()

    # Purpose: Insert an account with a generated user ID and translate duplicate-login errors.
    # References: app/api/routes/auth.py:register; tests/functional/test_persistence.py:user.
    # Implements app/persistence/users.py:UserStore.create.
    def create(self, login_id: str, password_hash: str) -> UserRecord:
        try:
            with self.store.connection(write=True) as db:
                return db.execute(
                    "INSERT INTO users(login_id,user_id,password_hash,created_at) VALUES "
                    "(%s,%s,%s,%s) RETURNING *",
                    (login_id, str(uuid4()), password_hash, str(time.time())),
                ).fetchone()
        except UniqueViolation:
            raise AppError(
                "login_unavailable", "This login identifier is unavailable.", 409
            ) from None
