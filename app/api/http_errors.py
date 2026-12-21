# Purpose: Convert application, validation, database, and unexpected errors into HTTP responses.
# Notes: Exceptions may contain sensitive input; responses and logs use predefined safe messages.
# RequestGuard must supply request_id; rate-limit responses include Retry-After.

"""Consistent HTTP errors without exposing input values or exception details."""

import logging

import psycopg
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from app.errors import AppError
from app.logging import SAFE_ERROR_CODES

logger = logging.getLogger("review")


# Purpose: Build the standard safe error envelope, recording its code and rate-limit retry header.
# References: app/api/http_errors.py:application_error, validation_error, storage_error,
# users_error, unexpected_error;
# app/api/middleware.py:RequestGuard.__call__.
def error_response(scope, code, message, status):
    state = scope.setdefault("state", {})
    state["error_code"] = code if code in SAFE_ERROR_CODES else "internal_error"
    return JSONResponse(
        status_code=status,
        content={"error": {"code": code, "message": message, "request_id": state["request_id"]}},
        headers={"Retry-After": "60"} if status == 429 else {},
    )


# Purpose: Translate an AppError into its intended public HTTP status and error envelope.
# References: FastAPI exception callback registered by
# app/api/http_errors.py:register_error_handlers.
async def application_error(request, exc):
    return error_response(request.scope, exc.code, exc.message, exc.status)


# Purpose: Return a generic 422 error without exposing Pydantic input values.
# References: FastAPI exception callback registered by
# app/api/http_errors.py:register_error_handlers.
async def validation_error(request, exc):
    # Pydantic errors include input values; never return those to clients or logs.
    return error_response(
        request.scope,
        "validation_error",
        "Invalid input. Check the identifier, password, code, or review ID.",
        422,
    )


# Purpose: Convert a PostgreSQL error into a safe 503 storage response.
# References: FastAPI exception callback registered by
# app/api/http_errors.py:register_error_handlers.
async def storage_error(request, exc):
    return error_response(
        request.scope,
        "history_unavailable",
        "Review history could not be loaded or saved. Please retry.",
        503,
    )


# Purpose: Build a safe 503 response for account storage failures.
# References: No current in-repository callers or exception-handler registrations.
async def users_error(request, exc):
    return error_response(
        request.scope,
        "authentication_unavailable",
        "The account service is unavailable. Please retry.",
        503,
    )


# Purpose: Record a content-free failure event and return a generic 500 response.
# References: FastAPI exception callback registered by
# app/api/http_errors.py:register_error_handlers.
async def unexpected_error(request, exc):
    logger.error(
        "request_failed",
        extra={"request_id": request.state.request_id, "error_code": "internal_error"},
    )
    return error_response(
        request.scope, "internal_error", "The request could not be completed.", 500
    )


# Purpose: Attach the supported application, validation, PostgreSQL, and fallback exception
# handlers.
# References: app/main.py:create_app.
def register_error_handlers(app):
    for error_type, handler in (
        (AppError, application_error),
        (RequestValidationError, validation_error),
        (psycopg.Error, storage_error),
        (Exception, unexpected_error),
    ):
        app.add_exception_handler(error_type, handler)
