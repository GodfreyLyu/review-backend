# Purpose: Define application errors, output validation reasons, and inference failure categories.
# Notes: Error fields feed HTTP responses; keep source, credentials, and raw exception details out.
# InferenceUncertain requires reconciling the original request before starting another generation.

from enum import StrEnum


class ValidationReason(StrEnum):
    MISSING_SECTIONS = "missing_sections"
    SECTION_ORDER = "section_order"
    EMPTY_SECTION = "empty_section"
    UNEXPECTED_SECTION_HEADING = "unexpected_section_heading"
    DETACHED_SOURCE = "detached_source"
    TRUNCATED_SECTION = "truncated_section"


class AppError(Exception):
    # Purpose: Store a safe business error code, message, HTTP status, and optional validated reason
    # enum.
    # References: AppError construction in app/api/auth.py and middleware.py;
    # app/application/admission.py and execution.py; app/persistence/storage.py and users.py;
    # app/inference/generation.py, review_output.py, and rpc/client.py;
    # subclass constructors InferenceUnavailable.__init__ and InferenceUncertain.__init__ in this
    # file.
    def __init__(
        self,
        code: str,
        message: str,
        status: int = 400,
        *,
        validation_reason: ValidationReason | None = None,
    ):
        if validation_reason is not None and not isinstance(validation_reason, ValidationReason):
            raise TypeError("validation_reason must be a ValidationReason")
        self.code = code
        self.message = message
        self.status = status
        self.validation_reason = validation_reason
        super().__init__(message)


class InferenceUnavailable(AppError):
    """The dependency is unavailable; callers must still reconcile any admitted request."""

    # Purpose: Represent an unavailable inference dependency with a safe 503 error.
    # References: app/inference/rpc/client.py:app_error, ThriftReviewClient.connect;
    # app/inference/rpc/transport.py:Connection.__enter__;
    # app/application/execution.py:ReviewExecutor._drive.
    def __init__(self):
        super().__init__(
            "inference_unavailable",
            "The inference service is temporarily unavailable. Please retry shortly.",
            503,
        )


class InferenceUncertain(AppError):
    """A remote call lost its execution state; admission must fail closed."""

    # Purpose: Represent remote execution whose terminal state cannot yet be confirmed.
    # References: app/application/execution.py:ReviewExecutor._drive.
    def __init__(self):
        super().__init__(
            "inference_stuck",
            "Inference state could not be confirmed. The service needs recovery.",
            503,
        )
