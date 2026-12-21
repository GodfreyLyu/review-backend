# Purpose: Adapt review submission, paginated history, and detail requests to services and storage.
# Notes: Reads are user-scoped; HTTP 202 confirms review/outbox commit, not inference completion.
# History pages contain at most 50 items and use a review UUID as the before cursor.

"""HTTP adapters for review admission and user-scoped history."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Query, Request

from app.api.auth import Session
from app.api.dependencies import Reviews, ReviewStore
from app.api.schemas import (
    API_ERROR_RESPONSES,
    HistoryPage,
    ReviewAccepted,
    ReviewDetail,
    ReviewInput,
)

router = APIRouter(prefix="/api/v1/reviews", responses=API_ERROR_RESPONSES)


# Purpose: Submit a user-scoped review through the admission service and return its accepted
# identity.
# References: FastAPI POST /api/v1/reviews via router registration in app/main.py:create_app;
# HTTP coverage: tests/functional/test_persistence.py and test_pipeline.py.
@router.post("", status_code=202, response_model=ReviewAccepted)
def submit(
    payload: ReviewInput, request: Request, session: Session, service: Reviews
) -> ReviewAccepted:
    review = service.submit(
        session["user_id"],
        payload.source_code,
        payload.language,
        str(payload.client_request_id) if payload.client_request_id else None,
        trace_id=request.state.request_id,
    )
    return ReviewAccepted.model_validate(review)


# Purpose: Return a bounded page of review summaries belonging to the authenticated user.
# References: FastAPI GET /api/v1/reviews via router registration in app/main.py:create_app;
# HTTP coverage: tests/functional/test_persistence.py and test_pipeline.py.
@router.get("", response_model=HistoryPage)
def history(
    session: Session,
    store: ReviewStore,
    limit: Annotated[int, Query(ge=1, le=50)] = 20,
    before: UUID | None = None,
) -> HistoryPage:
    page = store.history(session["user_id"], limit, str(before) if before else None)
    return HistoryPage.model_validate(page)


# Purpose: Return the authenticated user's review input, execution state, result, and errors.
# References: FastAPI GET /api/v1/reviews/{review_id} via router registration in
# app/main.py:create_app;
# HTTP coverage: tests/functional/test_persistence.py and test_pipeline.py.
@router.get("/{review_id}", response_model=ReviewDetail)
def detail(review_id: UUID, session: Session, store: ReviewStore) -> ReviewDetail:
    return ReviewDetail.model_validate(store.get_review(session["user_id"], str(review_id)))
