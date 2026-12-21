# Purpose: Resolve settings, storage, accounts, limits, review services, and metrics from app.state.
# Notes: Dependencies reuse app instances; inject test doubles during application setup.

"""HTTP dependencies for independently composed API instances."""

from typing import Annotated

from fastapi import Depends, Request

from app.application.admission import ReviewService
from app.config import Settings
from app.monitoring import Metrics
from app.persistence.storage import DatabaseRateLimiter, Store
from app.persistence.users import UserStore


# Purpose: Return the settings owned by the current FastAPI application.
# References: FastAPI Depends via AppSettings in this file; app/api/routes/auth.py and runtime.py.
def get_settings(request: Request) -> Settings:
    return request.app.state.settings


# Purpose: Return the application storage adapter without creating another instance.
# References: FastAPI Depends via ReviewStore in this file; app/api/routes/auth.py, reviews.py,
# health.py, runtime.py.
def get_store(request: Request) -> Store:
    return request.app.state.store


# Purpose: Return the account store configured for the current application.
# References: FastAPI Depends via Accounts in this file; app/api/routes/auth.py:register, login.
def get_users(request: Request) -> UserStore:
    return request.app.state.users


# Purpose: Return the database-backed request limiter configured for this application.
# References: FastAPI Depends via RequestLimiter in this file; app/api/routes/auth.py:register,
# login.
def get_limiter(request: Request) -> DatabaseRateLimiter:
    return request.app.state.limiter


# Purpose: Return the admission service configured for this application.
# References: FastAPI Depends via Reviews in this file; app/api/routes/reviews.py:submit.
def get_review_service(request: Request) -> ReviewService:
    return request.app.state.review_service


# Purpose: Return the current application metrics registry and collectors.
# References: FastAPI Depends via Monitoring in this file; app/api/routes/metrics.py:metrics.
def get_metrics(request: Request) -> Metrics:
    return request.app.state.metrics


AppSettings = Annotated[Settings, Depends(get_settings)]
ReviewStore = Annotated[Store, Depends(get_store)]
Accounts = Annotated[UserStore, Depends(get_users)]
RequestLimiter = Annotated[DatabaseRateLimiter, Depends(get_limiter)]
Reviews = Annotated[ReviewService, Depends(get_review_service)]
Monitoring = Annotated[Metrics, Depends(get_metrics)]
