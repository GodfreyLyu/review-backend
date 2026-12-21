# Purpose: Implement the review-api CLI using Uvicorn's application factory mode.
# Notes: API_HOST/API_PORT control the listener; this entrypoint starts only the HTTP process.

"""Independent HTTP process; no inference executor or broker starts here."""

import os

import uvicorn


# Purpose: Launch the HTTP-only Uvicorn process using the application factory and listener
# environment.
# References: pyproject.toml:[project.scripts] review-api; app/entrypoints.py:__main__;
# compose.yaml:api; deploy/backend.yaml:review-api; .run/Review_API.run.xml.
# tests/functional/test_pipeline.py:Processes.start imports and calls api in a subprocess.
def api():
    uvicorn.run(
        "app.main:create_app",
        factory=True,
        host=os.getenv("API_HOST", "127.0.0.1"),
        port=int(os.getenv("API_PORT", "8080")),
    )


if __name__ == "__main__":
    api()
