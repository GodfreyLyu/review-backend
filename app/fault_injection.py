# Purpose: Pause test subprocesses at file barriers to exercise crash windows and recovery.
# Notes: Requires ENVIRONMENT=test and a configured path; removing the file or stopping releases it.

"""Subprocess crash barriers, disabled unless ENVIRONMENT=test."""

import os
import time
from pathlib import Path


# Purpose: Hold a test-only file barrier until its removal or shutdown, exposing a controlled crash
# window.
# References: app/relay/main.py:Relay.publish; app/application/execution.py:ReviewExecutor.handle;
# barriers are configured by tests/functional/test_pipeline.py.
def pause(settings, variable, stop=None):
    value = os.environ.get(variable)
    if settings.environment != "test" or not value:
        return
    path = Path(value)
    path.touch()
    while path.exists() and not (stop is not None and stop.is_set()):
        time.sleep(0.05)
