# Purpose: Return a probe exit code based on whether a relay or worker heartbeat is under 30s old.
# Notes: PROCESS_HEARTBEAT_FILE overrides the CLI path; dependency health needs separate checks.

"""Container process heartbeat probe, separate from API/database readiness."""

import os
import sys
import time
from pathlib import Path


# Purpose: Exit successfully only when the configured process heartbeat file is recent enough.
# References: app/probes.py:__main__ via python -m app.probes;
# compose.yaml:relay/worker healthchecks; deploy/backend.yaml:relay/worker liveness probes.
def main():
    path = Path(
        os.getenv(
            "PROCESS_HEARTBEAT_FILE",
            sys.argv[1] if len(sys.argv) > 1 else "/tmp/review-worker.heartbeat",
        )
    )
    raise SystemExit(0 if path.exists() and time.time() - path.stat().st_mtime < 30 else 1)


if __name__ == "__main__":
    main()
