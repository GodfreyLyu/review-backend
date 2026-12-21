# Purpose: Check durable acknowledgements, rebalance protection and invalid delivery quarantine.
# Notes: Use a consumer double and completed futures; close pools and never ack failed quarantine.
import json
import threading
from concurrent.futures import Future
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import pytest

from app.application.execution import InvalidDelivery
from app.worker.main import Worker

pytestmark = pytest.mark.unit


class Consumer:
    # Purpose: Initialize captured offset commits and paused partitions for the consumer double.
    # References: tests/unit/test_worker.py:
    # test_offset_only_commits_after_durable_result_or_handoff,
    # test_rebalance_stops_work_and_never_commits_old_assignment and
    # test_semantically_invalid_delivery_is_quarantined_before_acknowledgement.
    def __init__(self):
        self.commits = []
        self.paused = []

    # Purpose: Expose a stable dummy partition assignment for worker pause and resume operations.
    # References: app/worker/main.py: Worker._pause and Worker._resume via the injected consumer.
    def assignment(self):
        return ["partition-0"]

    # Purpose: Capture synchronous offset commit arguments and return a successful empty result.
    # References: app/worker/main.py: Worker._finish via the injected consumer double.
    def commit(self, **kwargs):
        self.commits.append(kwargs)
        return []

    # Purpose: Accept partition resume calls without needing a real Kafka broker.
    # References: app/worker/main.py: Worker._resume via the injected consumer double.
    def resume(self, parts):
        pass

    # Purpose: Capture the partition list requested for consumer pause operations.
    # References: Consumer interface for app/worker/main.py: Worker._pause and Worker.on_assign; the
    # current unit cases do not exercise this method directly.
    def pause(self, parts):
        self.paused = parts


# Purpose: Install a completed execution future with controlled durability and a fixed message.
# References: tests/unit/test_worker.py: test_offset_only_commits_after_durable_result_or_handoff
# and test_rebalance_stops_work_and_never_commits_old_assignment.
def active(worker, durable):
    future = Future()
    future.set_result(durable)
    worker.active = dict(
        future=future,
        message="offset-5",
        generation=worker.generation,
        stop=threading.Event(),
        retry_at=float("inf"),
    )


# Purpose: Commit exactly the active message synchronously only after durable processing or handoff.
# References: pytest collection in tests/unit/test_worker.py.
def test_offset_only_commits_after_durable_result_or_handoff():
    kafka = Consumer()
    worker = Worker(None, SimpleNamespace(retry_base_seconds=1), kafka, executor=object())
    try:
        active(worker, False)
        worker._finish()
        assert kafka.commits == []
        active(worker, True)
        worker._finish()
        assert kafka.commits == [{"message": "offset-5", "asynchronous": False}]
    finally:
        worker.pool.shutdown()


# Purpose: Signal active cancellation and prevent offset commits after assignment ownership changes.
# References: pytest collection in tests/unit/test_worker.py.
def test_rebalance_stops_work_and_never_commits_old_assignment():
    kafka = Consumer()
    worker = Worker(None, SimpleNamespace(retry_base_seconds=1), kafka, executor=object())
    try:
        active(worker, True)
        stop = worker.active["stop"]
        worker.on_revoke(kafka, ["partition-0"])
        worker._finish()
        assert stop.is_set()
        assert kafka.commits == []
        assert worker.active is None
    finally:
        worker.pool.shutdown()


# Purpose: Persist invalid-delivery quarantine before acknowledgement and propagate storage
# failures.
# References: pytest collection in tests/unit/test_worker.py.
def test_semantically_invalid_delivery_is_quarantined_before_acknowledgement():
    data = dict(
        event_id=str(uuid4()),
        review_id=str(uuid4()),
        trace_id=str(uuid4()),
        attempt=999,
        schema_version=1,
        execution_version="review-v1",
        created_at=123.0,
    )
    payload = json.dumps(data).encode()
    message = SimpleNamespace(
        value=lambda: payload,
        key=lambda: data["review_id"].encode(),
        topic=lambda: "review.jobs.v1",
        partition=lambda: 0,
        offset=lambda: 5,
    )
    store, executor = Mock(), Mock()
    executor.handle.side_effect = InvalidDelivery("invalid_review_or_attempt")
    worker = Worker(store, SimpleNamespace(retry_base_seconds=1), Consumer(), executor)
    try:
        assert worker._process(message, threading.Event()) is True
        store.quarantine_message.assert_called_once_with(
            "review.jobs.v1", 0, 5, "invalid_review_or_attempt", payload
        )
        store.quarantine_message.side_effect = RuntimeError("database unavailable")
        with pytest.raises(RuntimeError):
            worker._process(message, threading.Event())
    finally:
        worker.pool.shutdown()
