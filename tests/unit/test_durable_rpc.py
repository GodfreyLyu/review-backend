# Purpose: Test durable RPC intent, section recovery, lease loss and model identity with doubles.
# Notes: Save identity before start; never repeat start after a lost reply. No real DB or RPC.
import copy
import threading
import time
from types import SimpleNamespace
from uuid import uuid4

import pytest
from llm_contract.generated.ttypes import (
    GenerationOptions,
    GenerationResult,
    GenerationSnapshot,
    Limits,
    LlmError,
    ModelInfo,
    TokenUsage,
)
from llm_contract.generated.ttypes import GenerationState as State

from app.application.execution import InvalidDelivery, ReviewExecutor
from app.messaging.events import ReviewJob

pytestmark = pytest.mark.unit

BODIES = [
    "The average function computes a mean from values.",
    "Empty values causes division by zero.",
    "Guard average against an empty list.",
]


# Purpose: Build lightweight execution settings with short reconciliation windows for unit tests.
# References: tests/unit/test_durable_rpc.py: test_expired_fence_never_starts_or_finishes_generation
# and the other executor cases.
def settings():
    return SimpleNamespace(
        worker_lease_seconds=30,
        retry_max_seconds=20,
        retry_base_seconds=0.01,
        max_retries=2,
        max_recovery_attempts=8,
        inference_timeout_seconds=30,
        model_max_output_tokens=384,
        model_temperature=None,
        model_top_p=None,
        thrift_recovery_seconds=0.01,
        worker_poll_seconds=0.001,
        environment="test",
    )


class Store:
    # Purpose: Create one in-memory queued job and controls for lease, completion and action
    # assertions.
    # References: tests/unit/test_durable_rpc.py:
    # test_expired_fence_never_starts_or_finishes_generation and the other executor cases.
    def __init__(self):
        self.job = dict(
            review_id=str(uuid4()),
            source_code="def average(values): return sum(values)/len(values)",
            language="python",
            attempt=1,
            fence=1,
            deadline_at=time.time() + 30,
            sections={},
            rpc_instance_id=None,
            rpc_request_id=None,
            rpc_section=None,
            model_id=None,
            model_revision=None,
        )
        self.claimed = True
        self.leased = True
        self.finished = None
        self.deferred = None
        self.actions = []

    # Purpose: Return an isolated copy of the saved job when the test allows it to be claimed.
    # References: app/application/execution.py: ReviewExecutor.handle via the injected Store double.
    def claim_review(self, *args, **kwargs):
        return copy.deepcopy(self.job) if self.claimed else None

    # Purpose: Treat unclaimable work as done only when the test store already has a terminal
    # result.
    # References: app/application/execution.py: ReviewExecutor.handle via the injected Store double.
    def delivery_disposition(self, *args):
        return "done" if self.finished else "pending"

    # Purpose: Report the controlled lease-validity flag to the execution heartbeat check.
    # References: app/application/execution.py: ReviewExecutor._heartbeat via the injected Store
    # double.
    def heartbeat(self, *args):
        return self.leased

    # Purpose: Record intent ordering and retain the instance, request, section and expected model.
    # References: app/application/execution.py: ReviewExecutor._execute via the injected Store
    # double; also tests/unit/test_durable_rpc.py:
    # test_unsent_intent_after_shutdown_is_cleared_without_starting_gpu.stopping.
    def record_rpc(self, review_id, fence, instance_id, request_id, section, **identity):
        self.actions.append("intent")
        self.job.update(rpc_instance_id=instance_id, rpc_request_id=request_id, rpc_section=section)
        self.job.update(model_id=identity.get("model_id"), model_revision=identity.get("revision"))
        return self.leased

    # Purpose: Save a generated section and model identity, then clear its terminal RPC intent.
    # References: app/application/execution.py: ReviewExecutor._accept_snapshot via the injected
    # Store.
    def save_section(self, review_id, fence, section, body, model_id, revision):
        self.actions.append("section")
        self.job["sections"][section] = body
        self.job.update(model_id=model_id, model_revision=revision)
        self.mark_rpc_terminal(review_id, fence, "succeeded")
        return self.leased

    # Purpose: Clear the in-memory remote request identity and return the controlled lease outcome.
    # References: app/application/execution.py: ReviewExecutor._clear_rpc; also
    # tests/unit/test_durable_rpc.py: Store.save_section.
    def mark_rpc_terminal(self, *args):
        self.job.update(rpc_instance_id=None, rpc_request_id=None, rpc_section=None)
        return self.leased

    # Purpose: Capture terminal result or error arguments for assertions without a real database
    # write.
    # References: app/application/execution.py: ReviewExecutor.handle and ReviewExecutor._execute.
    def finish_review(self, *args, **kwargs):
        self.finished = kwargs
        return self.leased

    # Purpose: Capture retry or uncertain-recovery handoff arguments for later assertions.
    # References: app/application/execution.py: ReviewExecutor._defer via the injected Store double.
    def defer_review(self, *args, **kwargs):
        self.deferred = (args, kwargs)
        return self.leased


class Remote:
    # Purpose: Create a model endpoint double with fixed capabilities and saved snapshots.
    # References: tests/unit/test_durable_rpc.py:
    # test_expired_fence_never_starts_or_finishes_generation and the other executor cases.
    def __init__(self, store):
        self.store = store
        self.info = ModelInfo(
            str(uuid4()),
            "model",
            "sha256:" + "a" * 64,
            GenerationOptions(),
            Limits(1, 1, 100, 600000, 300000, 64000, 2048, 512),
        )
        self.started = []
        self.snapshots = {}
        self.lost = False
        self.unknown = False

    # Purpose: Return the fixed test model identity and service limits during executor handshakes.
    # References: app/application/execution.py: ReviewExecutor._execute via the injected Remote
    # double.
    def connect(self):
        return self.info

    # Purpose: Assert prior durable intent, save a successful section snapshot and optionally lose
    # its reply.
    # References: app/application/execution.py: ReviewExecutor._drive; also
    # tests/unit/test_durable_rpc.py:
    # test_first_section_wrong_model_revision_is_rejected_before_more_generation.wrong_revision.
    def start(self, request):
        assert self.store.actions[-1] == "intent"
        self.started.append(request)
        result = GenerationResult(
            BODIES[(len(self.started) - 1) % 3],
            self.info.model_id,
            self.info.model_revision,
            TokenUsage(10, 10),
            "stop",
        )
        snapshot = GenerationSnapshot(
            request.request_id, request.instance_id, State.SUCCEEDED, result
        )
        self.snapshots[request.request_id] = snapshot
        if self.lost:
            self.lost = False
            raise OSError("lost reply")
        return snapshot

    # Purpose: Return a saved snapshot or simulate an unknown remote request without starting work.
    # References: app/application/execution.py: ReviewExecutor._drive via injected get or the cancel
    # alias.
    def get(self, instance_id, request_id):
        if self.unknown:
            raise LlmError("not_found", "private", False)
        return self.snapshots[request_id]

    cancel = get


# Purpose: Build a valid first-attempt job envelope for the current in-memory review.
# References: tests/unit/test_durable_rpc.py: test_expired_fence_never_starts_or_finishes_generation
# and the other executor cases.
def event(store):
    return ReviewJob(str(uuid4()), store.job["review_id"], 1, str(uuid4()), time.time())


# Purpose: Persist RPC intent before start and recover a lost start reply through lookup without
# resending.
# References: pytest collection in tests/unit/test_durable_rpc.py.
def test_durable_intent_precedes_rpc_and_lost_start_is_read_without_resending():
    store = Store()
    remote = Remote(store)
    remote.lost = True
    assert ReviewExecutor(store, settings(), remote).handle(event(store), threading.Event())
    assert len(remote.started) == 3
    assert store.finished["result"].startswith("## Summary")
    assert list(store.job["sections"]) == ["summary", "findings", "suggestions"]


# Purpose: Preserve unknown remote identity and schedule reconciliation without issuing another
# start.
# References: pytest collection in tests/unit/test_durable_rpc.py.
def test_unknown_remote_state_retains_intent_and_hands_off_recovery_without_start():
    store = Store()
    remote = Remote(store)
    store.job.update(
        rpc_instance_id=remote.info.instance_id, rpc_request_id=str(uuid4()), rpc_section="summary"
    )
    remote.unknown = True
    assert ReviewExecutor(store, settings(), remote).handle(event(store), threading.Event())
    assert not remote.started
    assert store.deferred[1] == {"uncertain": True, "max_recovery_attempts": 8}
    assert store.job["rpc_request_id"] is not None
    assert store.finished is None


# Purpose: Stop execution before remote start or completion writes when the execution lease is
# invalid.
# References: pytest collection in tests/unit/test_durable_rpc.py.
def test_expired_fence_never_starts_or_finishes_generation():
    store = Store()
    remote = Remote(store)
    store.leased = False
    assert not ReviewExecutor(store, settings(), remote).handle(event(store), threading.Event())
    assert not remote.started and store.finished is None


# Purpose: Allow acknowledgement of completed duplicate work while retaining deliveries with a live
# owner.
# References: pytest collection in tests/unit/test_durable_rpc.py.
def test_completed_duplicate_is_acknowledgeable_but_other_live_lease_is_not():
    store = Store()
    store.claimed = False
    executor = ReviewExecutor(store, settings(), Remote(store))
    assert not executor.handle(event(store), threading.Event())
    store.finished = {"result": "saved"}
    assert executor.handle(event(store), threading.Event())


# Purpose: Raise InvalidDelivery when an unclaimable event names an unknown review or invalid
# attempt.
# References: pytest collection in tests/unit/test_durable_rpc.py.
def test_unknown_review_or_future_attempt_signals_durable_quarantine():
    store = Store()
    store.claimed = False
    store.delivery_disposition = lambda *_: "invalid"
    with pytest.raises(InvalidDelivery, match="invalid_review_or_attempt"):
        ReviewExecutor(store, settings(), Remote(store)).handle(event(store), threading.Event())


# Purpose: Reuse a recovered successful section and generate only the two remaining sections.
# References: pytest collection in tests/unit/test_durable_rpc.py.
def test_recovered_successful_section_is_not_generated_again():
    store = Store()
    remote = Remote(store)
    request_id = str(uuid4())
    store.job.update(
        rpc_instance_id=remote.info.instance_id, rpc_request_id=request_id, rpc_section="summary"
    )
    remote.snapshots[request_id] = GenerationSnapshot(
        request_id,
        remote.info.instance_id,
        State.SUCCEEDED,
        GenerationResult(
            BODIES[0], remote.info.model_id, remote.info.model_revision, TokenUsage(10, 10), "stop"
        ),
    )
    assert ReviewExecutor(store, settings(), remote).handle(event(store), threading.Event())
    assert len(remote.started) == 2
    assert store.finished is not None


# Purpose: Reject an unexpected first-section model revision before generating subsequent sections.
# References: pytest collection in tests/unit/test_durable_rpc.py.
def test_first_section_wrong_model_revision_is_rejected_before_more_generation():
    store = Store()
    remote = Remote(store)
    original = remote.start

    # Purpose: Wrap the original start method and replace the first result model revision.
    # References: app/application/execution.py: ReviewExecutor._drive via Remote.start, installed by
    # tests/unit/test_durable_rpc.py:
    # test_first_section_wrong_model_revision_is_rejected_before_more_generation.
    def wrong_revision(request):
        snapshot = original(request)
        snapshot.result.model_revision = "sha256:" + "b" * 64
        return snapshot

    remote.start = wrong_revision
    assert ReviewExecutor(store, settings(), remote).handle(event(store), threading.Event())
    assert len(remote.started) == 1
    assert store.finished["error_code"] == "ollama_model_mismatch"
    assert store.job["rpc_request_id"] is None


# Purpose: Clear a saved but unsent RPC intent when shutdown begins before the remote start call.
# References: pytest collection in tests/unit/test_durable_rpc.py.
def test_unsent_intent_after_shutdown_is_cleared_without_starting_gpu():
    store = Store()
    remote = Remote(store)
    stop = threading.Event()
    original = store.record_rpc

    # Purpose: Set shutdown immediately after saving RPC intent, before any remote start can run.
    # References: app/application/execution.py: ReviewExecutor._execute via Store.record_rpc,
    # installed by tests/unit/test_durable_rpc.py:
    # test_unsent_intent_after_shutdown_is_cleared_without_starting_gpu.
    def stopping(*args, **kwargs):
        result = original(*args, **kwargs)
        stop.set()
        return result

    store.record_rpc = stopping
    assert ReviewExecutor(store, settings(), remote).handle(event(store), stop)
    assert remote.started == []
    assert store.deferred[0][2] == "interrupted"
    assert store.job["rpc_request_id"] is None
