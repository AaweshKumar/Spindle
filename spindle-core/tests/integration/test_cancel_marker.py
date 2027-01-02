"""Real Postgres + Redis integration test for cancel markers on timed-out forward steps."""

from __future__ import annotations

import os
import threading
import time
import uuid
from unittest.mock import MagicMock

import pytest
import redis
from sqlalchemy import text

from spindle_core.connectors.consumer import WORK_GROUP_NAME, ConnectorConsumer
from spindle_core.engine import (
    DispatchStep,
    SagaState,
    SagaStatus,
    StepState,
    StepStatus,
)
from spindle_core.orchestrator import Runner
from spindle_core.persistence.repositories import PgSagaRepository
from spindle_core.streams.consumer import ensure_group
from spindle_core.streams.keys import (
    CANCEL_MARKER_TTL_SECONDS,
    RESULTS_STREAM_KEY,
    WORK_STREAM_PREFIX,
    cancel_marker_key,
)
from spindle_core.sweeper import Sweeper
from spindle_core.tapestry.loader import TapestryStore
from spindle_core.tapestry.models import RequestConfig, StepConfig, SuccessCheck

pytestmark = pytest.mark.e2e

REDIS_URL = os.environ.get("SPINDLE_E2E_REDIS_URL", "redis://127.0.0.1:6379/0")


@pytest.fixture(scope="module")
def redis_client():
    client = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    try:
        if not client.ping():
            pytest.skip("live Redis ping returned False")
    except Exception as exc:
        client.close()
        pytest.skip(f"live Redis not reachable at {REDIS_URL}: {exc}")
    try:
        yield client
    finally:
        client.close()


def test_swept_expired_step_skips_queued_work_message_with_zero_http_calls(
    scratch_db, redis_client: redis.Redis
) -> None:
    suffix = uuid.uuid4().hex[:8]
    saga_id = f"sw-cancel-{suffix}"
    step_id = "charge"
    step_type = f"CancelCharge-{suffix}"
    work_stream = f"{WORK_STREAM_PREFIX}{step_type}"
    marker_key = cancel_marker_key(saga_id, step_id)

    session_factory = scratch_db
    repo = PgSagaRepository(session_factory, step_timeout_seconds=300)
    runner = Runner(repo)

    def _cancel_step(sid: str, stid: str) -> None:
        redis_client.set(
            cancel_marker_key(sid, stid),
            "1",
            ex=CANCEL_MARKER_TTL_SECONDS,
        )

    sweeper = Sweeper(repo, runner, interval_seconds=5, cancel_step=_cancel_step)

    state = SagaState(
        saga_id=saga_id,
        status=SagaStatus.RUNNING,
        steps=(
            StepState("reserve", "Reserve", StepStatus.SUCCEEDED),
            StepState(step_id, step_type, StepStatus.DISPATCHED),
        ),
    )
    repo.save(
        saga_id,
        state,
        [DispatchStep(saga_id, step_id, step_type, f"{saga_id}:{step_id}:execute")],
        expected_version=0,
    )
    with session_factory() as session:
        with session.begin():
            session.execute(
                text(
                    "UPDATE sagas SET deadline_at = now() - interval '60 seconds' "
                    "WHERE saga_id = :saga_id"
                ),
                {"saga_id": saga_id},
            )

    try:
        ensure_group(redis_client, work_stream, WORK_GROUP_NAME)
        msg_id = redis_client.xadd(
            work_stream,
            {
                "type": "DispatchStep",
                "saga_id": saga_id,
                "step_id": step_id,
                "step_type": step_type,
                "idempotency_key": f"{saga_id}:{step_id}:execute",
            },
        )

        handled = sweeper.sweep_once()
        assert handled == 1

        ttl = redis_client.ttl(marker_key)
        assert CANCEL_MARKER_TTL_SECONDS - 60 <= ttl <= CANCEL_MARKER_TTL_SECONDS

        loaded = repo.load(saga_id)
        assert loaded is not None
        assert loaded.state.status == SagaStatus.COMPENSATING
        assert loaded.state.steps[1].status == StepStatus.FAILED

        store = TapestryStore(
            [
                StepConfig(
                    step_type=step_type,
                    execute=RequestConfig(url="http://svc/charge"),
                    execute_success_check=SuccessCheck(),
                )
            ]
        )
        http_client = MagicMock()
        stop = threading.Event()
        consumer = ConnectorConsumer(
            redis_client=redis_client,
            tapestry=store,
            step_type=step_type,
            consumer_name=f"cancel-test-{suffix}",
            http_client=http_client,
            stop=stop,
        )

        t = threading.Thread(target=consumer.run, daemon=True)
        t.start()
        try:
            deadline = time.monotonic() + 5.0
            processed = False
            while time.monotonic() < deadline:
                groups = redis_client.xinfo_groups(work_stream)
                group = next(
                    (g for g in groups if str(g.get("name")) == WORK_GROUP_NAME),
                    None,
                )
                if (
                    group is not None
                    and str(group.get("last-delivered-id")) == str(msg_id)
                    and int(group.get("pending", 0)) == 0
                ):
                    processed = True
                    break
                time.sleep(0.05)
        finally:
            stop.set()
            t.join(timeout=5.0)

        assert processed, "queued DispatchStep message was not consumed and ACKed"
        assert not t.is_alive()
        assert http_client.request.call_count == 0
        assert redis_client.xpending_range(work_stream, WORK_GROUP_NAME, "-", "+", count=10) == []

        recent_results = redis_client.xrevrange(RESULTS_STREAM_KEY, "+", "-", count=200)
        assert [
            fields for _, fields in recent_results if fields.get("saga_id") == saga_id
        ] == []
    finally:
        redis_client.delete(work_stream, marker_key)
