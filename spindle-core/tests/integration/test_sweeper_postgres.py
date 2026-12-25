"""Real-Postgres integration tests for Sweeper end-to-end transitions."""

from __future__ import annotations

import pytest
from sqlalchemy import text

from spindle_core.engine import (
    DispatchCompensation,
    DispatchStep,
    SagaState,
    SagaStatus,
    StepState,
    StepStatus,
)
from spindle_core.orchestrator import Runner
from spindle_core.persistence.repositories import PgSagaRepository
from spindle_core.sweeper import Sweeper

pytestmark = pytest.mark.e2e


def test_sweeper_expired_forward_step_enqueues_compensation_with_new_deadline(scratch_db) -> None:
    session_factory = scratch_db
    timeout = 300
    repo = PgSagaRepository(session_factory, step_timeout_seconds=timeout)
    runner = Runner(repo)
    sweeper = Sweeper(repo, runner, interval_seconds=5)

    state = SagaState(
        saga_id="sw-fwd-1",
        status=SagaStatus.RUNNING,
        steps=(
            StepState("reserve", "Reserve", StepStatus.SUCCEEDED),
            StepState("charge", "Charge", StepStatus.DISPATCHED),
        ),
    )
    repo.save(
        "sw-fwd-1",
        state,
        [DispatchStep("sw-fwd-1", "charge", "Charge", "sw-fwd-1:charge:execute")],
        expected_version=0,
    )
    with session_factory() as session:
        with session.begin():
            session.execute(
                text("UPDATE sagas SET deadline_at = now() - interval '60 seconds' WHERE saga_id = 'sw-fwd-1'")
            )
            db_now = session.execute(text("SELECT now()")).scalar_one()

    handled = sweeper.sweep_once()
    assert handled == 1

    loaded = repo.load("sw-fwd-1")
    assert loaded is not None
    assert loaded.state.status == SagaStatus.COMPENSATING
    assert loaded.state.steps[0].status == StepStatus.COMPENSATING
    assert loaded.state.steps[1].status == StepStatus.FAILED

    with session_factory() as session:
        new_deadline = session.execute(
            text("SELECT deadline_at FROM sagas WHERE saga_id = 'sw-fwd-1'")
        ).scalar_one()
    assert new_deadline is not None
    assert (new_deadline - db_now).total_seconds() >= timeout - 1

    unsent = repo.fetch_unsent(10)
    comps = [r.command for r in unsent if r.command.saga_id == "sw-fwd-1" and isinstance(r.command, DispatchCompensation)]
    assert comps == [
        DispatchCompensation("sw-fwd-1", "reserve", "Reserve", "sw-fwd-1:reserve:compensate")
    ]


def test_sweeper_expired_compensation_marks_failed_and_clears_deadline(scratch_db) -> None:
    session_factory = scratch_db
    repo = PgSagaRepository(session_factory, step_timeout_seconds=300)
    runner = Runner(repo)
    sweeper = Sweeper(repo, runner, interval_seconds=5)

    state = SagaState(
        saga_id="sw-comp-1",
        status=SagaStatus.COMPENSATING,
        steps=(
            StepState("reserve", "Reserve", StepStatus.COMPENSATING),
            StepState("charge", "Charge", StepStatus.FAILED),
        ),
    )
    repo.save(
        "sw-comp-1",
        state,
        [DispatchCompensation("sw-comp-1", "reserve", "Reserve", "sw-comp-1:reserve:compensate")],
        expected_version=0,
    )
    with session_factory() as session:
        with session.begin():
            session.execute(
                text("UPDATE sagas SET deadline_at = now() - interval '60 seconds' WHERE saga_id = 'sw-comp-1'")
            )

    handled = sweeper.sweep_once()
    assert handled == 1

    loaded = repo.load("sw-comp-1")
    assert loaded is not None
    assert loaded.state.status == SagaStatus.FAILED
    assert loaded.state.steps[0].status == StepStatus.COMPENSATING
    assert loaded.state.steps[1].status == StepStatus.FAILED

    with session_factory() as session:
        deadline_is_null = session.execute(
            text("SELECT deadline_at IS NULL FROM sagas WHERE saga_id = 'sw-comp-1'")
        ).scalar_one()
        outbox_count = session.execute(
            text("SELECT count(*) FROM outbox WHERE saga_id = 'sw-comp-1'")
        ).scalar_one()
    assert deadline_is_null is True
    assert outbox_count == 1
