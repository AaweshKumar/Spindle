"""Real-Postgres integration tests for sagas.deadline_at persistence and find_expired."""

from __future__ import annotations

import time
import pytest
from sqlalchemy import text

from spindle_core.engine import DispatchStep, SagaState, SagaStatus, StepState, StepStatus
from spindle_core.orchestrator.ports import ConcurrencyConflict
from spindle_core.persistence.repositories import PgSagaRepository

pytestmark = pytest.mark.e2e


def _running_state(saga_id: str, step_id: str = "s1") -> SagaState:
    return SagaState(
        saga_id=saga_id,
        status=SagaStatus.RUNNING,
        steps=(
            StepState(step_id, "Charge", StepStatus.DISPATCHED),
            StepState("s2", "Ship", StepStatus.PENDING),
        ),
    )


def test_deadline_set_reset_cleared_and_conflict(scratch_db) -> None:
    session_factory = scratch_db
    timeout = 300
    repo = PgSagaRepository(session_factory, step_timeout_seconds=timeout)

    # 1. Set on initial save with non-empty commands (DB clock).
    state1 = _running_state("dl-lifecycle-1", "s1")
    cmd1 = DispatchStep("dl-lifecycle-1", "s1", "Charge", "dl-lifecycle-1:s1:execute")
    with session_factory() as session:
        db_before = session.execute(text("SELECT now()")).scalar_one()
    repo.save("dl-lifecycle-1", state1, [cmd1], expected_version=0)
    with session_factory() as session:
        deadline_1, db_after = session.execute(
            text("SELECT deadline_at, now() FROM sagas WHERE saga_id = 'dl-lifecycle-1'")
        ).one()
    assert deadline_1 is not None
    assert (deadline_1 - db_before).total_seconds() >= timeout - 1
    assert (deadline_1 - db_after).total_seconds() <= timeout + 1

    # 2. Reset on next command.
    time.sleep(0.05)
    state2 = SagaState(
        saga_id="dl-lifecycle-1",
        status=SagaStatus.RUNNING,
        steps=(
            StepState("s1", "Charge", StepStatus.SUCCEEDED),
            StepState("s2", "Ship", StepStatus.DISPATCHED),
        ),
    )
    cmd2 = DispatchStep("dl-lifecycle-1", "s2", "Ship", "dl-lifecycle-1:s2:execute")
    repo.save("dl-lifecycle-1", state2, [cmd2], expected_version=1)
    with session_factory() as session:
        deadline_2 = session.execute(
            text("SELECT deadline_at FROM sagas WHERE saga_id = 'dl-lifecycle-1'")
        ).scalar_one()
    assert deadline_2 is not None
    assert deadline_2 > deadline_1

    # 3. Unchanged after ConcurrencyConflict (stale expected_version).
    stale_terminal = SagaState(
        saga_id="dl-lifecycle-1",
        status=SagaStatus.COMPLETED,
        steps=(
            StepState("s1", "Charge", StepStatus.SUCCEEDED),
            StepState("s2", "Ship", StepStatus.SUCCEEDED),
        ),
    )
    with pytest.raises(ConcurrencyConflict):
        repo.save("dl-lifecycle-1", stale_terminal, [], expected_version=1)
    with session_factory() as session:
        row_after_conflict = session.execute(
            text(
                "SELECT version, status, deadline_at "
                "FROM sagas WHERE saga_id = 'dl-lifecycle-1'"
            )
        ).one()
        outbox_count = session.execute(
            text("SELECT count(*) FROM outbox WHERE saga_id = 'dl-lifecycle-1'")
        ).scalar_one()
    assert row_after_conflict == (2, "RUNNING", deadline_2)
    assert outbox_count == 2

    # 4. Cleared to SQL NULL on terminal save (no commands).
    repo.save("dl-lifecycle-1", stale_terminal, [], expected_version=2)
    with session_factory() as session:
        row_terminal = session.execute(
            text(
                "SELECT version, status, deadline_at IS NULL "
                "FROM sagas WHERE saga_id = 'dl-lifecycle-1'"
            )
        ).one()
    assert row_terminal == (3, "COMPLETED", True)


def test_find_expired_oldest_first_and_same_row_state(scratch_db) -> None:
    session_factory = scratch_db
    repo = PgSagaRepository(session_factory, step_timeout_seconds=900)

    s_oldest = _running_state("dl-exp-oldest", "step-old")
    s_newer = _running_state("dl-exp-newer", "step-new")
    s_future = _running_state("dl-exp-future", "step-fut")
    s_null = SagaState(
        saga_id="dl-exp-null",
        status=SagaStatus.COMPLETED,
        steps=(StepState("s1", "Charge", StepStatus.SUCCEEDED),),
    )

    repo.save("dl-exp-oldest", s_oldest, [DispatchStep("dl-exp-oldest", "step-old", "Charge", "k1")], 0)
    repo.save("dl-exp-newer", s_newer, [DispatchStep("dl-exp-newer", "step-new", "Charge", "k2")], 0)
    repo.save("dl-exp-future", s_future, [DispatchStep("dl-exp-future", "step-fut", "Charge", "k3")], 0)
    repo.save("dl-exp-null", s_null, [], 0)

    with session_factory() as session:
        with session.begin():
            session.execute(
                text("UPDATE sagas SET deadline_at = now() - interval '120 seconds' WHERE saga_id = 'dl-exp-oldest'")
            )
            session.execute(
                text("UPDATE sagas SET deadline_at = now() - interval '10 seconds' WHERE saga_id = 'dl-exp-newer'")
            )
            session.execute(
                text("UPDATE sagas SET deadline_at = now() + interval '600 seconds' WHERE saga_id = 'dl-exp-future'")
            )

    expired = repo.find_expired(limit=10)
    assert [sid for sid, _ in expired] == ["dl-exp-oldest", "dl-exp-newer"]
    assert expired[0] == ("dl-exp-oldest", s_oldest)
    assert expired[1] == ("dl-exp-newer", s_newer)

    limited = repo.find_expired(limit=1)
    assert limited == [("dl-exp-oldest", s_oldest)]
