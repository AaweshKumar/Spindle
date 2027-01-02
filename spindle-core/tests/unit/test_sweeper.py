"""Unit tests for Sweeper, SWEEP_INTERVAL_SECONDS, and lifespan thread supervision."""

from __future__ import annotations

import asyncio
import logging
import threading
import time
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from pydantic import SecretStr, ValidationError

from spindle_core.api.lifespan import _run_sweeper_supervised, make_lifespan
from spindle_core.config import Settings
from spindle_core.engine import (
    CompensationFailed,
    InvalidTransition,
    SagaState,
    SagaStatus,
    StepFailed,
    StepState,
    StepStatus,
)
from spindle_core.orchestrator import ConcurrencyConflict, UnknownSaga
from spindle_core.streams.keys import CANCEL_MARKER_TTL_SECONDS, cancel_marker_key
from spindle_core.sweeper import Sweeper


def _settings(**overrides) -> Settings:
    base = {
        "DATABASE_URL": SecretStr("postgresql://u:p@localhost/db"),
        "REDIS_URL": SecretStr("redis://localhost:6379/0"),
        "JWT_SECRET": SecretStr("x" * 32),
        "ADMIN_USERNAME": "admin",
        "ADMIN_PASSWORD_HASH": SecretStr("$argon2id$fake"),
        "SAGA_TEMPLATES_DIR": Path("/fake/templates"),
        "TAPESTRY_PATH": Path("/fake/tapestry.yaml"),
    }
    base.update(overrides)
    return Settings(**base)


class _FakeExpiredRepo:
    def __init__(self, rows: list[tuple[str, SagaState]]) -> None:
        self._rows = rows
        self.find_calls: list[int] = []

    def find_expired(self, limit: int) -> list[tuple[str, SagaState]]:
        self.find_calls.append(limit)
        return list(self._rows)

    def load(self, saga_id: str) -> None:
        raise AssertionError("sweeper must never reload state to choose the step")


class _FakeRunner:
    def __init__(self, errors: dict[str, Exception] | None = None) -> None:
        self._errors = errors or {}
        self.events: list[tuple[str, object]] = []

    def handle_event(self, saga_id: str, event: object) -> None:
        self.events.append((saga_id, event))
        if saga_id in self._errors:
            raise self._errors[saga_id]


def test_sweep_once_dispatched_step_emits_step_failed_and_logs(caplog) -> None:
    state = SagaState(
        "s-fwd",
        SagaStatus.RUNNING,
        (
            StepState("step-1", "Charge", StepStatus.SUCCEEDED),
            StepState("step-2", "Ship", StepStatus.DISPATCHED),
        ),
    )
    repo = _FakeExpiredRepo([("s-fwd", state)])
    runner = _FakeRunner()
    sweeper = Sweeper(repo, runner, interval_seconds=5)

    with caplog.at_level(logging.WARNING, logger="spindle_core.sweeper"):
        handled = sweeper.sweep_once()

    assert handled == 1
    assert repo.find_calls == [100]
    assert len(runner.events) == 1
    saga_id, event = runner.events[0]
    assert saga_id == "s-fwd"
    assert isinstance(event, StepFailed)
    assert event.saga_id == "s-fwd"
    assert event.step_id == "step-2"
    assert "s-fwd" in caplog.text
    assert "step-2" in caplog.text
    assert "StepFailed" in caplog.text
    assert any(
        r.levelno == logging.WARNING and "sweeper handled timeout" in r.getMessage()
        for r in caplog.records
    )
    assert "Charge" not in caplog.text
    assert "Ship" not in caplog.text


def test_sweep_once_compensating_step_emits_compensation_failed_and_logs(caplog) -> None:
    state = SagaState(
        "s-comp",
        SagaStatus.COMPENSATING,
        (
            StepState("step-1", "Charge", StepStatus.COMPENSATING),
            StepState("step-2", "Ship", StepStatus.FAILED),
        ),
    )
    repo = _FakeExpiredRepo([("s-comp", state)])
    runner = _FakeRunner()
    sweeper = Sweeper(repo, runner)

    with caplog.at_level(logging.WARNING, logger="spindle_core.sweeper"):
        handled = sweeper.sweep_once()

    assert handled == 1
    assert repo.find_calls == [100]
    assert len(runner.events) == 1
    saga_id, event = runner.events[0]
    assert saga_id == "s-comp"
    assert isinstance(event, CompensationFailed)
    assert event.saga_id == "s-comp"
    assert event.step_id == "step-1"
    assert "s-comp" in caplog.text
    assert "step-1" in caplog.text
    assert "CompensationFailed" in caplog.text
    assert any(
        r.levelno == logging.WARNING and "sweeper handled timeout" in r.getMessage()
        for r in caplog.records
    )
    assert "Charge" not in caplog.text
    assert "Ship" not in caplog.text


@pytest.mark.parametrize(
    "saga_id,state",
    [
        (
            "s-completed",
            SagaState("s-completed", SagaStatus.COMPLETED, (StepState("a", "T", StepStatus.SUCCEEDED),)),
        ),
        (
            "s-compensated",
            SagaState("s-compensated", SagaStatus.COMPENSATED, (StepState("a", "T", StepStatus.COMPENSATED),)),
        ),
        (
            "s-failed-stuck",
            SagaState("s-failed-stuck", SagaStatus.FAILED, (StepState("a", "T", StepStatus.COMPENSATING),)),
        ),
        (
            "s-running-none",
            SagaState("s-running-none", SagaStatus.RUNNING, (StepState("a", "T", StepStatus.PENDING),)),
        ),
        (
            "s-comp-no-step",
            SagaState("s-comp-no-step", SagaStatus.COMPENSATING, (StepState("a", "T", StepStatus.SUCCEEDED),)),
        ),
    ],
)
def test_sweep_once_neither_logs_warning_and_skips(saga_id: str, state: SagaState, caplog) -> None:
    repo = _FakeExpiredRepo([(saga_id, state)])
    runner = _FakeRunner()
    sweeper = Sweeper(repo, runner)

    with caplog.at_level(logging.WARNING, logger="spindle_core.sweeper"):
        handled = sweeper.sweep_once()

    assert handled == 0
    assert runner.events == []
    assert saga_id in caplog.text
    assert any(r.levelno == logging.WARNING for r in caplog.records)


def test_sweep_once_errors_do_not_stop_batch(caplog) -> None:
    def _disp(sid: str) -> tuple[str, SagaState]:
        return (
            sid,
            SagaState(sid, SagaStatus.RUNNING, (StepState("s1", "T", StepStatus.DISPATCHED),)),
        )

    repo = _FakeExpiredRepo(
        [_disp("e-invalid"), _disp("e-unknown"), _disp("e-conflict"), _disp("e-runtime"), _disp("ok-last")]
    )
    runner = _FakeRunner(
        errors={
            "e-invalid": InvalidTransition("bad"),
            "e-unknown": UnknownSaga("e-unknown"),
            "e-conflict": ConcurrencyConflict("busy"),
            "e-runtime": RuntimeError("unexpected"),
        }
    )
    sweeper = Sweeper(repo, runner)

    with caplog.at_level(logging.WARNING, logger="spindle_core.sweeper"):
        handled = sweeper.sweep_once()

    assert handled == 1
    assert [sid for sid, _ in runner.events] == [
        "e-invalid",
        "e-unknown",
        "e-conflict",
        "e-runtime",
        "ok-last",
    ]
    assert "InvalidTransition" in caplog.text
    assert "UnknownSaga" in caplog.text
    assert "ConcurrencyConflict" in caplog.text
    assert "unexpected" in caplog.text


def test_sweep_interval_setting_and_validation() -> None:
    assert _settings().SWEEP_INTERVAL_SECONDS == 5
    assert _settings(SWEEP_INTERVAL_SECONDS=10).SWEEP_INTERVAL_SECONDS == 10
    assert _settings(SWEEP_INTERVAL_SECONDS=0.25).SWEEP_INTERVAL_SECONDS == 0.25

    for bad in (0, -1, -0.5, float("inf"), float("-inf"), float("nan")):
        with pytest.raises(ValidationError):
            _settings(SWEEP_INTERVAL_SECONDS=bad)


@pytest.mark.parametrize("bad", [0, -1, -0.5, float("inf"), float("nan"), True, False])
def test_sweeper_rejects_invalid_interval(bad) -> None:
    with pytest.raises(ValueError, match="interval_seconds"):
        Sweeper(_FakeExpiredRepo([]), _FakeRunner(), interval_seconds=bad)


def test_sweeper_thread_starts_sweeps_and_stops_promptly() -> None:
    stop = threading.Event()
    repo = _FakeExpiredRepo([])
    sweeper = Sweeper(repo, _FakeRunner(), interval_seconds=60)

    thread = threading.Thread(target=sweeper.run, args=(stop,), daemon=True)
    thread.start()
    deadline = time.monotonic() + 2.0
    while not repo.find_calls and time.monotonic() < deadline:
        time.sleep(0.01)
    assert repo.find_calls == [100]

    start = time.monotonic()
    stop.set()
    thread.join(timeout=2.0)
    elapsed = time.monotonic() - start
    assert not thread.is_alive()
    assert elapsed < 1.0


def test_run_sweeper_supervised_restarts_after_crash_and_exits_on_stop(caplog) -> None:
    stop = threading.Event()
    calls = 0

    def _run(stop_event: threading.Event) -> None:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("transient db outage")
        stop_event.set()

    fake_sweeper = MagicMock(run=_run)
    with caplog.at_level(logging.ERROR, logger="spindle_core.api.lifespan"):
        _run_sweeper_supervised(fake_sweeper, stop)

    assert calls == 2
    assert "sweeper crashed; restarting in 1s" in caplog.text


def test_lifespan_wires_sweeper_interval_and_stops_thread() -> None:
    settings = _settings(STEP_TIMEOUT_SECONDS=120, SWEEP_INTERVAL_SECONDS=12)
    fake_redis = MagicMock()
    fake_redis.xreadgroup.return_value = []

    async def _run() -> None:
        with (
            patch("spindle_core.api.lifespan.create_db_engine", return_value=MagicMock()),
            patch("spindle_core.api.lifespan.make_session_factory", return_value=MagicMock()),
            patch("spindle_core.api.lifespan.redis_lib.Redis.from_url", return_value=fake_redis),
            patch("spindle_core.api.lifespan.load_tapestry_store", return_value=MagicMock()),
            patch("spindle_core.api.lifespan.TemplateStore.from_dir", return_value=MagicMock()),
            patch("spindle_core.api.lifespan.PgSagaRepository", return_value=MagicMock()) as mock_repo_cls,
            patch("spindle_core.api.lifespan.RedisCommandBus", return_value=MagicMock()),
            patch(
                "spindle_core.api.lifespan.OutboxRelay",
                return_value=MagicMock(run_forever=lambda stop: stop.wait()),
            ),
            patch("spindle_core.api.lifespan.Sweeper") as mock_sweeper_cls,
        ):
            mock_sweeper_cls.return_value.run.side_effect = lambda stop: stop.wait()
            app = MagicMock()
            app.state = MagicMock()
            async with make_lifespan(settings)(app):
                t = app.state.sweeper_thread
                assert isinstance(t, threading.Thread)
                assert t.name == "sweeper"
                assert t.is_alive()
            assert not t.is_alive()
            assert mock_repo_cls.call_args.kwargs["step_timeout_seconds"] == 120
            assert mock_sweeper_cls.call_args.kwargs["interval_seconds"] == 12
            cancel_step = mock_sweeper_cls.call_args.kwargs["cancel_step"]
            cancel_step("s-1", "step-2")
            fake_redis.set.assert_called_once_with(
                cancel_marker_key("s-1", "step-2"),
                "1",
                ex=CANCEL_MARKER_TTL_SECONDS,
            )

    asyncio.run(_run())


def test_cancel_marker_key_and_ttl_constant() -> None:
    assert CANCEL_MARKER_TTL_SECONDS == 7 * 24 * 60 * 60
    assert cancel_marker_key("s-1", "step-2") == "spindle:cancel:s-1:step-2"


def test_sweep_once_calls_cancel_before_handle_event_for_step_failed() -> None:
    state = SagaState(
        "s-fwd",
        SagaStatus.RUNNING,
        (
            StepState("step-1", "Charge", StepStatus.SUCCEEDED),
            StepState("step-2", "Ship", StepStatus.DISPATCHED),
        ),
    )
    order: list[tuple] = []

    def _cancel(saga_id: str, step_id: str) -> None:
        order.append(("cancel", saga_id, step_id))

    class _RecordingRunner:
        def handle_event(self, saga_id: str, event: object) -> None:
            order.append(("handle_event", saga_id, event))

    repo = _FakeExpiredRepo([("s-fwd", state)])
    sweeper = Sweeper(repo, _RecordingRunner(), cancel_step=_cancel)

    handled = sweeper.sweep_once()

    assert handled == 1
    assert len(order) == 2
    assert order[0] == ("cancel", "s-fwd", "step-2")
    assert order[1][0] == "handle_event"
    assert order[1][1] == "s-fwd"
    assert isinstance(order[1][2], StepFailed)


def test_sweep_once_does_not_call_cancel_for_compensation_failed() -> None:
    state = SagaState(
        "s-comp",
        SagaStatus.COMPENSATING,
        (
            StepState("step-1", "Charge", StepStatus.COMPENSATING),
            StepState("step-2", "Ship", StepStatus.FAILED),
        ),
    )
    cancel_calls: list[tuple[str, str]] = []
    repo = _FakeExpiredRepo([("s-comp", state)])
    runner = _FakeRunner()
    sweeper = Sweeper(repo, runner, cancel_step=lambda sid, stid: cancel_calls.append((sid, stid)))

    handled = sweeper.sweep_once()

    assert handled == 1
    assert cancel_calls == []
    assert len(runner.events) == 1
    assert isinstance(runner.events[0][1], CompensationFailed)


def test_sweep_once_cancel_error_skips_saga_and_continues_batch(caplog) -> None:
    def _disp(sid: str) -> tuple[str, SagaState]:
        return (
            sid,
            SagaState(sid, SagaStatus.RUNNING, (StepState("s1", "T", StepStatus.DISPATCHED),)),
        )

    cancel_calls: list[tuple[str, str]] = []

    def _cancel(saga_id: str, step_id: str) -> None:
        cancel_calls.append((saga_id, step_id))
        if saga_id == "s-fail":
            raise RuntimeError("redis down")

    repo = _FakeExpiredRepo([_disp("s-fail"), _disp("s-ok")])
    runner = _FakeRunner()
    sweeper = Sweeper(repo, runner, cancel_step=_cancel)

    with caplog.at_level(logging.ERROR, logger="spindle_core.sweeper"):
        handled = sweeper.sweep_once()

    assert handled == 1
    assert cancel_calls == [("s-fail", "s1"), ("s-ok", "s1")]
    assert [sid for sid, _ in runner.events] == ["s-ok"]
    assert "s-fail" in caplog.text
    assert "redis down" in caplog.text
