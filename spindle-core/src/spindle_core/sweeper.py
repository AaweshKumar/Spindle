# Component: Spindle Architecture
# File: sweeper.py
# Description: Deadline sweeper that turns expired sagas into failure events for Runner.

from __future__ import annotations

import logging
import math
import threading
from collections.abc import Callable
from typing import Protocol

from spindle_core.engine import (
    CompensationFailed,
    InvalidTransition,
    SagaState,
    SagaStatus,
    StepFailed,
    StepStatus,
)
from spindle_core.orchestrator import ConcurrencyConflict, Runner, UnknownSaga

logger = logging.getLogger(__name__)

_BATCH_SIZE = 100
_STEP_TIMEOUT_REASON = "step timed out"
_COMPENSATION_TIMEOUT_REASON = "compensation timed out"


class ExpiredSagaStore(Protocol):
    def find_expired(self, limit: int) -> list[tuple[str, SagaState]]: ...


def _timeout_event(saga_id: str, state: SagaState) -> StepFailed | CompensationFailed | None:
    """Choose the timeout event solely from the state returned by find_expired()."""
    if state.status == SagaStatus.COMPENSATING:
        for step in state.steps:
            if step.status == StepStatus.COMPENSATING:
                return CompensationFailed(
                    saga_id=saga_id,
                    step_id=step.step_id,
                    reason=_COMPENSATION_TIMEOUT_REASON,
                )
    for step in state.steps:
        if step.status == StepStatus.DISPATCHED:
            return StepFailed(
                saga_id=saga_id,
                step_id=step.step_id,
                reason=_STEP_TIMEOUT_REASON,
            )
    return None


class Sweeper:
    """Scans expired sagas and dispatches timeout failure events to Runner."""

    def __init__(
        self,
        repo: ExpiredSagaStore,
        runner: Runner,
        interval_seconds: float = 5,
        cancel_step: Callable[[str, str], None] | None = None,
    ) -> None:
        if (
            isinstance(interval_seconds, bool)
            or not math.isfinite(interval_seconds)
            or interval_seconds <= 0
        ):
            raise ValueError("interval_seconds must be a finite number > 0")
        self._repo = repo
        self._runner = runner
        self._interval_seconds = interval_seconds
        self._cancel_step = cancel_step

    def sweep_once(self) -> int:
        """Process up to 100 expired sagas; return count handled without error.

        Per-saga errors are logged and skipped so one failing saga never stops
        the rest of the batch. Errors from ``find_expired`` propagate to the
        supervisor loop.
        """
        expired = self._repo.find_expired(_BATCH_SIZE)
        handled = 0

        for saga_id, state in expired:
            event = _timeout_event(saga_id, state)
            if event is None:
                logger.warning(
                    "sweeper skipping expired saga with no active step: saga_id=%s status=%s",
                    saga_id,
                    state.status,
                )
                continue

            kind = type(event).__name__
            if isinstance(event, StepFailed) and self._cancel_step is not None:
                try:
                    self._cancel_step(saga_id, event.step_id)
                except Exception:
                    logger.exception(
                        "sweeper failed to write cancel marker: saga_id=%s step_id=%s",
                        saga_id,
                        event.step_id,
                    )
                    continue

            try:
                self._runner.handle_event(saga_id, event)
            except (InvalidTransition, UnknownSaga, ConcurrencyConflict) as exc:
                logger.warning(
                    "sweeper failed to handle timeout: saga_id=%s step_id=%s kind=%s error=%s",
                    saga_id,
                    event.step_id,
                    kind,
                    type(exc).__name__,
                )
                continue
            except Exception:
                logger.exception(
                    "sweeper unexpected error handling timeout: saga_id=%s step_id=%s kind=%s",
                    saga_id,
                    event.step_id,
                    kind,
                )
                continue

            logger.warning(
                "sweeper handled timeout: saga_id=%s step_id=%s kind=%s",
                saga_id,
                event.step_id,
                kind,
            )
            handled += 1

        return handled

    def run(self, stop: threading.Event) -> None:
        """Sweep expired sagas until ``stop`` is set."""
        logger.info("sweeper starting: interval=%ss", self._interval_seconds)
        while not stop.is_set():
            self.sweep_once()
            stop.wait(self._interval_seconds)
