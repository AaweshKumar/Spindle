# Component: Spindle Architecture
# File: consumer.py
# Description: ConnectorConsumer — the push-model generic config-driven consumer.
#
#   Reads DispatchStep / DispatchCompensation messages from the work stream
#   (spindle:work:{step_type}), calls the microservice endpoint described by
#   the matching Tapestry config, and publishes the outcome event to
#   spindle:results.
#
#   Layering:
#     Imports downward into streams/ (L1) and workers/ (L1), and sideways into
#     tapestry/ (L2a, same layer).  Never imported by any layer below.

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable

import redis

from spindle_core.callspec.retry import (
    CLAIM_IDLE_MS,
    CONNECTOR_MAX_DELIVERIES,
    MAX_STEP_BUDGET_SECONDS,
    RetryPolicy,
    is_retryable_exception,
    is_retryable_status,
)
from spindle_core.streams.consumer import consume_loop, ensure_group
from spindle_core.streams.keys import (
    DEAD_WORK_STREAM_PREFIX,
    RESULTS_STREAM_KEY,
    WORK_STREAM_PREFIX,
    cancel_marker_key,
)
from spindle_core.tapestry.loader import TapestryStore
from spindle_core.tapestry.models import RequestConfig, SuccessCheck

from .caller import HttpClient, HttpResponse, UrllibHttpClient, call_endpoint, is_success
from .outcomes import OutcomeTracker

logger = logging.getLogger(__name__)

# ---- Stream key constants -----------------------------------------------

# WORK_STREAM_PREFIX is sourced from streams/keys.py (single source of truth)
# and imported above.  It remains importable from this module and from
# connectors/__init__.py for back-compat.
WORK_GROUP_NAME = "spindle-connectors"

# RESULTS_STREAM_KEY is sourced from streams/keys.py and imported above;
# it remains importable from this module for back-compat.

_DEFAULT_RETRY_POLICY = RetryPolicy()

# -------------------------------------------------------------------------


class ConnectorConsumer:
    """
    Generic config-driven consumer for a single step type.

    For each incoming DispatchStep or DispatchCompensation message:
      1. Load the Tapestry config for the step type.
      2. Build and send the HTTP request.
      3. Evaluate the response with the configured SuccessCheck.
      4. Publish the outcome event (StepSucceeded / StepFailed /
         CompensationSucceeded / CompensationFailed) to spindle:results.
      5. Record the call outcome in the OutcomeTracker.

    The stream key consumed is spindle:work:{step_type}.
    """

    def __init__(
        self,
        redis_client: redis.Redis,
        tapestry: TapestryStore,
        step_type: str,
        consumer_name: str,
        tracker: OutcomeTracker | None = None,
        http_client: HttpClient | None = None,
        stop: threading.Event | None = None,
        sleep: Callable[[float], None] | None = None,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self._r = redis_client
        self._tapestry = tapestry
        self._step_type = step_type
        self._consumer_name = consumer_name
        self._tracker = tracker if tracker is not None else OutcomeTracker()
        self._http = http_client if http_client is not None else UrllibHttpClient()
        self._stream = f"{WORK_STREAM_PREFIX}{step_type}"
        self._stop = stop
        self._sleep = sleep if sleep is not None else time.sleep
        self._clock = clock if clock is not None else time.monotonic

    # -- public API --

    def run(self) -> None:
        """Block and process messages until the process is killed or *stop* is set."""
        logger.info(
            "connector starting: step_type=%r stream=%r consumer=%r",
            self._step_type,
            self._stream,
            self._consumer_name,
        )
        consume_loop(
            self._r,
            self._consumer_name,
            self._handle_message,
            stream=self._stream,
            group=WORK_GROUP_NAME,
            batch_size=1,
            claim_idle_ms=CLAIM_IDLE_MS,
            stop=self._stop,
            dead_letter_stream=f"{DEAD_WORK_STREAM_PREFIX}{self._step_type}",
            max_deliveries=CONNECTOR_MAX_DELIVERIES,
        )

    def handle_once(self, message_id: str, fields: dict[str, str]) -> None:
        """
        Process a single message outside the consume loop.
        Primarily used in tests and manual invocation.
        """
        self._handle_message(message_id, fields)

    # -- internal dispatch --

    def _handle_message(self, message_id: str, fields: dict[str, str]) -> None:
        msg_type = fields.get("type", "")
        saga_id = fields.get("saga_id", "")
        step_id = fields.get("step_id", "")

        if msg_type == "DispatchStep":
            self._handle_dispatch_step(saga_id, step_id, fields)
        elif msg_type == "DispatchCompensation":
            self._handle_dispatch_compensation(saga_id, step_id, fields)
        else:
            logger.warning(
                "unrecognised message type %r in message %s — skipped",
                msg_type,
                message_id,
            )

    def _is_step_cancelled(self, saga_id: str, step_id: str, *, attempt: int) -> bool:
        """Return True iff a cancel marker exists for this forward step.

        Redis errors propagate so consume_loop leaves the message pending.
        """
        if self._r.exists(cancel_marker_key(saga_id, step_id)):
            logger.warning(
                "skipping cancelled step: saga_id=%s step_id=%s attempt=%d",
                saga_id,
                step_id,
                attempt,
            )
            return True
        return False

    def _call_with_retry(
        self,
        config: RequestConfig,
        success_check: SuccessCheck,
        saga_id: str,
        step_id: str,
        fields: dict[str, str],
        *,
        operation: str,
        check_cancelled: bool = False,
    ) -> tuple[HttpResponse | None, bool, Exception | None, bool]:
        """Call *config* with bounded retry using RetryPolicy defaults.

        Returns ``(response, succeeded, exc, cancelled)``. At most one of
        *response* or *exc* is non-None; when *cancelled* is True both are None.
        """
        policy = _DEFAULT_RETRY_POLICY
        start = self._clock()
        for attempt in range(1, policy.max_attempts + 1):
            if (
                check_cancelled
                and attempt > 1
                and self._is_step_cancelled(saga_id, step_id, attempt=attempt)
            ):
                return None, False, None, True
            try:
                response = call_endpoint(config, fields, self._http)
            except Exception as exc:
                if attempt >= policy.max_attempts or not is_retryable_exception(exc):
                    return None, False, exc, False
                delay = policy.delay_before_retry(attempt)
                elapsed = self._clock() - start
                if not (elapsed + delay + config.timeout_seconds <= MAX_STEP_BUDGET_SECONDS):
                    return None, False, exc, False
                logger.warning(
                    "retrying %s: saga_id=%s step_id=%s attempt=%d exception=%s",
                    operation,
                    saga_id,
                    step_id,
                    attempt,
                    type(exc).__name__,
                )
                self._sleep(delay)
                continue

            if is_success(response, success_check):
                return response, True, None, False

            if attempt >= policy.max_attempts or not is_retryable_status(
                response.status_code
            ):
                return response, False, None, False

            delay = policy.delay_before_retry(attempt)
            elapsed = self._clock() - start
            if not (elapsed + delay + config.timeout_seconds <= MAX_STEP_BUDGET_SECONDS):
                return response, False, None, False
            logger.warning(
                "retrying %s: saga_id=%s step_id=%s attempt=%d status=%d",
                operation,
                saga_id,
                step_id,
                attempt,
                response.status_code,
            )
            self._sleep(delay)

        raise AssertionError("unreachable: retry loop exited without returning")

    # -- execute path --

    def _handle_dispatch_step(
        self, saga_id: str, step_id: str, fields: dict[str, str]
    ) -> None:
        if self._is_step_cancelled(saga_id, step_id, attempt=1):
            return

        config = self._tapestry.get(self._step_type)
        if config is None:
            reason = f"no Tapestry config registered for step_type={self._step_type!r}"
            logger.error(reason)
            self._publish_result("StepFailed", saga_id, step_id, reason=reason)
            self._tracker.record_failure(self._step_type)
            return

        response, succeeded, exc, cancelled = self._call_with_retry(
            config.execute,
            config.execute_success_check,
            saga_id,
            step_id,
            fields,
            operation="step",
            check_cancelled=True,
        )
        if cancelled:
            return
        if exc is not None:
            reason = f"HTTP call raised: {exc}"
            logger.error(
                "execute HTTP call failed: saga=%s step=%s",
                saga_id,
                step_id,
                exc_info=exc,
            )
            self._publish_result("StepFailed", saga_id, step_id, reason=reason)
            self._tracker.record_failure(self._step_type)
            return

        assert response is not None
        if succeeded:
            logger.info("step succeeded: saga=%s step=%s", saga_id, step_id)
            self._publish_result("StepSucceeded", saga_id, step_id)
            self._tracker.record_success(self._step_type)
        else:
            reason = (
                f"service returned http_status={response.status_code}; "
                f"body_prefix={response.text()[:200]!r}"
            )
            logger.warning(
                "step failed: saga=%s step=%s %s", saga_id, step_id, reason
            )
            self._publish_result("StepFailed", saga_id, step_id, reason=reason)
            self._tracker.record_failure(self._step_type)

    # -- compensation path --

    def _handle_dispatch_compensation(
        self, saga_id: str, step_id: str, fields: dict[str, str]
    ) -> None:
        config = self._tapestry.get(self._step_type)
        if config is None:
            reason = f"no Tapestry config registered for step_type={self._step_type!r}"
            logger.error(reason)
            self._publish_result(
                "CompensationFailed", saga_id, step_id, reason=reason
            )
            return

        comp = config.compensation
        if comp is None:
            reason = (
                f"step_type={self._step_type!r} has no compensation config; "
                "manual intervention required"
            )
            logger.warning(
                "no compensation config: saga=%s step=%s", saga_id, step_id
            )
            self._publish_result(
                "CompensationFailed", saga_id, step_id, reason=reason
            )
            return

        if comp.requires_manual_review:
            reason = "compensation requires manual review per Tapestry config"
            logger.warning(
                "manual review required: saga=%s step=%s", saga_id, step_id
            )
            self._publish_result(
                "CompensationFailed", saga_id, step_id, reason=reason
            )
            return

        # Automatic compensation call.  Invariant: comp.request is non-None here
        # (enforced by tapestry/loader.py).
        assert comp.request is not None, (
            "loader invariant violated: requires_manual_review=False but request=None"
        )
        success_check = comp.success_check or config.execute_success_check

        response, succeeded, exc, _cancelled = self._call_with_retry(
            comp.request,
            success_check,
            saga_id,
            step_id,
            fields,
            operation="compensation",
        )
        if exc is not None:
            reason = f"compensation HTTP call raised: {exc}"
            logger.error(
                "compensation HTTP call failed: saga=%s step=%s",
                saga_id,
                step_id,
                exc_info=exc,
            )
            self._publish_result(
                "CompensationFailed", saga_id, step_id, reason=reason
            )
            return

        assert response is not None
        if succeeded:
            logger.info(
                "compensation succeeded: saga=%s step=%s", saga_id, step_id
            )
            self._publish_result("CompensationSucceeded", saga_id, step_id)
        else:
            reason = (
                f"compensation returned http_status={response.status_code}; "
                f"body_prefix={response.text()[:200]!r}"
            )
            logger.warning(
                "compensation failed: saga=%s step=%s %s", saga_id, step_id, reason
            )
            self._publish_result(
                "CompensationFailed", saga_id, step_id, reason=reason
            )

    # -- result publishing --

    def _publish_result(
        self,
        event_type: str,
        saga_id: str,
        step_id: str,
        *,
        reason: str = "",
    ) -> None:
        """
        Publish an outcome event to spindle:results.

        Schema mirrors the engine Event types so the orchestrator's future
        consumer can deserialise directly into StepSucceeded / StepFailed /
        CompensationSucceeded / CompensationFailed:
          type      — event class name (string)
          saga_id   — str
          step_id   — str
          reason    — str, only present for *Failed events
        """
        result_fields: dict[str, str] = {
            "type": event_type,
            "saga_id": saga_id,
            "step_id": step_id,
        }
        if reason:
            result_fields["reason"] = reason
        self._r.xadd(RESULTS_STREAM_KEY, result_fields)
