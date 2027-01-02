"""Unit tests for bounded retry behavior in ConnectorConsumer.

Uses injected sleep and clock callables so no test sleeps.
"""

from __future__ import annotations

import json
import logging
import urllib.error
from unittest.mock import MagicMock

import pytest

from spindle_core.callspec.retry import MAX_STEP_BUDGET_SECONDS
from spindle_core.connectors.caller import HttpResponse
from spindle_core.connectors.consumer import RESULTS_STREAM_KEY, ConnectorConsumer
from spindle_core.tapestry.loader import TapestryStore
from spindle_core.tapestry.models import (
    CompensationConfig,
    RequestConfig,
    StepConfig,
    SuccessCheck,
)

STEP_TYPE = "ChargePayment"

DISPATCH_STEP = {
    "type": "DispatchStep",
    "saga_id": "saga-retry-1",
    "step_id": "charge-payment",
    "step_type": STEP_TYPE,
    "idempotency_key": "saga-retry-1:charge-payment:execute",
}

DISPATCH_COMP = {
    "type": "DispatchCompensation",
    "saga_id": "saga-retry-1",
    "step_id": "charge-payment",
    "step_type": STEP_TYPE,
    "idempotency_key": "saga-retry-1:charge-payment:compensate",
}


class _FakeClock:
    def __init__(self, start: float = 0.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def _make_consumer(
    *,
    timeout_seconds: float = 30.0,
    execute_success_check: SuccessCheck | None = None,
    comp_success_check: SuccessCheck | None = None,
    clock: _FakeClock | None = None,
    side_effect=None,
) -> tuple[ConnectorConsumer, MagicMock, MagicMock, list[float], _FakeClock]:
    cfg = StepConfig(
        step_type=STEP_TYPE,
        execute=RequestConfig(url="http://svc/charge", timeout_seconds=timeout_seconds),
        execute_success_check=execute_success_check or SuccessCheck(),
        compensation=CompensationConfig(
            requires_manual_review=False,
            request=RequestConfig(url="http://svc/refund", timeout_seconds=timeout_seconds),
            success_check=comp_success_check,
        ),
    )
    r = MagicMock()
    r.exists.return_value = 0
    http = MagicMock()
    if side_effect is not None:
        http.request.side_effect = side_effect
    sleeps: list[float] = []
    fake_clock = clock if clock is not None else _FakeClock()

    def _sleep(delay: float) -> None:
        sleeps.append(delay)
        fake_clock.advance(delay)

    consumer = ConnectorConsumer(
        redis_client=r,
        tapestry=TapestryStore([cfg]),
        step_type=STEP_TYPE,
        consumer_name="test-consumer",
        http_client=http,
        sleep=_sleep,
        clock=fake_clock,
    )
    return consumer, r, http, sleeps, fake_clock


def _retry_warnings(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [
        rec
        for rec in caplog.records
        if rec.levelno == logging.WARNING and rec.getMessage().startswith("retrying ")
    ]


def _idem_keys(http: MagicMock) -> list[str | None]:
    return [
        call.kwargs.get("headers", {}).get("Idempotency-Key")
        for call in http.request.call_args_list
    ]


def test_step_fails_twice_then_succeeds(caplog: pytest.LogCaptureFixture):
    body_secret = "sensitive-error-body-503"
    consumer, r, http, sleeps, _ = _make_consumer(
        side_effect=[
            HttpResponse(status_code=503, body=body_secret.encode()),
            HttpResponse(status_code=429, body=b"rate-limited-body"),
            HttpResponse(status_code=200, body=b'{"ok": true}'),
        ]
    )

    with caplog.at_level(logging.WARNING, logger="spindle_core.connectors.consumer"):
        consumer.handle_once("msg-1", DISPATCH_STEP)

    assert http.request.call_count == 3
    assert sleeps == [0.5, 1.0]
    assert _idem_keys(http) == [DISPATCH_STEP["idempotency_key"]] * 3
    assert r.xadd.call_count == 1
    assert r.xadd.call_args.args == (
        RESULTS_STREAM_KEY,
        {
            "type": "StepSucceeded",
            "saga_id": "saga-retry-1",
            "step_id": "charge-payment",
        },
    )
    snap = consumer._tracker.snapshot(STEP_TYPE)
    assert snap.success_count == 1
    assert snap.failure_count == 0

    warnings = _retry_warnings(caplog)
    assert len(warnings) == 2
    assert "saga_id=saga-retry-1" in warnings[0].getMessage()
    assert "step_id=charge-payment" in warnings[0].getMessage()
    assert "attempt=1" in warnings[0].getMessage()
    assert "status=503" in warnings[0].getMessage()
    assert body_secret not in warnings[0].getMessage()
    assert "attempt=2" in warnings[1].getMessage()
    assert "status=429" in warnings[1].getMessage()
    assert "rate-limited-body" not in warnings[1].getMessage()


def test_step_all_attempts_fail(caplog: pytest.LogCaptureFixture):
    body_secret = "internal-stack-trace"
    consumer, r, http, sleeps, _ = _make_consumer(
        side_effect=[
            HttpResponse(status_code=500, body=body_secret.encode()),
            HttpResponse(status_code=502, body=body_secret.encode()),
            HttpResponse(status_code=504, body=body_secret.encode()),
        ]
    )

    with caplog.at_level(logging.WARNING, logger="spindle_core.connectors.consumer"):
        consumer.handle_once("msg-1", DISPATCH_STEP)

    assert http.request.call_count == 3
    assert sleeps == [0.5, 1.0]
    assert _idem_keys(http) == [DISPATCH_STEP["idempotency_key"]] * 3
    assert r.xadd.call_count == 1
    payload = r.xadd.call_args.args[1]
    assert payload["type"] == "StepFailed"
    assert "http_status=504" in payload["reason"]
    snap = consumer._tracker.snapshot(STEP_TYPE)
    assert snap.success_count == 0
    assert snap.failure_count == 1

    warnings = _retry_warnings(caplog)
    assert len(warnings) == 2
    assert [w.getMessage().split("attempt=")[1].split()[0] for w in warnings] == ["1", "2"]
    for rec in warnings:
        assert body_secret not in rec.getMessage()


def test_retryable_exception_retried_and_logged_without_message_body(
    caplog: pytest.LogCaptureFixture,
):
    secret = "secret-exc-detail"
    consumer, r, http, sleeps, _ = _make_consumer(
        side_effect=[
            TimeoutError(secret),
            urllib.error.URLError(ConnectionResetError(secret)),
            HttpResponse(status_code=200, body=b"{}"),
        ]
    )

    with caplog.at_level(logging.WARNING, logger="spindle_core.connectors.consumer"):
        consumer.handle_once("msg-1", DISPATCH_STEP)

    assert http.request.call_count == 3
    assert sleeps == [0.5, 1.0]
    assert _idem_keys(http) == [DISPATCH_STEP["idempotency_key"]] * 3
    assert r.xadd.call_count == 1
    assert r.xadd.call_args.args[1]["type"] == "StepSucceeded"

    warnings = _retry_warnings(caplog)
    assert len(warnings) == 2
    assert "saga_id=saga-retry-1" in warnings[0].getMessage()
    assert "step_id=charge-payment" in warnings[0].getMessage()
    assert "attempt=1" in warnings[0].getMessage()
    assert "TimeoutError" in warnings[0].getMessage()
    assert secret not in warnings[0].getMessage()
    assert "attempt=2" in warnings[1].getMessage()
    assert "URLError" in warnings[1].getMessage()
    assert secret not in warnings[1].getMessage()


def test_no_retry_on_non_retryable_exception():
    consumer, r, http, sleeps, _ = _make_consumer(
        side_effect=[urllib.error.URLError("unknown url type")]
    )
    consumer.handle_once("msg-1", DISPATCH_STEP)

    assert http.request.call_count == 1
    assert sleeps == []
    assert r.xadd.call_count == 1
    assert r.xadd.call_args.args[1]["type"] == "StepFailed"


def test_no_retry_on_declined_200(caplog: pytest.LogCaptureFixture):
    check = SuccessCheck(
        ok_status_codes=frozenset({200}),
        body_field="status",
        body_field_value="charged",
    )
    consumer, r, http, sleeps, _ = _make_consumer(
        execute_success_check=check,
        side_effect=[
            HttpResponse(
                status_code=200,
                body=json.dumps({"status": "declined"}).encode(),
            )
        ],
    )

    with caplog.at_level(logging.WARNING, logger="spindle_core.connectors.consumer"):
        consumer.handle_once("msg-1", DISPATCH_STEP)

    assert http.request.call_count == 1
    assert sleeps == []
    assert r.xadd.call_count == 1
    payload = r.xadd.call_args.args[1]
    assert payload["type"] == "StepFailed"
    assert "declined" in payload["reason"]
    assert _retry_warnings(caplog) == []


@pytest.mark.parametrize("status", [400, 401, 403, 404, 408, 409, 422])
def test_no_retry_on_non_retryable_4xx(status: int, caplog: pytest.LogCaptureFixture):
    consumer, r, http, sleeps, _ = _make_consumer(
        side_effect=[HttpResponse(status_code=status, body=b"client error")]
    )

    with caplog.at_level(logging.WARNING, logger="spindle_core.connectors.consumer"):
        consumer.handle_once("msg-1", DISPATCH_STEP)

    assert http.request.call_count == 1
    assert sleeps == []
    assert r.xadd.call_count == 1
    assert r.xadd.call_args.args[1]["type"] == "StepFailed"
    assert _retry_warnings(caplog) == []


def test_budget_stops_retry_before_attempt_2():
    clock = _FakeClock()

    def _slow_503(*args, **kwargs):
        clock.advance(90.0)
        return HttpResponse(status_code=503, body=b"slow")

    consumer, r, http, sleeps, _ = _make_consumer(
        timeout_seconds=30.0,
        clock=clock,
        side_effect=_slow_503,
    )
    consumer.handle_once("msg-1", DISPATCH_STEP)

    # 90.0 + 0.5 + 30.0 = 120.5 > 120.0 -> do not retry
    assert http.request.call_count == 1
    assert sleeps == []
    assert r.xadd.call_count == 1
    assert r.xadd.call_args.args[1]["type"] == "StepFailed"


def test_budget_stops_retry_before_attempt_3():
    clock = _FakeClock()

    def _slow_503(*args, **kwargs):
        clock.advance(45.0)
        return HttpResponse(status_code=503, body=b"slow")

    consumer, r, http, sleeps, _ = _make_consumer(
        timeout_seconds=45.0,
        clock=clock,
        side_effect=_slow_503,
    )
    consumer.handle_once("msg-1", DISPATCH_STEP)

    # After attempt 1: 45.0 + 0.5 + 45.0 = 90.5 <= 120.0 -> retry 2 runs.
    # After attempt 2: 90.5 + 1.0 + 45.0 = 136.5 > 120.0 -> stop before attempt 3.
    assert http.request.call_count == 2
    assert sleeps == [0.5]
    assert r.xadd.call_count == 1
    assert r.xadd.call_args.args[1]["type"] == "StepFailed"


def test_budget_allows_exact_boundary_then_stops_next_retry():
    clock = _FakeClock()
    calls = 0

    def _timed_503(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            clock.advance(MAX_STEP_BUDGET_SECONDS - 30.5)  # 89.5 + 0.5 + 30.0 == 120.0
        else:
            clock.advance(0.1)  # 90.1 + 1.0 + 30.0 == 121.1 > 120.0
        return HttpResponse(status_code=503, body=b"slow")

    consumer, r, http, sleeps, _ = _make_consumer(
        timeout_seconds=30.0,
        clock=clock,
        side_effect=_timed_503,
    )
    consumer.handle_once("msg-1", DISPATCH_STEP)

    assert http.request.call_count == 2
    assert sleeps == [0.5]
    assert r.xadd.call_count == 1
    assert r.xadd.call_args.args[1]["type"] == "StepFailed"


def test_budget_stops_retry_after_retryable_exception():
    clock = _FakeClock()

    def _slow_timeout(*args, **kwargs):
        clock.advance(95.0)
        raise TimeoutError("timed out")

    consumer, r, http, sleeps, _ = _make_consumer(
        timeout_seconds=30.0,
        clock=clock,
        side_effect=_slow_timeout,
    )
    consumer.handle_once("msg-1", DISPATCH_STEP)

    assert http.request.call_count == 1
    assert sleeps == []
    assert r.xadd.call_count == 1
    assert r.xadd.call_args.args[1]["type"] == "StepFailed"


def test_compensation_retried_until_success(caplog: pytest.LogCaptureFixture):
    body_secret = "comp-secret-body"
    consumer, r, http, sleeps, _ = _make_consumer(
        comp_success_check=SuccessCheck(
            ok_status_codes=frozenset({200}),
            body_field="status",
            body_field_value="undone",
        ),
        side_effect=[
            HttpResponse(status_code=503, body=body_secret.encode()),
            ConnectionRefusedError("conn refused"),
            HttpResponse(status_code=200, body=b'{"status": "undone"}'),
        ],
    )

    with caplog.at_level(logging.WARNING, logger="spindle_core.connectors.consumer"):
        consumer.handle_once("msg-1", DISPATCH_COMP)

    assert http.request.call_count == 3
    assert sleeps == [0.5, 1.0]
    assert _idem_keys(http) == [DISPATCH_COMP["idempotency_key"]] * 3
    assert r.xadd.call_count == 1
    assert r.xadd.call_args.args == (
        RESULTS_STREAM_KEY,
        {
            "type": "CompensationSucceeded",
            "saga_id": "saga-retry-1",
            "step_id": "charge-payment",
        },
    )
    warnings = _retry_warnings(caplog)
    assert len(warnings) == 2
    assert "saga_id=saga-retry-1" in warnings[0].getMessage()
    assert "step_id=charge-payment" in warnings[0].getMessage()
    assert "attempt=1" in warnings[0].getMessage()
    assert "status=503" in warnings[0].getMessage()
    assert body_secret not in warnings[0].getMessage()
    assert "attempt=2" in warnings[1].getMessage()
    assert "ConnectionRefusedError" in warnings[1].getMessage()
