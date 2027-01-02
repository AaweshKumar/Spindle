"""
Unit tests for connectors/consumer.py (ConnectorConsumer).
Both Redis and the HTTP client are mocked — no live services required.
"""

import json
import logging
import threading
from unittest.mock import ANY, MagicMock, call

import pytest
import redis

from spindle_core.connectors.caller import HttpResponse
from spindle_core.connectors.consumer import (
    RESULTS_STREAM_KEY,
    WORK_GROUP_NAME,
    WORK_STREAM_PREFIX,
    ConnectorConsumer,
)
from spindle_core.streams.consumer import consume_loop
from spindle_core.streams.keys import cancel_marker_key
from spindle_core.tapestry.loader import TapestryStore
from spindle_core.tapestry.models import (
    CompensationConfig,
    RequestConfig,
    StepConfig,
    SuccessCheck,
)

STEP_TYPE = "ReserveInventory"


# ---- helpers ----

def _make_step_config(
    *,
    with_compensation: bool = True,
    manual_review: bool = False,
    comp_success_check: SuccessCheck | None = None,
) -> StepConfig:
    if not with_compensation:
        comp = None
    elif manual_review:
        comp = CompensationConfig(requires_manual_review=True)
    else:
        comp = CompensationConfig(
            requires_manual_review=False,
            request=RequestConfig(url="http://svc/release"),
            success_check=comp_success_check,
        )
    return StepConfig(
        step_type=STEP_TYPE,
        execute=RequestConfig(url="http://svc/reserve"),
        execute_success_check=SuccessCheck(),
        compensation=comp,
    )


def _make_consumer(
    step_config: StepConfig | None = None,
    http_response: HttpResponse | None = None,
    empty_store: bool = False,
) -> tuple[ConnectorConsumer, MagicMock, MagicMock]:
    r = MagicMock()
    r.exists.return_value = 0
    if empty_store:
        store = TapestryStore([])
    else:
        store = TapestryStore([step_config or _make_step_config()])
    http = MagicMock()
    http.request.return_value = (
        http_response
        if http_response is not None
        else HttpResponse(status_code=200, body=b"{}")
    )
    consumer = ConnectorConsumer(
        redis_client=r,
        tapestry=store,
        step_type=STEP_TYPE,
        consumer_name="test-consumer",
        http_client=http,
        sleep=lambda _: None,
        clock=lambda: 0.0,
    )
    return consumer, r, http


def _result_fields(r: MagicMock) -> dict[str, str]:
    """Extract the fields dict from the most recent r.xadd() call."""
    return r.xadd.call_args.args[1]


DISPATCH_STEP = {
    "type": "DispatchStep",
    "saga_id": "saga-1",
    "step_id": "reserve",
    "step_type": STEP_TYPE,
    "idempotency_key": "saga-1:reserve:execute",
}

DISPATCH_COMP = {
    "type": "DispatchCompensation",
    "saga_id": "saga-1",
    "step_id": "reserve",
    "step_type": STEP_TYPE,
    "idempotency_key": "saga-1:reserve:compensate",
}


# ================================================================
# DispatchStep — execute path
# ================================================================

def test_step_success_publishes_step_succeeded():
    consumer, r, _ = _make_consumer()
    consumer.handle_once("msg-1", DISPATCH_STEP)
    assert _result_fields(r)["type"] == "StepSucceeded"


def test_step_success_carries_correct_saga_and_step_ids():
    consumer, r, _ = _make_consumer()
    consumer.handle_once("msg-1", DISPATCH_STEP)
    fields = _result_fields(r)
    assert fields["saga_id"] == "saga-1"
    assert fields["step_id"] == "reserve"


def test_step_failure_on_http_500_publishes_step_failed():
    consumer, r, _ = _make_consumer(
        http_response=HttpResponse(status_code=500, body=b"server error")
    )
    consumer.handle_once("msg-1", DISPATCH_STEP)
    assert _result_fields(r)["type"] == "StepFailed"


def test_step_failure_includes_reason():
    consumer, r, _ = _make_consumer(
        http_response=HttpResponse(status_code=500, body=b"oops")
    )
    consumer.handle_once("msg-1", DISPATCH_STEP)
    assert "reason" in _result_fields(r)


def test_step_failure_on_http_exception_publishes_step_failed():
    consumer, r, http = _make_consumer()
    http.request.side_effect = OSError("connection refused")
    consumer.handle_once("msg-1", DISPATCH_STEP)
    assert _result_fields(r)["type"] == "StepFailed"


def test_no_tapestry_config_publishes_step_failed():
    consumer, r, _ = _make_consumer(empty_store=True)
    consumer.handle_once("msg-1", DISPATCH_STEP)
    assert _result_fields(r)["type"] == "StepFailed"


def test_step_success_with_body_field_check():
    cfg = StepConfig(
        step_type=STEP_TYPE,
        execute=RequestConfig(url="http://svc/reserve"),
        execute_success_check=SuccessCheck(
            body_field="status", body_field_value="reserved"
        ),
    )
    consumer, r, _ = _make_consumer(
        step_config=cfg,
        http_response=HttpResponse(
            status_code=200,
            body=json.dumps({"status": "reserved"}).encode(),
        ),
    )
    consumer.handle_once("msg-1", DISPATCH_STEP)
    assert _result_fields(r)["type"] == "StepSucceeded"


def test_step_failure_when_body_field_check_fails():
    cfg = StepConfig(
        step_type=STEP_TYPE,
        execute=RequestConfig(url="http://svc/reserve"),
        execute_success_check=SuccessCheck(
            body_field="status", body_field_value="reserved"
        ),
    )
    consumer, r, _ = _make_consumer(
        step_config=cfg,
        http_response=HttpResponse(
            status_code=200,
            body=json.dumps({"status": "pending"}).encode(),
        ),
    )
    consumer.handle_once("msg-1", DISPATCH_STEP)
    assert _result_fields(r)["type"] == "StepFailed"


# ================================================================
# DispatchCompensation — compensation path
# ================================================================

def test_compensation_success_publishes_compensation_succeeded():
    consumer, r, _ = _make_consumer()
    consumer.handle_once("msg-1", DISPATCH_COMP)
    assert _result_fields(r)["type"] == "CompensationSucceeded"


def test_compensation_manual_review_publishes_compensation_failed():
    consumer, r, _ = _make_consumer(step_config=_make_step_config(manual_review=True))
    consumer.handle_once("msg-1", DISPATCH_COMP)
    fields = _result_fields(r)
    assert fields["type"] == "CompensationFailed"
    assert "manual review" in fields.get("reason", "")


def test_compensation_no_config_publishes_compensation_failed():
    consumer, r, _ = _make_consumer(
        step_config=_make_step_config(with_compensation=False)
    )
    consumer.handle_once("msg-1", DISPATCH_COMP)
    assert _result_fields(r)["type"] == "CompensationFailed"


def test_compensation_http_exception_publishes_compensation_failed():
    consumer, r, http = _make_consumer()
    http.request.side_effect = OSError("timeout")
    consumer.handle_once("msg-1", DISPATCH_COMP)
    assert _result_fields(r)["type"] == "CompensationFailed"


def test_compensation_bad_status_publishes_compensation_failed():
    consumer, r, _ = _make_consumer(
        http_response=HttpResponse(status_code=503, body=b"unavailable")
    )
    consumer.handle_once("msg-1", DISPATCH_COMP)
    assert _result_fields(r)["type"] == "CompensationFailed"


def test_compensation_uses_comp_success_check_when_provided():
    """If comp.success_check is set, it overrides execute_success_check."""
    comp_check = SuccessCheck(body_field="comp_ok", body_field_value="yes")
    cfg = _make_step_config(comp_success_check=comp_check)
    consumer, r, _ = _make_consumer(
        step_config=cfg,
        http_response=HttpResponse(
            status_code=200,
            body=json.dumps({"comp_ok": "yes"}).encode(),
        ),
    )
    consumer.handle_once("msg-1", DISPATCH_COMP)
    assert _result_fields(r)["type"] == "CompensationSucceeded"


def test_no_tapestry_config_for_compensation_publishes_failed():
    consumer, r, _ = _make_consumer(empty_store=True)
    consumer.handle_once("msg-1", DISPATCH_COMP)
    assert _result_fields(r)["type"] == "CompensationFailed"


# ================================================================
# Unknown message type
# ================================================================

def test_unknown_message_type_does_not_publish_and_does_not_raise():
    consumer, r, _ = _make_consumer()
    consumer.handle_once("msg-1", {"type": "UnknownThing", "saga_id": "x", "step_id": "y"})
    r.xadd.assert_not_called()


# ================================================================
# Results stream key
# ================================================================

def test_result_published_to_correct_stream_key():
    consumer, r, _ = _make_consumer()
    consumer.handle_once("msg-1", DISPATCH_STEP)
    r.xadd.assert_called_once_with(RESULTS_STREAM_KEY, ANY)


# ================================================================
# Outcome tracking
# ================================================================

def test_outcome_tracker_records_success_on_step_success():
    consumer, r, _ = _make_consumer()
    consumer.handle_once("msg-1", DISPATCH_STEP)
    snap = consumer._tracker.snapshot(STEP_TYPE)
    assert snap.success_count == 1
    assert snap.failure_count == 0


def test_outcome_tracker_records_failure_on_step_failure():
    consumer, r, _ = _make_consumer(
        http_response=HttpResponse(status_code=500, body=b"err")
    )
    consumer.handle_once("msg-1", DISPATCH_STEP)
    snap = consumer._tracker.snapshot(STEP_TYPE)
    assert snap.failure_count == 1
    assert snap.success_count == 0


def test_outcome_tracker_accumulates_across_messages():
    consumer, r, http = _make_consumer()
    # 2 successes
    consumer.handle_once("msg-1", DISPATCH_STEP)
    consumer.handle_once("msg-2", DISPATCH_STEP)
    # 1 failure
    http.request.return_value = HttpResponse(500, b"err")
    consumer.handle_once("msg-3", DISPATCH_STEP)
    snap = consumer._tracker.snapshot(STEP_TYPE)
    assert snap.success_count == 2
    assert snap.failure_count == 1


# ================================================================
# Cancel marker handling
# ================================================================

def test_step_cancelled_before_attempt_1_skips_http_and_result_and_logs_warning(
    caplog: pytest.LogCaptureFixture,
):
    consumer, r, http = _make_consumer()
    r.exists.return_value = 1

    with caplog.at_level(logging.WARNING, logger="spindle_core.connectors.consumer"):
        consumer.handle_once("msg-1", DISPATCH_STEP)

    r.exists.assert_called_once_with(cancel_marker_key("saga-1", "reserve"))
    http.request.assert_not_called()
    r.xadd.assert_not_called()
    assert consumer._tracker.snapshot(STEP_TYPE).total == 0
    assert any(
        rec.levelno == logging.WARNING
        and "saga-1" in rec.getMessage()
        and "reserve" in rec.getMessage()
        for rec in caplog.records
    )


def test_step_cancelled_before_attempt_1_with_missing_config_skips_result(
    caplog: pytest.LogCaptureFixture,
):
    consumer, r, http = _make_consumer(empty_store=True)
    r.exists.return_value = 1

    with caplog.at_level(logging.WARNING, logger="spindle_core.connectors.consumer"):
        consumer.handle_once("msg-1", DISPATCH_STEP)

    r.exists.assert_called_once_with(cancel_marker_key("saga-1", "reserve"))
    http.request.assert_not_called()
    r.xadd.assert_not_called()
    assert consumer._tracker.snapshot(STEP_TYPE).total == 0
    assert any(rec.levelno == logging.WARNING for rec in caplog.records)


def test_step_cancelled_before_retry_attempt_2_stops_without_result(
    caplog: pytest.LogCaptureFixture,
):
    consumer, r, http = _make_consumer(
        http_response=HttpResponse(status_code=503, body=b"temporary")
    )
    r.exists.side_effect = [0, 1]

    with caplog.at_level(logging.WARNING, logger="spindle_core.connectors.consumer"):
        consumer.handle_once("msg-1", DISPATCH_STEP)

    expected_key = cancel_marker_key("saga-1", "reserve")
    assert r.exists.call_args_list == [call(expected_key), call(expected_key)]
    assert http.request.call_count == 1
    r.xadd.assert_not_called()
    assert consumer._tracker.snapshot(STEP_TYPE).total == 0
    assert any(
        rec.levelno == logging.WARNING
        and "skipping cancelled step" in rec.getMessage()
        and "attempt=2" in rec.getMessage()
        for rec in caplog.records
    )


def test_step_cancelled_before_retry_attempt_3_stops_without_result(
    caplog: pytest.LogCaptureFixture,
):
    consumer, r, http = _make_consumer(
        http_response=HttpResponse(status_code=503, body=b"temporary")
    )
    r.exists.side_effect = [0, 0, 1]

    with caplog.at_level(logging.WARNING, logger="spindle_core.connectors.consumer"):
        consumer.handle_once("msg-1", DISPATCH_STEP)

    expected_key = cancel_marker_key("saga-1", "reserve")
    assert r.exists.call_args_list == [call(expected_key)] * 3
    assert http.request.call_count == 2
    r.xadd.assert_not_called()
    assert consumer._tracker.snapshot(STEP_TYPE).total == 0
    assert any(
        rec.levelno == logging.WARNING
        and "skipping cancelled step" in rec.getMessage()
        and "attempt=3" in rec.getMessage()
        for rec in caplog.records
    )


def test_step_cancel_check_redis_error_on_attempt_1_propagates():
    consumer, r, http = _make_consumer()
    r.exists.side_effect = redis.ConnectionError("redis down")

    with pytest.raises(redis.ConnectionError):
        consumer.handle_once("msg-1", DISPATCH_STEP)

    http.request.assert_not_called()
    r.xadd.assert_not_called()
    assert consumer._tracker.snapshot(STEP_TYPE).total == 0


def test_step_cancel_check_redis_error_on_retry_attempt_2_propagates():
    consumer, r, http = _make_consumer(
        http_response=HttpResponse(status_code=503, body=b"temporary")
    )
    r.exists.side_effect = [0, redis.ConnectionError("redis down")]

    with pytest.raises(redis.ConnectionError):
        consumer.handle_once("msg-1", DISPATCH_STEP)

    assert http.request.call_count == 1
    r.xadd.assert_not_called()
    assert consumer._tracker.snapshot(STEP_TYPE).total == 0


def test_consume_loop_acks_cancelled_step_without_http_or_result():
    consumer, r, http = _make_consumer()
    r.exists.return_value = 1
    stop = threading.Event()
    stream = f"{WORK_STREAM_PREFIX}{STEP_TYPE}"

    def _xreadgroup(*args, **kwargs):
        stop.set()
        return [(stream, [("1-0", DISPATCH_STEP)])]

    r.xreadgroup.side_effect = _xreadgroup
    r.xpending_range.return_value = []

    consume_loop(
        r,
        "test-consumer",
        consumer._handle_message,
        stream=stream,
        group=WORK_GROUP_NAME,
        stop=stop,
        dead_letter_stream=f"spindle:dead:work:{STEP_TYPE}",
    )

    http.request.assert_not_called()
    r.xadd.assert_not_called()
    r.xack.assert_called_once_with(stream, WORK_GROUP_NAME, "1-0")


def test_consume_loop_leaves_pending_when_cancel_check_raises_redis_error():
    consumer, r, http = _make_consumer()
    r.exists.side_effect = redis.ConnectionError("redis down")
    stop = threading.Event()
    stream = f"{WORK_STREAM_PREFIX}{STEP_TYPE}"

    def _xreadgroup(*args, **kwargs):
        stop.set()
        return [(stream, [("1-0", DISPATCH_STEP)])]

    r.xreadgroup.side_effect = _xreadgroup
    r.xpending_range.return_value = []

    consume_loop(
        r,
        "test-consumer",
        consumer._handle_message,
        stream=stream,
        group=WORK_GROUP_NAME,
        stop=stop,
        dead_letter_stream=f"spindle:dead:work:{STEP_TYPE}",
    )

    http.request.assert_not_called()
    r.xadd.assert_not_called()
    r.xack.assert_not_called()


def test_compensation_never_checks_cancel_marker_even_across_retries():
    consumer, r, http = _make_consumer()
    r.exists.return_value = 1
    http.request.side_effect = [
        HttpResponse(status_code=503, body=b"temporary"),
        HttpResponse(status_code=200, body=b"{}"),
    ]

    consumer.handle_once("msg-1", DISPATCH_COMP)

    r.exists.assert_not_called()
    assert http.request.call_count == 2
    assert _result_fields(r)["type"] == "CompensationSucceeded"
