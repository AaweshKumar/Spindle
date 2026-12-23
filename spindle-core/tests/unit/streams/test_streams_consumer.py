"""Unit tests for spindle_core.streams.consumer (_reclaim_pending and consume_loop)."""

from __future__ import annotations

import logging
from unittest.mock import MagicMock, call

import pytest
import redis

from spindle_core.streams.consumer import _reclaim_pending, consume_loop


class TestReclaimPendingCharacterization:
    """Characterization tests capturing current _reclaim_pending behavior."""

    def test_idle_entry_is_claimed_handled_and_acked(self):
        r = MagicMock()
        r.xpending_range.return_value = [
            {
                "message_id": "1-0",
                "consumer": "dead-worker",
                "time_since_delivered": 30_000,
                "times_delivered": 1,
            }
        ]
        r.xclaim.return_value = [("1-0", {b"type": b"DispatchStep", b"saga_id": b"s1"})]
        handled: list[tuple[str, dict[str, str]]] = []

        _reclaim_pending(
            r,
            "spindle:work:Pay",
            "spindle-connectors",
            "worker-2",
            lambda mid, fields: handled.append((mid, fields)),
            30_000,
            dead_letter_stream="spindle:dead:work:Pay",
        )

        r.xclaim.assert_called_once_with(
            "spindle:work:Pay",
            "spindle-connectors",
            "worker-2",
            min_idle_time=30_000,
            message_ids=["1-0"],
        )
        assert handled == [("1-0", {"type": "DispatchStep", "saga_id": "s1"})]
        r.xack.assert_called_once_with("spindle:work:Pay", "spindle-connectors", "1-0")

    def test_non_idle_entry_is_skipped(self):
        r = MagicMock()
        r.xpending_range.return_value = [
            {
                "message_id": "2-0",
                "consumer": "live-worker",
                "time_since_delivered": 5_000,
                "times_delivered": 1,
            }
        ]
        handler = MagicMock()

        _reclaim_pending(
            r,
            "spindle:work:Pay",
            "spindle-connectors",
            "worker-2",
            handler,
            30_000,
            dead_letter_stream="spindle:dead:work:Pay",
        )

        r.xclaim.assert_not_called()
        handler.assert_not_called()
        r.xack.assert_not_called()

    def test_handler_exception_leaves_entry_unacked_and_logged(self, caplog):
        r = MagicMock()
        r.xpending_range.return_value = [
            {
                "message_id": "3-0",
                "consumer": "dead-worker",
                "time_since_delivered": 35_000,
                "times_delivered": 1,
            }
        ]
        r.xclaim.return_value = [("3-0", {"saga_id": "s1"})]

        def failing_handler(_mid: str, _fields: dict[str, str]) -> None:
            raise RuntimeError("boom")

        with caplog.at_level(logging.ERROR):
            _reclaim_pending(
                r,
                "spindle:work:Pay",
                "spindle-connectors",
                "worker-2",
                failing_handler,
                30_000,
                dead_letter_stream="spindle:dead:work:Pay",
            )

        r.xack.assert_not_called()
        assert "reclaim failed for 3-0" in caplog.text

    def test_nogroup_returns_quietly(self):
        r = MagicMock()
        r.xpending_range.side_effect = redis.ResponseError(
            "NOGROUP No such key 'spindle:work:Pay' or consumer group"
        )
        handler = MagicMock()

        _reclaim_pending(
            r,
            "spindle:work:Pay",
            "spindle-connectors",
            "worker-2",
            handler,
            30_000,
            dead_letter_stream="spindle:dead:work:Pay",
        )

        r.xclaim.assert_not_called()
        handler.assert_not_called()
        r.xack.assert_not_called()


class TestDeadLetterReclaim:
    """Unit tests for max_deliveries dead-letter behavior."""

    def test_below_max_deliveries_reclaims_normally(self):
        r = MagicMock()
        r.xpending_range.return_value = [
            {
                "message_id": "10-0",
                "consumer": "dead-worker",
                "time_since_delivered": 35_000,
                "times_delivered": 9,
            }
        ]
        r.xclaim.return_value = [("10-0", {"saga_id": "s1"})]
        handled: list[tuple[str, dict[str, str]]] = []

        _reclaim_pending(
            r,
            "spindle:work:Pay",
            "spindle-connectors",
            "worker-2",
            lambda mid, fields: handled.append((mid, fields)),
            30_000,
            dead_letter_stream="spindle:dead:work:Pay",
            max_deliveries=10,
        )

        r.xadd.assert_not_called()
        assert handled == [("10-0", {"saga_id": "s1"})]
        r.xack.assert_called_once_with("spindle:work:Pay", "spindle-connectors", "10-0")

    def test_at_max_deliveries_dead_letters_without_handler(self):
        r = MagicMock()
        r.xpending_range.return_value = [
            {
                "message_id": "11-0",
                "consumer": "dead-worker",
                "time_since_delivered": 35_000,
                "times_delivered": 10,
            }
        ]
        r.xclaim.return_value = [("11-0", {"saga_id": "s1", "step_id": "pay"})]
        handler = MagicMock()

        _reclaim_pending(
            r,
            "spindle:work:Pay",
            "spindle-connectors",
            "worker-2",
            handler,
            30_000,
            dead_letter_stream="spindle:dead:work:Pay",
            max_deliveries=10,
        )

        handler.assert_not_called()
        r.xclaim.assert_called_once_with(
            "spindle:work:Pay",
            "spindle-connectors",
            "worker-2",
            min_idle_time=30_000,
            message_ids=["11-0"],
        )
        r.xadd.assert_called_once()
        r.xack.assert_called_once_with("spindle:work:Pay", "spindle-connectors", "11-0")

    def test_dead_letter_skips_when_xclaim_returns_empty(self):
        r = MagicMock()
        r.xpending_range.return_value = [
            {
                "message_id": "12-0",
                "consumer": "dead-worker",
                "time_since_delivered": 35_000,
                "times_delivered": 10,
            }
        ]
        r.xclaim.return_value = []
        handler = MagicMock()

        _reclaim_pending(
            r,
            "spindle:work:Pay",
            "spindle-connectors",
            "worker-2",
            handler,
            30_000,
            dead_letter_stream="spindle:dead:work:Pay",
            max_deliveries=10,
        )

        handler.assert_not_called()
        r.xadd.assert_not_called()
        r.xack.assert_not_called()

    def test_dead_letter_xadd_failure_leaves_entry_pending_and_unacked(self, caplog):
        r = MagicMock()
        r.xpending_range.return_value = [
            {
                "message_id": "13-0",
                "consumer": "dead-worker",
                "time_since_delivered": 35_000,
                "times_delivered": 10,
            }
        ]
        r.xclaim.return_value = [("13-0", {"secret_payload": "do-not-log"})]
        r.xadd.side_effect = redis.RedisError("OOM command not allowed")
        handler = MagicMock()

        with caplog.at_level(logging.ERROR):
            _reclaim_pending(
                r,
                "spindle:work:Pay",
                "spindle-connectors",
                "worker-2",
                handler,
                30_000,
                dead_letter_stream="spindle:dead:work:Pay",
                max_deliveries=10,
            )

        handler.assert_not_called()
        r.xack.assert_not_called()
        assert "13-0" in caplog.text
        assert "RedisError" in caplog.text
        assert "do-not-log" not in caplog.text

    def test_dead_letter_xack_runs_only_after_xadd_succeeds(self):
        r = MagicMock()
        r.xpending_range.return_value = [
            {
                "message_id": "14-0",
                "consumer": "dead-worker",
                "time_since_delivered": 35_000,
                "times_delivered": 10,
            }
        ]
        r.xclaim.return_value = [("14-0", {"saga_id": "s1"})]
        manager = MagicMock()
        manager.attach_mock(r.xclaim, "xclaim")
        manager.attach_mock(r.xadd, "xadd")
        manager.attach_mock(r.xack, "xack")

        _reclaim_pending(
            r,
            "spindle:work:Pay",
            "spindle-connectors",
            "worker-2",
            MagicMock(),
            30_000,
            dead_letter_stream="spindle:dead:work:Pay",
            max_deliveries=10,
        )

        assert [c[0] for c in manager.mock_calls] == ["xclaim", "xadd", "xack"]
        assert r.pipeline.call_count == 0

    def test_dead_letter_record_metadata_without_payload_reason(self):
        r = MagicMock()
        r.xpending_range.return_value = [
            {
                "message_id": "15-0",
                "consumer": "dead-worker",
                "time_since_delivered": 35_000,
                "times_delivered": 10,
            }
        ]
        r.xclaim.return_value = [(b"15-0", {b"saga_id": b"s1", b"step_id": b"pay"})]

        _reclaim_pending(
            r,
            "spindle:work:Pay",
            "spindle-connectors",
            "worker-2",
            MagicMock(),
            30_000,
            dead_letter_stream="spindle:dead:work:Pay",
            max_deliveries=10,
        )

        stream_arg, fields_arg = r.xadd.call_args.args
        assert stream_arg == "spindle:dead:work:Pay"
        assert fields_arg == {
            "saga_id": "s1",
            "step_id": "pay",
            "reason": "max_deliveries",
            "dl_stream": "spindle:work:Pay",
            "dl_group": "spindle-connectors",
            "dl_entry_id": "15-0",
            "dl_times_delivered": "10",
        }
        assert "original_reason" not in fields_arg

    def test_dead_letter_record_preserves_existing_reason_as_original_reason(self):
        r = MagicMock()
        r.xpending_range.return_value = [
            {
                "message_id": "16-0",
                "consumer": "dead-worker",
                "time_since_delivered": 35_000,
                "times_delivered": 12,
            }
        ]
        r.xclaim.return_value = [
            ("16-0", {"type": "StepFailed", "saga_id": "s1", "reason": "downstream 503"})
        ]

        _reclaim_pending(
            r,
            "spindle:results",
            "spindle-orchestrator",
            "results-2",
            MagicMock(),
            30_000,
            dead_letter_stream="spindle:dead:results",
            max_deliveries=10,
        )

        stream_arg, fields_arg = r.xadd.call_args.args
        assert stream_arg == "spindle:dead:results"
        assert fields_arg == {
            "type": "StepFailed",
            "saga_id": "s1",
            "original_reason": "downstream 503",
            "reason": "max_deliveries",
            "dl_stream": "spindle:results",
            "dl_group": "spindle-orchestrator",
            "dl_entry_id": "16-0",
            "dl_times_delivered": "12",
        }

    @pytest.mark.parametrize("bad_max", [0, -1, True])
    def test_consume_loop_invalid_max_deliveries_raises_value_error(self, bad_max):
        r = MagicMock()
        with pytest.raises(ValueError, match="max_deliveries"):
            consume_loop(
                r,
                "worker-1",
                MagicMock(),
                dead_letter_stream="spindle:dead:test",
                max_deliveries=bad_max,
            )
        r.xgroup_create.assert_not_called()

    def test_consume_loop_empty_dead_letter_stream_raises_value_error(self):
        r = MagicMock()
        with pytest.raises(ValueError, match="dead_letter_stream"):
            consume_loop(
                r,
                "worker-1",
                MagicMock(),
                dead_letter_stream="",
            )
        r.xgroup_create.assert_not_called()

    def test_dead_letter_xclaim_redis_error_leaves_entry_pending(self, caplog):
        r = MagicMock()
        r.xpending_range.return_value = [
            {
                "message_id": "17-0",
                "consumer": "dead-worker",
                "time_since_delivered": 35_000,
                "times_delivered": 10,
            }
        ]
        r.xclaim.side_effect = redis.RedisError("connection lost")
        handler = MagicMock()

        with caplog.at_level(logging.ERROR):
            _reclaim_pending(
                r,
                "spindle:work:Pay",
                "spindle-connectors",
                "worker-2",
                handler,
                30_000,
                dead_letter_stream="spindle:dead:work:Pay",
                max_deliveries=10,
            )

        handler.assert_not_called()
        r.xadd.assert_not_called()
        r.xack.assert_not_called()
        assert "17-0" in caplog.text
        assert "RedisError" in caplog.text

    def test_dead_letter_xack_failure_after_xadd_is_logged_not_raised(self, caplog):
        r = MagicMock()
        r.xpending_range.return_value = [
            {
                "message_id": "18-0",
                "consumer": "dead-worker",
                "time_since_delivered": 35_000,
                "times_delivered": 10,
            }
        ]
        r.xclaim.return_value = [("18-0", {"saga_id": "s1"})]
        r.xack.side_effect = redis.RedisError("xack failed")

        with caplog.at_level(logging.ERROR):
            _reclaim_pending(
                r,
                "spindle:work:Pay",
                "spindle-connectors",
                "worker-2",
                MagicMock(),
                30_000,
                dead_letter_stream="spindle:dead:work:Pay",
                max_deliveries=10,
            )

        r.xadd.assert_called_once()
        assert "18-0" in caplog.text
