"""Live Redis integration tests for repeated-delivery dead-lettering."""

from __future__ import annotations

import os
import threading
import time
import uuid

import pytest
import redis

from spindle_core.streams.consumer import _reclaim_pending, consume_loop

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


def test_reclaim_dead_letters_after_max_deliveries(redis_client: redis.Redis):
    suffix = uuid.uuid4().hex[:12]
    src_stream = f"test:dl:src:{suffix}"
    dead_stream = f"test:dl:dead:{suffix}"
    group = f"test-dl-group-{suffix}"
    max_deliveries = 3
    idle_ms = 100

    try:
        redis_client.xgroup_create(src_stream, group, id="0", mkstream=True)
        msg_id = redis_client.xadd(
            src_stream,
            {"type": "StepFailed", "saga_id": "saga-1", "reason": "upstream boom"},
        )

        # Initial delivery to consumer-A, never acked.
        delivered = redis_client.xreadgroup(group, "consumer-A", {src_stream: ">"}, count=1)
        assert len(delivered) == 1
        observed_counts: list[int] = []

        def _snap_count() -> int | None:
            pending = redis_client.xpending_range(src_stream, group, "-", "+", count=10)
            if not pending:
                return None
            return int(pending[0]["times_delivered"])

        observed_counts.append(_snap_count())  # expected 1

        handler_calls: list[str] = []

        def _failing_handler(mid: str, _fields: dict[str, str]) -> None:
            handler_calls.append(mid)
            raise RuntimeError("poison message")

        # Drive reclaim until dead-lettered (should take 2 handler reclaims + 1 dead-letter pass).
        for _ in range(6):
            time.sleep(0.15)
            _reclaim_pending(
                redis_client,
                src_stream,
                group,
                "consumer-B",
                _failing_handler,
                idle_ms,
                dead_letter_stream=dead_stream,
                max_deliveries=max_deliveries,
            )
            cnt = _snap_count()
            if cnt is not None:
                observed_counts.append(cnt)
            else:
                break

        print(f"observed times_delivered sequence: {observed_counts}")
        assert observed_counts == [1, 2, 3]
        assert len(handler_calls) == 2  # 2 reclaim attempts; 3rd reclaim dead-lettered without calling handler
        assert redis_client.xpending_range(src_stream, group, "-", "+", count=10) == []

        dead_entries = redis_client.xrange(dead_stream, "-", "+")
        assert len(dead_entries) == 1
        _dl_id, dl_fields = dead_entries[0]
        assert dl_fields == {
            "type": "StepFailed",
            "saga_id": "saga-1",
            "original_reason": "upstream boom",
            "reason": "max_deliveries",
            "dl_stream": src_stream,
            "dl_group": group,
            "dl_entry_id": msg_id,
            "dl_times_delivered": "3",
        }
    finally:
        redis_client.delete(src_stream, dead_stream)


def test_consume_loop_dead_letters_always_raising_handler(redis_client: redis.Redis):
    suffix = uuid.uuid4().hex[:12]
    src_stream = f"test:dl:loop-src:{suffix}"
    dead_stream = f"test:dl:loop-dead:{suffix}"
    group = f"test-dl-loop-group-{suffix}"
    max_deliveries = 3

    try:
        redis_client.xgroup_create(src_stream, group, id="0", mkstream=True)
        msg_id = redis_client.xadd(src_stream, {"saga_id": "saga-loop", "step_id": "step-1"})

        handler_calls: list[str] = []
        stop = threading.Event()

        def _always_raises(mid: str, _fields: dict[str, str]) -> None:
            handler_calls.append(mid)
            raise RuntimeError("always fails")

        t = threading.Thread(
            target=consume_loop,
            kwargs=dict(
                r=redis_client,
                consumer_name="consumer-loop-1",
                handler=_always_raises,
                stream=src_stream,
                group=group,
                block_ms=20,
                batch_size=1,
                claim_idle_ms=50,
                stop=stop,
                dead_letter_stream=dead_stream,
                max_deliveries=max_deliveries,
            ),
            daemon=True,
        )
        t.start()
        try:
            deadline = time.monotonic() + 5.0
            dead_entries = []
            while time.monotonic() < deadline:
                dead_entries = redis_client.xrange(dead_stream, "-", "+")
                if dead_entries:
                    break
                time.sleep(0.05)
        finally:
            stop.set()
            t.join(timeout=2.0)

        assert not t.is_alive()
        assert len(dead_entries) == 1
        _dl_id, dl_fields = dead_entries[0]
        assert dl_fields["reason"] == "max_deliveries"
        assert dl_fields["dl_entry_id"] == msg_id
        assert dl_fields["dl_times_delivered"] == str(max_deliveries)
        assert len(handler_calls) == max_deliveries
        assert redis_client.xpending_range(src_stream, group, "-", "+", count=10) == []
    finally:
        redis_client.delete(src_stream, dead_stream)
