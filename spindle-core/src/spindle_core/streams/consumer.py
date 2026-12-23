import logging
import threading
from collections.abc import Callable

import redis

from .keys import STREAM_KEY

logger = logging.getLogger(__name__)

GROUP_NAME = "spindle-workers"


def ensure_group(r: redis.Redis, stream: str = STREAM_KEY, group: str = GROUP_NAME):
    """Create the consumer group if it doesn't exist yet."""
    try:
        r.xgroup_create(stream, group, id="0", mkstream=True)
    except redis.ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise


def consume_loop(
    r: redis.Redis,
    consumer_name: str,
    handler: Callable[[str, dict[str, str]], None],
    stream: str = STREAM_KEY,
    group: str = GROUP_NAME,
    block_ms: int = 2000,
    batch_size: int = 10,
    claim_idle_ms: int = 30_000,
    stop: threading.Event | None = None,
    *,
    dead_letter_stream: str,
    max_deliveries: int = 10,
):
    """
    Read from stream via XREADGROUP, call handler(message_id, fields) for each,
    then XACK. On startup and periodically, reclaim stuck messages via XPENDING+XCLAIM.

    Entries whose ``times_delivered`` reaches ``max_deliveries`` are claimed,
    copied to ``dead_letter_stream`` with metadata, and XACKed on the source
    stream without invoking ``handler``.

    Returns normally when ``stop`` is set (checked once per block interval).
    When ``stop`` is None the loop runs until the thread is killed (original
    behaviour, preserved for all existing callers).

    handler signature: (message_id: str, fields: dict[str,str]) -> None
    handler must raise on failure so the message is NOT acked.
    """
    if not isinstance(dead_letter_stream, str) or not dead_letter_stream:
        raise ValueError("dead_letter_stream must be a non-empty string")
    if isinstance(max_deliveries, bool) or max_deliveries < 1:
        raise ValueError("max_deliveries must be >= 1")

    ensure_group(r, stream, group)

    claim_counter = 0

    while stop is None or not stop.is_set():
        # every 10 iterations, try to reclaim old pending messages
        claim_counter += 1
        if claim_counter % 10 == 1:
            _reclaim_pending(
                r,
                stream,
                group,
                consumer_name,
                handler,
                claim_idle_ms,
                dead_letter_stream=dead_letter_stream,
                max_deliveries=max_deliveries,
            )

        # read new messages
        entries = r.xreadgroup(
            group, consumer_name, {stream: ">"}, count=batch_size, block=block_ms
        )
        if not entries:
            continue

        for _stream_name, messages in entries:
            for msg_id, fields in messages:
                # fields come as bytes from redis-py; decode
                decoded = {
                    (k.decode() if isinstance(k, bytes) else k):
                    (v.decode() if isinstance(v, bytes) else v)
                    for k, v in fields.items()
                }
                try:
                    handler(msg_id, decoded)
                    r.xack(stream, group, msg_id)
                except Exception:
                    logger.exception("handler failed for %s, will retry on reclaim", msg_id)


def _dead_letter_entry(
    r: redis.Redis,
    stream: str,
    group: str,
    consumer_name: str,
    msg_id: str,
    idle_ms: int,
    times_delivered: int,
    dead_letter_stream: str,
) -> None:
    """Claim an over-delivered entry, write it to dead_letter_stream, then XACK."""
    try:
        claimed = r.xclaim(
            stream,
            group,
            consumer_name,
            min_idle_time=idle_ms,
            message_ids=[msg_id],
        )
    except redis.RedisError as exc:
        logger.error(
            "dead-letter claim failed for id=%s error=%s",
            msg_id,
            type(exc).__name__,
        )
        return

    if not claimed:
        return

    for claimed_id, fields in claimed:
        claimed_id_str = (
            claimed_id.decode() if isinstance(claimed_id, bytes) else claimed_id
        )
        decoded = {
            (k.decode() if isinstance(k, bytes) else k):
            (v.decode() if isinstance(v, bytes) else v)
            for k, v in fields.items()
        }
        dead_fields: dict[str, str] = dict(decoded)
        if "reason" in dead_fields:
            dead_fields["original_reason"] = dead_fields["reason"]
        dead_fields["reason"] = "max_deliveries"
        dead_fields["dl_stream"] = stream
        dead_fields["dl_group"] = group
        dead_fields["dl_entry_id"] = claimed_id_str
        dead_fields["dl_times_delivered"] = str(times_delivered)

        # Sequential XADD then XACK (no MULTI/EXEC pipeline): if XADD fails, skip XACK.
        try:
            r.xadd(dead_letter_stream, dead_fields)
        except redis.RedisError as exc:
            logger.error(
                "dead-letter xadd failed for id=%s stream=%s error=%s",
                claimed_id_str,
                dead_letter_stream,
                type(exc).__name__,
            )
            continue

        logger.warning(
            "dead-lettered id=%s after times_delivered=%s to stream=%s",
            claimed_id_str,
            times_delivered,
            dead_letter_stream,
        )
        try:
            r.xack(stream, group, claimed_id)
        except redis.RedisError as exc:
            logger.error(
                "dead-letter xack failed for id=%s error=%s",
                claimed_id_str,
                type(exc).__name__,
            )


def _reclaim_pending(
    r,
    stream,
    group,
    consumer_name,
    handler,
    idle_ms,
    *,
    dead_letter_stream: str,
    max_deliveries: int = 10,
):
    """XPENDING + XCLAIM: pick up messages other consumers dropped, or dead-letter poison entries."""
    try:
        pending = r.xpending_range(stream, group, "-", "+", count=10)
    except redis.ResponseError as e:
        if "NOGROUP" in str(e):
            return
        logger.error(
            "Unexpected ResponseError in _reclaim_pending on stream %s group %s: %s",
            stream,
            group,
            e,
        )
        return

    for entry in pending:
        msg_id = entry["message_id"]
        if isinstance(msg_id, bytes):
            msg_id = msg_id.decode()
        idle = entry.get("time_since_delivered", 0)
        if idle < idle_ms:
            continue
        times_delivered = entry.get("times_delivered", 1)
        if times_delivered >= max_deliveries:
            _dead_letter_entry(
                r,
                stream,
                group,
                consumer_name,
                msg_id,
                idle_ms,
                times_delivered,
                dead_letter_stream,
            )
            continue
        try:
            claimed = r.xclaim(stream, group, consumer_name, min_idle_time=idle_ms, message_ids=[msg_id])
            for claimed_id, fields in claimed:
                decoded = {
                    (k.decode() if isinstance(k, bytes) else k):
                    (v.decode() if isinstance(v, bytes) else v)
                    for k, v in fields.items()
                }
                handler(claimed_id, decoded)
                r.xack(stream, group, claimed_id)
        except Exception:
            logger.exception("reclaim failed for %s", msg_id)
