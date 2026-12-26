"""Real Postgres + Redis crash-recovery integration tests (windows W1-W6).

Runs against ``scratch_db`` (PostgreSQL) and a non-zero Redis database
(default DB 15, distinct from compose DB 0 in ``docker-compose.yml``) so
running stack containers cannot consume test messages. Only keys created by
these tests are deleted.
"""

from __future__ import annotations

import os
import threading
import time
import uuid
from dataclasses import dataclass
from typing import Any

import pytest
import redis
from sqlalchemy import text

from spindle_core.callspec.retry import CONNECTOR_MAX_DELIVERIES
from spindle_core.connectors.caller import HttpResponse
from spindle_core.connectors.consumer import WORK_GROUP_NAME, ConnectorConsumer
from spindle_core.engine import SagaStatus, StepStatus, start_saga
from spindle_core.orchestrator.ports import OutboxRecord
from spindle_core.orchestrator.publisher import OutboxRelay
from spindle_core.orchestrator.runner import Runner
from spindle_core.persistence.repositories import PgSagaRepository
from spindle_core.streams.consumer import _reclaim_pending, consume_loop, ensure_group
from spindle_core.streams.keys import (
    DEAD_COMMANDS_STREAM_KEY,
    DEAD_RESULTS_STREAM_KEY,
    DEAD_WORK_STREAM_PREFIX,
    RESULTS_GROUP_NAME,
    RESULTS_STREAM_KEY,
    ROUTER_GROUP_NAME,
    STREAM_KEY,
    WORK_STREAM_PREFIX,
)
from spindle_core.streams.producer import RedisCommandBus
from spindle_core.streams.results import make_dead_letter_writer, make_result_handler
from spindle_core.streams.router import CommandRouter
from spindle_core.tapestry.loader import TapestryStore
from spindle_core.tapestry.models import RequestConfig, StepConfig

pytestmark = pytest.mark.e2e

CRASH_REDIS_URL = os.environ.get("SPINDLE_CRASH_REDIS_URL", "redis://127.0.0.1:6379/15")
_IDLE_MS = 50
_IDLE_WAIT_SECONDS = 0.1
_WAIT_TIMEOUT_SECONDS = 5.0


class _SimulatedCrash(BaseException):
    """Process-death stand-in that ``except Exception`` handlers cannot swallow."""


@dataclass(frozen=True)
class _RecordedCall:
    method: str
    url: str
    body: bytes | None
    headers: dict[str, str]


class _RecordingHttpClient:
    """In-memory HttpClient that records requests and simulates an idempotent target."""

    def __init__(self) -> None:
        self.calls: list[_RecordedCall] = []

    def request(
        self,
        method: str,
        url: str,
        *,
        body: bytes | None = None,
        headers: dict[str, str] | None = None,
        timeout: float = 30.0,
    ) -> HttpResponse:
        self.calls.append(
            _RecordedCall(
                method=method,
                url=url,
                body=body,
                headers=dict(headers or {}),
            )
        )
        return HttpResponse(status_code=200, body=b'{"ok": true}')


class _CrashingCommandBus:
    """CommandBus wrapper that crashes before publishing the first command."""

    def __init__(self, inner: RedisCommandBus) -> None:
        self._inner = inner
        self._crashed = False

    def publish(self, command: Any) -> None:
        if not self._crashed:
            self._crashed = True
            raise _SimulatedCrash("W1: crashed before command publish")
        self._inner.publish(command)


class _CrashingOutboxStore:
    """OutboxStore wrapper that crashes before marking the first record sent."""

    def __init__(self, inner: PgSagaRepository) -> None:
        self._inner = inner
        self._crashed = False

    def fetch_unsent(self, limit: int) -> list[OutboxRecord]:
        return self._inner.fetch_unsent(limit)

    def mark_sent(self, record_id: int) -> None:
        if not self._crashed:
            self._crashed = True
            raise _SimulatedCrash("W2: crashed before outbox mark_sent")
        self._inner.mark_sent(record_id)


class _CrashingRedis:
    """Redis client proxy injecting a single BaseException crash on xadd or xack."""

    def __init__(
        self,
        inner: redis.Redis,
        *,
        fail_on_xack_once: tuple[str, str] | None = None,
        fail_on_xadd_once: str | None = None,
    ) -> None:
        self._inner = inner
        self._fail_on_xack_once = fail_on_xack_once
        self._fail_on_xadd_once = fail_on_xadd_once
        self._crashed = False

    def xack(self, name: str, groupname: str, *ids: Any) -> Any:
        if (
            not self._crashed
            and self._fail_on_xack_once is not None
            and (name, groupname) == self._fail_on_xack_once
        ):
            self._crashed = True
            raise _SimulatedCrash(f"crashed before XACK on {name}/{groupname}")
        return self._inner.xack(name, groupname, *ids)

    def xadd(self, name: str, fields: dict[str, Any], *args: Any, **kwargs: Any) -> Any:
        if (
            not self._crashed
            and self._fail_on_xadd_once is not None
            and name == self._fail_on_xadd_once
        ):
            self._crashed = True
            raise _SimulatedCrash(f"crashed before XADD to {name}")
        return self._inner.xadd(name, fields, *args, **kwargs)

    def __getattr__(self, item: str) -> Any:
        return getattr(self._inner, item)


class _KeyTracker:
    """Tracks only Redis keys that did not exist before a test and deletes them on exit."""

    def __init__(self, client: redis.Redis) -> None:
        self._r = client
        self._created: set[str] = set()

    def ensure_absent(self, *keys: str) -> None:
        existing = [k for k in keys if self._r.exists(k)]
        if existing:
            pytest.fail(
                f"isolated Redis DB already contains keys before test: {existing}"
            )

    def mark_created(self, *keys: str) -> None:
        self._created.update(keys)

    def cleanup(self) -> None:
        if self._created:
            self._r.delete(*self._created)


def _redis_db_index(url: str) -> int:
    parsed = redis.connection.parse_url(url)
    return int(parsed.get("db") or 0)


@pytest.fixture(scope="module")
def crash_redis_client():
    db = _redis_db_index(CRASH_REDIS_URL)
    if db == 0:
        pytest.fail(
            f"SPINDLE_CRASH_REDIS_URL must not use Redis DB 0 (used by compose): {CRASH_REDIS_URL}"
        )
    client = redis.Redis.from_url(CRASH_REDIS_URL, decode_responses=True)
    try:
        if not client.ping():
            pytest.skip("live Redis ping returned False")
    except Exception as exc:
        client.close()
        pytest.skip(f"live Redis not reachable at {CRASH_REDIS_URL}: {exc}")
    try:
        yield client
    finally:
        client.close()


@pytest.fixture()
def tracked_redis(crash_redis_client: redis.Redis):
    tracker = _KeyTracker(crash_redis_client)
    tracker.ensure_absent(
        STREAM_KEY,
        RESULTS_STREAM_KEY,
        DEAD_COMMANDS_STREAM_KEY,
        DEAD_RESULTS_STREAM_KEY,
    )
    try:
        yield crash_redis_client, tracker
    finally:
        tracker.cleanup()


def _make_tapestry(*step_types: str) -> TapestryStore:
    configs = [
        StepConfig(
            step_type=st,
            execute=RequestConfig(url=f"http://example.invalid/{st}/execute"),
        )
        for st in step_types
    ]
    return TapestryStore(configs)


def _stream_entries_for_saga(
    r: redis.Redis, stream: str, saga_id: str
) -> list[tuple[str, dict[str, str]]]:
    if not r.exists(stream):
        return []
    return [
        (msg_id, fields)
        for msg_id, fields in r.xrange(stream, "-", "+")
        if fields.get("saga_id") == saga_id
    ]


def _pending(r: redis.Redis, stream: str, group: str) -> list[dict[str, Any]]:
    if not r.exists(stream):
        return []
    try:
        return list(r.xpending_range(stream, group, "-", "+", count=50))
    except redis.ResponseError as exc:
        if "NOGROUP" in str(exc):
            return []
        raise


def _outbox_rows(session_factory, saga_id: str) -> list[tuple[int, dict[str, Any], bool]]:
    with session_factory() as session:
        rows = session.execute(
            text(
                "SELECT id, payload, published FROM outbox "
                "WHERE saga_id = :saga_id ORDER BY id"
            ),
            {"saga_id": saga_id},
        ).all()
    return [(int(row[0]), dict(row[1]), bool(row[2])) for row in rows]


def _saga_meta(session_factory, saga_id: str) -> tuple[int, str, Any]:
    with session_factory() as session:
        row = session.execute(
            text("SELECT version, status, updated_at FROM sagas WHERE saga_id = :saga_id"),
            {"saga_id": saga_id},
        ).one()
    return int(row[0]), str(row[1]), row[2]


def _run_until_crash(
    redis_client: Any,
    *,
    stream: str,
    group: str,
    consumer_name: str,
    handler: Any,
    dead_letter_stream: str,
    max_deliveries: int = 10,
) -> None:
    stop = threading.Event()
    errors: list[BaseException] = []

    def _target() -> None:
        try:
            consume_loop(
                redis_client,
                consumer_name,
                handler,
                stream=stream,
                group=group,
                block_ms=20,
                batch_size=1,
                claim_idle_ms=_IDLE_MS,
                stop=stop,
                dead_letter_stream=dead_letter_stream,
                max_deliveries=max_deliveries,
            )
        except BaseException as exc:
            errors.append(exc)

    thread = threading.Thread(target=_target, daemon=True)
    thread.start()
    thread.join(timeout=_WAIT_TIMEOUT_SECONDS)
    if thread.is_alive():
        stop.set()
        thread.join(timeout=2.0)
        pytest.fail(f"consume_loop on {stream}/{group} did not crash within timeout")
    assert len(errors) == 1, f"expected _SimulatedCrash, got {errors!r}"
    assert isinstance(errors[0], _SimulatedCrash), f"expected _SimulatedCrash, got {errors[0]!r}"


def _drain_stream(
    r: redis.Redis,
    *,
    stream: str,
    group: str,
    consumer_name: str,
    handler: Any,
    dead_letter_stream: str,
    max_deliveries: int = 10,
) -> None:
    ensure_group(r, stream, group)
    stop = threading.Event()
    errors: list[BaseException] = []

    def _target() -> None:
        try:
            consume_loop(
                r,
                consumer_name,
                handler,
                stream=stream,
                group=group,
                block_ms=20,
                batch_size=10,
                claim_idle_ms=_IDLE_MS,
                stop=stop,
                dead_letter_stream=dead_letter_stream,
                max_deliveries=max_deliveries,
            )
        except BaseException as exc:
            errors.append(exc)

    thread = threading.Thread(target=_target, daemon=True)
    thread.start()
    try:
        deadline = time.monotonic() + _WAIT_TIMEOUT_SECONDS
        while time.monotonic() < deadline:
            if errors:
                break
            stream_info = r.xinfo_stream(stream)
            groups = r.xinfo_groups(stream)
            grp = next((g for g in groups if g.get("name") == group), None)
            if (
                grp is not None
                and grp.get("pending", 0) == 0
                and grp.get("lag") == 0
                and grp.get("last-delivered-id") == stream_info.get("last-generated-id")
            ):
                return
            time.sleep(0.02)
        pytest.fail(f"timed out draining stream={stream} group={group}")
    finally:
        stop.set()
        thread.join(timeout=2.0)
        assert not thread.is_alive(), f"drain thread still alive for {stream}/{group}"
        if errors:
            raise errors[0]


def _setup_single_step(
    scratch_db, tracked_redis: tuple[redis.Redis, _KeyTracker], label: str
) -> dict[str, Any]:
    r, tracker = tracked_redis
    suffix = uuid.uuid4().hex[:8]
    saga_id = f"crash-{label}-{suffix}"
    step_type = f"Crash{label.upper()}_{suffix}"
    work_stream = f"{WORK_STREAM_PREFIX}{step_type}"
    dead_work_stream = f"{DEAD_WORK_STREAM_PREFIX}{step_type}"
    tracker.ensure_absent(work_stream, dead_work_stream)

    repo = PgSagaRepository(scratch_db)
    runner = Runner(repo)
    tapestry = _make_tapestry(step_type)
    http_client = _RecordingHttpClient()
    state, cmds = start_saga(saga_id, [("s1", step_type)])
    runner.start(state, cmds)

    return {
        "r": r,
        "tracker": tracker,
        "saga_id": saga_id,
        "step_type": step_type,
        "work_stream": work_stream,
        "dead_work_stream": dead_work_stream,
        "repo": repo,
        "runner": runner,
        "tapestry": tapestry,
        "http": http_client,
        "idem_key": f"{saga_id}:s1:execute",
    }


def _assert_no_dead_letters(
    r: redis.Redis, saga_id: str, *dead_work_streams: str
) -> None:
    for stream in (DEAD_COMMANDS_STREAM_KEY, DEAD_RESULTS_STREAM_KEY, *dead_work_streams):
        assert _stream_entries_for_saga(r, stream, saga_id) == [], f"unexpected dead letter in {stream}"


def test_w1_relay_crash_before_publish(scratch_db, tracked_redis) -> None:
    ctx = _setup_single_step(scratch_db, tracked_redis, "w1")
    r, tracker, saga_id = ctx["r"], ctx["tracker"], ctx["saga_id"]
    repo, runner = ctx["repo"], ctx["runner"]
    work_stream, dead_work_stream = ctx["work_stream"], ctx["dead_work_stream"]
    step_type, tapestry, http_client = ctx["step_type"], ctx["tapestry"], ctx["http"]

    real_bus = RedisCommandBus(r)
    crashing_relay = OutboxRelay(repo, _CrashingCommandBus(real_bus))
    with pytest.raises(_SimulatedCrash):
        crashing_relay.relay_once()

    # Incomplete state before recovery: DB committed, outbox unsent, nothing published.
    loaded = repo.load(saga_id)
    assert loaded is not None and loaded.version == 1
    assert loaded.state.status == SagaStatus.RUNNING
    assert loaded.state.steps[0].status == StepStatus.DISPATCHED
    outbox_before = _outbox_rows(scratch_db, saga_id)
    assert len(outbox_before) == 1 and outbox_before[0][2] is False
    assert _stream_entries_for_saga(r, STREAM_KEY, saga_id) == []

    # Recovery via real OutboxRelay.
    tracker.mark_created(
        STREAM_KEY,
        work_stream,
        RESULTS_STREAM_KEY,
        DEAD_COMMANDS_STREAM_KEY,
        DEAD_RESULTS_STREAM_KEY,
        dead_work_stream,
    )
    assert OutboxRelay(repo, real_bus).relay_once() == 1
    outbox_after_relay = _outbox_rows(scratch_db, saga_id)
    assert len(outbox_after_relay) == 1 and outbox_after_relay[0][2] is True
    assert len(_stream_entries_for_saga(r, STREAM_KEY, saga_id)) == 1

    # Complete downstream pipeline.
    router = CommandRouter(r, tapestry, "router-w1")
    _drain_stream(
        r,
        stream=STREAM_KEY,
        group=ROUTER_GROUP_NAME,
        consumer_name="router-w1",
        handler=router.route_once,
        dead_letter_stream=DEAD_COMMANDS_STREAM_KEY,
    )
    connector = ConnectorConsumer(r, tapestry, step_type, "worker-w1", http_client=http_client)
    _drain_stream(
        r,
        stream=work_stream,
        group=WORK_GROUP_NAME,
        consumer_name="worker-w1",
        handler=connector.handle_once,
        dead_letter_stream=dead_work_stream,
        max_deliveries=CONNECTOR_MAX_DELIVERIES,
    )
    result_handler = make_result_handler(runner, dead_letter=make_dead_letter_writer(r))
    _drain_stream(
        r,
        stream=RESULTS_STREAM_KEY,
        group=RESULTS_GROUP_NAME,
        consumer_name="results-w1",
        handler=result_handler,
        dead_letter_stream=DEAD_RESULTS_STREAM_KEY,
    )

    final = repo.load(saga_id)
    assert final is not None and final.version == 2
    assert final.state.status == SagaStatus.COMPLETED
    assert final.state.steps[0].status == StepStatus.SUCCEEDED
    outbox_final = _outbox_rows(scratch_db, saga_id)
    assert len(outbox_final) == 1 and outbox_final[0][2] is True
    assert len(http_client.calls) == 1
    assert _pending(r, STREAM_KEY, ROUTER_GROUP_NAME) == []
    assert _pending(r, work_stream, WORK_GROUP_NAME) == []
    assert _pending(r, RESULTS_STREAM_KEY, RESULTS_GROUP_NAME) == []
    _assert_no_dead_letters(r, saga_id, dead_work_stream)


def test_w2_relay_crash_after_publish_before_mark_sent(scratch_db, tracked_redis) -> None:
    ctx = _setup_single_step(scratch_db, tracked_redis, "w2")
    r, tracker, saga_id = ctx["r"], ctx["tracker"], ctx["saga_id"]
    repo, runner = ctx["repo"], ctx["runner"]
    work_stream, dead_work_stream = ctx["work_stream"], ctx["dead_work_stream"]
    step_type, tapestry, http_client = ctx["step_type"], ctx["tapestry"], ctx["http"]

    real_bus = RedisCommandBus(r)
    tracker.mark_created(
        STREAM_KEY,
        work_stream,
        RESULTS_STREAM_KEY,
        DEAD_COMMANDS_STREAM_KEY,
        DEAD_RESULTS_STREAM_KEY,
        dead_work_stream,
    )
    crashing_relay = OutboxRelay(_CrashingOutboxStore(repo), real_bus)
    with pytest.raises(_SimulatedCrash):
        crashing_relay.relay_once()

    # Incomplete state before recovery: command published, outbox still unsent.
    loaded = repo.load(saga_id)
    assert loaded is not None and loaded.version == 1
    assert loaded.state.status == SagaStatus.RUNNING
    outbox_before = _outbox_rows(scratch_db, saga_id)
    assert len(outbox_before) == 1 and outbox_before[0][2] is False
    assert len(_stream_entries_for_saga(r, STREAM_KEY, saga_id)) == 1

    # Recovery via real OutboxRelay publishes a duplicate command and marks sent.
    assert OutboxRelay(repo, real_bus).relay_once() == 1
    cmds_after = _stream_entries_for_saga(r, STREAM_KEY, saga_id)
    assert len(cmds_after) == 2
    assert cmds_after[0][1]["idempotency_key"] == cmds_after[1][1]["idempotency_key"] == ctx["idem_key"]
    outbox_after = _outbox_rows(scratch_db, saga_id)
    assert len(outbox_after) == 1 and outbox_after[0][2] is True

    # Drain duplicate commands through router, connector, and results consumer.
    router = CommandRouter(r, tapestry, "router-w2")
    _drain_stream(
        r,
        stream=STREAM_KEY,
        group=ROUTER_GROUP_NAME,
        consumer_name="router-w2",
        handler=router.route_once,
        dead_letter_stream=DEAD_COMMANDS_STREAM_KEY,
    )
    connector = ConnectorConsumer(r, tapestry, step_type, "worker-w2", http_client=http_client)
    _drain_stream(
        r,
        stream=work_stream,
        group=WORK_GROUP_NAME,
        consumer_name="worker-w2",
        handler=connector.handle_once,
        dead_letter_stream=dead_work_stream,
        max_deliveries=CONNECTOR_MAX_DELIVERIES,
    )
    assert len(http_client.calls) == 2
    assert [c.headers["Idempotency-Key"] for c in http_client.calls] == [ctx["idem_key"], ctx["idem_key"]]
    assert len(_stream_entries_for_saga(r, RESULTS_STREAM_KEY, saga_id)) == 2

    result_handler = make_result_handler(runner, dead_letter=make_dead_letter_writer(r))
    _drain_stream(
        r,
        stream=RESULTS_STREAM_KEY,
        group=RESULTS_GROUP_NAME,
        consumer_name="results-w2",
        handler=result_handler,
        dead_letter_stream=DEAD_RESULTS_STREAM_KEY,
    )

    # Duplicate result produced no second state transition (version stayed 2).
    final = repo.load(saga_id)
    assert final is not None and final.version == 2
    assert final.state.status == SagaStatus.COMPLETED
    assert final.state.steps[0].status == StepStatus.SUCCEEDED
    outbox_final = _outbox_rows(scratch_db, saga_id)
    assert len(outbox_final) == 1 and outbox_final[0][2] is True
    assert _pending(r, STREAM_KEY, ROUTER_GROUP_NAME) == []
    assert _pending(r, work_stream, WORK_GROUP_NAME) == []
    assert _pending(r, RESULTS_STREAM_KEY, RESULTS_GROUP_NAME) == []
    _assert_no_dead_letters(r, saga_id, dead_work_stream)


def test_w3_router_crash_after_dispatch_before_xack(scratch_db, tracked_redis) -> None:
    ctx = _setup_single_step(scratch_db, tracked_redis, "w3")
    r, tracker, saga_id = ctx["r"], ctx["tracker"], ctx["saga_id"]
    repo, runner = ctx["repo"], ctx["runner"]
    work_stream, dead_work_stream = ctx["work_stream"], ctx["dead_work_stream"]
    step_type, tapestry, http_client = ctx["step_type"], ctx["tapestry"], ctx["http"]

    tracker.mark_created(
        STREAM_KEY,
        work_stream,
        RESULTS_STREAM_KEY,
        DEAD_COMMANDS_STREAM_KEY,
        DEAD_RESULTS_STREAM_KEY,
        dead_work_stream,
    )
    assert OutboxRelay(repo, RedisCommandBus(r)).relay_once() == 1
    ensure_group(r, STREAM_KEY, ROUTER_GROUP_NAME)

    router = CommandRouter(r, tapestry, "router-w3-1")
    crashing_r = _CrashingRedis(r, fail_on_xack_once=(STREAM_KEY, ROUTER_GROUP_NAME))
    _run_until_crash(
        crashing_r,
        stream=STREAM_KEY,
        group=ROUTER_GROUP_NAME,
        consumer_name="router-w3-1",
        handler=router.route_once,
        dead_letter_stream=DEAD_COMMANDS_STREAM_KEY,
    )

    # Incomplete state before recovery: work dispatched, command still pending.
    loaded = repo.load(saga_id)
    assert loaded is not None and loaded.version == 1
    assert loaded.state.status == SagaStatus.RUNNING
    outbox_before = _outbox_rows(scratch_db, saga_id)
    assert len(outbox_before) == 1 and outbox_before[0][2] is True
    assert len(_stream_entries_for_saga(r, work_stream, saga_id)) == 1
    pending_before = _pending(r, STREAM_KEY, ROUTER_GROUP_NAME)
    assert len(pending_before) == 1
    assert pending_before[0]["consumer"] == "router-w3-1"
    assert int(pending_before[0]["times_delivered"]) == 1

    # Recovery via real _reclaim_pending with short idle time.
    time.sleep(_IDLE_WAIT_SECONDS)
    recovered_router = CommandRouter(r, tapestry, "router-w3-2")
    _reclaim_pending(
        r,
        STREAM_KEY,
        ROUTER_GROUP_NAME,
        "router-w3-2",
        recovered_router.route_once,
        _IDLE_MS,
        dead_letter_stream=DEAD_COMMANDS_STREAM_KEY,
    )
    assert _pending(r, STREAM_KEY, ROUTER_GROUP_NAME) == []
    dispatched_after = _stream_entries_for_saga(r, work_stream, saga_id)
    assert len(dispatched_after) == 2
    assert (
        dispatched_after[0][1]["idempotency_key"]
        == dispatched_after[1][1]["idempotency_key"]
        == ctx["idem_key"]
    )

    # Complete connector and results consumer for both work messages.
    connector = ConnectorConsumer(r, tapestry, step_type, "worker-w3", http_client=http_client)
    _drain_stream(
        r,
        stream=work_stream,
        group=WORK_GROUP_NAME,
        consumer_name="worker-w3",
        handler=connector.handle_once,
        dead_letter_stream=dead_work_stream,
        max_deliveries=CONNECTOR_MAX_DELIVERIES,
    )
    assert len(http_client.calls) == 2
    assert [c.headers["Idempotency-Key"] for c in http_client.calls] == [ctx["idem_key"], ctx["idem_key"]]
    assert len(_stream_entries_for_saga(r, RESULTS_STREAM_KEY, saga_id)) == 2

    result_handler = make_result_handler(runner, dead_letter=make_dead_letter_writer(r))
    _drain_stream(
        r,
        stream=RESULTS_STREAM_KEY,
        group=RESULTS_GROUP_NAME,
        consumer_name="results-w3",
        handler=result_handler,
        dead_letter_stream=DEAD_RESULTS_STREAM_KEY,
    )

    final = repo.load(saga_id)
    assert final is not None and final.version == 2
    assert final.state.status == SagaStatus.COMPLETED
    assert final.state.steps[0].status == StepStatus.SUCCEEDED
    outbox_final = _outbox_rows(scratch_db, saga_id)
    assert len(outbox_final) == 1 and outbox_final[0][2] is True
    assert _pending(r, STREAM_KEY, ROUTER_GROUP_NAME) == []
    assert _pending(r, work_stream, WORK_GROUP_NAME) == []
    assert _pending(r, RESULTS_STREAM_KEY, RESULTS_GROUP_NAME) == []
    _assert_no_dead_letters(r, saga_id, dead_work_stream)


def test_w4_connector_crash_after_http_before_publish_result(scratch_db, tracked_redis) -> None:
    ctx = _setup_single_step(scratch_db, tracked_redis, "w4")
    r, tracker, saga_id = ctx["r"], ctx["tracker"], ctx["saga_id"]
    repo, runner = ctx["repo"], ctx["runner"]
    work_stream, dead_work_stream = ctx["work_stream"], ctx["dead_work_stream"]
    step_type, tapestry, http_client = ctx["step_type"], ctx["tapestry"], ctx["http"]

    tracker.mark_created(
        STREAM_KEY,
        work_stream,
        RESULTS_STREAM_KEY,
        DEAD_COMMANDS_STREAM_KEY,
        DEAD_RESULTS_STREAM_KEY,
        dead_work_stream,
    )
    assert OutboxRelay(repo, RedisCommandBus(r)).relay_once() == 1
    router = CommandRouter(r, tapestry, "router-w4")
    _drain_stream(
        r,
        stream=STREAM_KEY,
        group=ROUTER_GROUP_NAME,
        consumer_name="router-w4",
        handler=router.route_once,
        dead_letter_stream=DEAD_COMMANDS_STREAM_KEY,
    )
    ensure_group(r, work_stream, WORK_GROUP_NAME)

    crashing_r = _CrashingRedis(r, fail_on_xadd_once=RESULTS_STREAM_KEY)
    connector = ConnectorConsumer(
        crashing_r, tapestry, step_type, "worker-w4-1", http_client=http_client
    )
    _run_until_crash(
        r,
        stream=work_stream,
        group=WORK_GROUP_NAME,
        consumer_name="worker-w4-1",
        handler=connector.handle_once,
        dead_letter_stream=dead_work_stream,
        max_deliveries=CONNECTOR_MAX_DELIVERIES,
    )

    # Incomplete state before recovery: HTTP succeeded, no result published, work pending.
    loaded = repo.load(saga_id)
    assert loaded is not None and loaded.version == 1
    assert loaded.state.status == SagaStatus.RUNNING
    outbox_before = _outbox_rows(scratch_db, saga_id)
    assert len(outbox_before) == 1 and outbox_before[0][2] is True
    assert len(http_client.calls) == 1
    assert http_client.calls[0].headers["Idempotency-Key"] == ctx["idem_key"]
    assert _stream_entries_for_saga(r, RESULTS_STREAM_KEY, saga_id) == []
    pending_before = _pending(r, work_stream, WORK_GROUP_NAME)
    assert len(pending_before) == 1
    assert pending_before[0]["consumer"] == "worker-w4-1"
    assert int(pending_before[0]["times_delivered"]) == 1

    # Recovery via real _reclaim_pending: retries HTTP with the same Idempotency-Key.
    time.sleep(_IDLE_WAIT_SECONDS)
    recovered_connector = ConnectorConsumer(
        r, tapestry, step_type, "worker-w4-2", http_client=http_client
    )
    _reclaim_pending(
        r,
        work_stream,
        WORK_GROUP_NAME,
        "worker-w4-2",
        recovered_connector.handle_once,
        _IDLE_MS,
        dead_letter_stream=dead_work_stream,
        max_deliveries=CONNECTOR_MAX_DELIVERIES,
    )

    assert len(http_client.calls) == 2
    assert (
        http_client.calls[0].headers["Idempotency-Key"]
        == http_client.calls[1].headers["Idempotency-Key"]
        == ctx["idem_key"]
    )
    assert _pending(r, work_stream, WORK_GROUP_NAME) == []
    results_after = _stream_entries_for_saga(r, RESULTS_STREAM_KEY, saga_id)
    assert len(results_after) == 1
    assert results_after[0][1]["type"] == "StepSucceeded"

    result_handler = make_result_handler(runner, dead_letter=make_dead_letter_writer(r))
    _drain_stream(
        r,
        stream=RESULTS_STREAM_KEY,
        group=RESULTS_GROUP_NAME,
        consumer_name="results-w4",
        handler=result_handler,
        dead_letter_stream=DEAD_RESULTS_STREAM_KEY,
    )

    final = repo.load(saga_id)
    assert final is not None and final.version == 2
    assert final.state.status == SagaStatus.COMPLETED
    assert final.state.steps[0].status == StepStatus.SUCCEEDED
    outbox_final = _outbox_rows(scratch_db, saga_id)
    assert len(outbox_final) == 1 and outbox_final[0][2] is True
    assert _pending(r, STREAM_KEY, ROUTER_GROUP_NAME) == []
    assert _pending(r, work_stream, WORK_GROUP_NAME) == []
    assert _pending(r, RESULTS_STREAM_KEY, RESULTS_GROUP_NAME) == []
    _assert_no_dead_letters(r, saga_id, dead_work_stream)


def test_w5_connector_crash_after_publish_result_before_xack(scratch_db, tracked_redis) -> None:
    ctx = _setup_single_step(scratch_db, tracked_redis, "w5")
    r, tracker, saga_id = ctx["r"], ctx["tracker"], ctx["saga_id"]
    repo, runner = ctx["repo"], ctx["runner"]
    work_stream, dead_work_stream = ctx["work_stream"], ctx["dead_work_stream"]
    step_type, tapestry, http_client = ctx["step_type"], ctx["tapestry"], ctx["http"]

    tracker.mark_created(
        STREAM_KEY,
        work_stream,
        RESULTS_STREAM_KEY,
        DEAD_COMMANDS_STREAM_KEY,
        DEAD_RESULTS_STREAM_KEY,
        dead_work_stream,
    )
    assert OutboxRelay(repo, RedisCommandBus(r)).relay_once() == 1
    router = CommandRouter(r, tapestry, "router-w5")
    _drain_stream(
        r,
        stream=STREAM_KEY,
        group=ROUTER_GROUP_NAME,
        consumer_name="router-w5",
        handler=router.route_once,
        dead_letter_stream=DEAD_COMMANDS_STREAM_KEY,
    )
    ensure_group(r, work_stream, WORK_GROUP_NAME)

    connector = ConnectorConsumer(
        r, tapestry, step_type, "worker-w5-1", http_client=http_client
    )
    crashing_r = _CrashingRedis(r, fail_on_xack_once=(work_stream, WORK_GROUP_NAME))
    _run_until_crash(
        crashing_r,
        stream=work_stream,
        group=WORK_GROUP_NAME,
        consumer_name="worker-w5-1",
        handler=connector.handle_once,
        dead_letter_stream=dead_work_stream,
        max_deliveries=CONNECTOR_MAX_DELIVERIES,
    )

    # Incomplete state before recovery: result published, work still pending.
    loaded = repo.load(saga_id)
    assert loaded is not None and loaded.version == 1
    assert loaded.state.status == SagaStatus.RUNNING
    outbox_before = _outbox_rows(scratch_db, saga_id)
    assert len(outbox_before) == 1 and outbox_before[0][2] is True
    assert len(http_client.calls) == 1
    assert len(_stream_entries_for_saga(r, RESULTS_STREAM_KEY, saga_id)) == 1
    pending_before = _pending(r, work_stream, WORK_GROUP_NAME)
    assert len(pending_before) == 1
    assert pending_before[0]["consumer"] == "worker-w5-1"
    assert int(pending_before[0]["times_delivered"]) == 1

    # Recovery via real _reclaim_pending publishes a duplicate StepSucceeded.
    time.sleep(_IDLE_WAIT_SECONDS)
    recovered_connector = ConnectorConsumer(
        r, tapestry, step_type, "worker-w5-2", http_client=http_client
    )
    _reclaim_pending(
        r,
        work_stream,
        WORK_GROUP_NAME,
        "worker-w5-2",
        recovered_connector.handle_once,
        _IDLE_MS,
        dead_letter_stream=dead_work_stream,
        max_deliveries=CONNECTOR_MAX_DELIVERIES,
    )
    assert _pending(r, work_stream, WORK_GROUP_NAME) == []
    assert len(http_client.calls) == 2
    assert [c.headers["Idempotency-Key"] for c in http_client.calls] == [ctx["idem_key"], ctx["idem_key"]]
    results_after = _stream_entries_for_saga(r, RESULTS_STREAM_KEY, saga_id)
    assert len(results_after) == 2
    assert [fields["type"] for _, fields in results_after] == ["StepSucceeded", "StepSucceeded"]

    result_handler = make_result_handler(runner, dead_letter=make_dead_letter_writer(r))
    _drain_stream(
        r,
        stream=RESULTS_STREAM_KEY,
        group=RESULTS_GROUP_NAME,
        consumer_name="results-w5",
        handler=result_handler,
        dead_letter_stream=DEAD_RESULTS_STREAM_KEY,
    )

    # Duplicate StepSucceeded caused no second state transition (version stayed 2).
    final = repo.load(saga_id)
    assert final is not None and final.version == 2
    assert final.state.status == SagaStatus.COMPLETED
    assert final.state.steps[0].status == StepStatus.SUCCEEDED
    outbox_final = _outbox_rows(scratch_db, saga_id)
    assert len(outbox_final) == 1 and outbox_final[0][2] is True
    assert _pending(r, STREAM_KEY, ROUTER_GROUP_NAME) == []
    assert _pending(r, work_stream, WORK_GROUP_NAME) == []
    assert _pending(r, RESULTS_STREAM_KEY, RESULTS_GROUP_NAME) == []
    _assert_no_dead_letters(r, saga_id, dead_work_stream)


def test_w6_results_consumer_crash_after_save_before_xack(scratch_db, tracked_redis) -> None:
    r, tracker = tracked_redis
    suffix = uuid.uuid4().hex[:8]
    saga_id = f"crash-w6-{suffix}"
    step_type_1 = f"CrashW6A_{suffix}"
    step_type_2 = f"CrashW6B_{suffix}"
    work_stream_1 = f"{WORK_STREAM_PREFIX}{step_type_1}"
    work_stream_2 = f"{WORK_STREAM_PREFIX}{step_type_2}"
    dead_work_1 = f"{DEAD_WORK_STREAM_PREFIX}{step_type_1}"
    dead_work_2 = f"{DEAD_WORK_STREAM_PREFIX}{step_type_2}"
    tracker.ensure_absent(work_stream_1, work_stream_2, dead_work_1, dead_work_2)

    repo = PgSagaRepository(scratch_db)
    runner = Runner(repo)
    tapestry = _make_tapestry(step_type_1, step_type_2)
    http_client = _RecordingHttpClient()
    state, cmds = start_saga(saga_id, [("s1", step_type_1), ("s2", step_type_2)])
    runner.start(state, cmds)

    # Advance step 1 through relay, router, and connector so StepSucceeded(s1) is waiting.
    tracker.mark_created(
        STREAM_KEY,
        work_stream_1,
        work_stream_2,
        RESULTS_STREAM_KEY,
        DEAD_COMMANDS_STREAM_KEY,
        DEAD_RESULTS_STREAM_KEY,
        dead_work_1,
        dead_work_2,
    )
    assert OutboxRelay(repo, RedisCommandBus(r)).relay_once() == 1
    router = CommandRouter(r, tapestry, "router-w6")
    _drain_stream(
        r,
        stream=STREAM_KEY,
        group=ROUTER_GROUP_NAME,
        consumer_name="router-w6",
        handler=router.route_once,
        dead_letter_stream=DEAD_COMMANDS_STREAM_KEY,
    )
    connector_1 = ConnectorConsumer(r, tapestry, step_type_1, "worker-w6-1", http_client=http_client)
    _drain_stream(
        r,
        stream=work_stream_1,
        group=WORK_GROUP_NAME,
        consumer_name="worker-w6-1",
        handler=connector_1.handle_once,
        dead_letter_stream=dead_work_1,
        max_deliveries=CONNECTOR_MAX_DELIVERIES,
    )
    ensure_group(r, RESULTS_STREAM_KEY, RESULTS_GROUP_NAME)

    # Crash results consumer immediately after Runner commits s1=SUCCEEDED / s2=DISPATCHED.
    result_handler = make_result_handler(runner, dead_letter=make_dead_letter_writer(r))
    crashing_r = _CrashingRedis(r, fail_on_xack_once=(RESULTS_STREAM_KEY, RESULTS_GROUP_NAME))
    _run_until_crash(
        crashing_r,
        stream=RESULTS_STREAM_KEY,
        group=RESULTS_GROUP_NAME,
        consumer_name="results-w6-1",
        handler=result_handler,
        dead_letter_stream=DEAD_RESULTS_STREAM_KEY,
    )

    # Incomplete state before recovery: state + step-2 outbox saved, result still pending.
    mid = repo.load(saga_id)
    assert mid is not None and mid.version == 2
    assert mid.state.status == SagaStatus.RUNNING
    assert mid.state.steps[0].status == StepStatus.SUCCEEDED
    assert mid.state.steps[1].status == StepStatus.DISPATCHED
    version_before, status_before, updated_at_before = _saga_meta(scratch_db, saga_id)
    assert (version_before, status_before) == (2, "RUNNING")
    outbox_before = _outbox_rows(scratch_db, saga_id)
    assert len(outbox_before) == 2
    assert [row[2] for row in outbox_before] == [True, False]
    pending_before = _pending(r, RESULTS_STREAM_KEY, RESULTS_GROUP_NAME)
    assert len(pending_before) == 1
    assert pending_before[0]["consumer"] == "results-w6-1"
    assert int(pending_before[0]["times_delivered"]) == 1

    # Recovery via real _reclaim_pending: duplicate StepSucceeded(s1) is a no-op.
    time.sleep(_IDLE_WAIT_SECONDS)
    _reclaim_pending(
        r,
        RESULTS_STREAM_KEY,
        RESULTS_GROUP_NAME,
        "results-w6-2",
        result_handler,
        _IDLE_MS,
        dead_letter_stream=DEAD_RESULTS_STREAM_KEY,
    )
    assert _pending(r, RESULTS_STREAM_KEY, RESULTS_GROUP_NAME) == []
    version_after_reclaim, status_after_reclaim, updated_at_after_reclaim = _saga_meta(
        scratch_db, saga_id
    )
    assert (version_after_reclaim, status_after_reclaim) == (2, "RUNNING")
    assert updated_at_after_reclaim == updated_at_before
    outbox_after_reclaim = _outbox_rows(scratch_db, saga_id)
    assert outbox_after_reclaim == outbox_before
    _assert_no_dead_letters(r, saga_id, dead_work_1, dead_work_2)

    # Complete step 2 cleanly to verify final saga state, outbox, and pending entries.
    assert OutboxRelay(repo, RedisCommandBus(r)).relay_once() == 1
    _drain_stream(
        r,
        stream=STREAM_KEY,
        group=ROUTER_GROUP_NAME,
        consumer_name="router-w6",
        handler=router.route_once,
        dead_letter_stream=DEAD_COMMANDS_STREAM_KEY,
    )
    connector_2 = ConnectorConsumer(r, tapestry, step_type_2, "worker-w6-2", http_client=http_client)
    _drain_stream(
        r,
        stream=work_stream_2,
        group=WORK_GROUP_NAME,
        consumer_name="worker-w6-2",
        handler=connector_2.handle_once,
        dead_letter_stream=dead_work_2,
        max_deliveries=CONNECTOR_MAX_DELIVERIES,
    )
    _drain_stream(
        r,
        stream=RESULTS_STREAM_KEY,
        group=RESULTS_GROUP_NAME,
        consumer_name="results-w6-2",
        handler=result_handler,
        dead_letter_stream=DEAD_RESULTS_STREAM_KEY,
    )

    final = repo.load(saga_id)
    assert final is not None and final.version == 3
    assert final.state.status == SagaStatus.COMPLETED
    assert final.state.steps[0].status == StepStatus.SUCCEEDED
    assert final.state.steps[1].status == StepStatus.SUCCEEDED
    outbox_final = _outbox_rows(scratch_db, saga_id)
    assert len(outbox_final) == 2
    assert [row[2] for row in outbox_final] == [True, True]
    assert _pending(r, STREAM_KEY, ROUTER_GROUP_NAME) == []
    assert _pending(r, work_stream_1, WORK_GROUP_NAME) == []
    assert _pending(r, work_stream_2, WORK_GROUP_NAME) == []
    assert _pending(r, RESULTS_STREAM_KEY, RESULTS_GROUP_NAME) == []
    _assert_no_dead_letters(r, saga_id, dead_work_1, dead_work_2)
