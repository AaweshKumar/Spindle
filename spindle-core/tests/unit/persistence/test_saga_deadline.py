"""Unit tests for STEP_TIMEOUT_SECONDS, deadline_at SQL, find_expired, and construction sites."""

from __future__ import annotations

import asyncio
from datetime import timedelta
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from pydantic import SecretStr, ValidationError
from sqlalchemy.dialects.postgresql import dialect as pg_dialect

from spindle_core.config import Settings
from spindle_core.engine import DispatchStep, SagaState, SagaStatus, StepState, StepStatus
from spindle_core.persistence.models import SagaModel
from spindle_core.persistence.repositories import PgSagaRepository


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


def _make_session(rows=None):
    mock_session = MagicMock()
    mock_session.execute.return_value.all.return_value = rows or []
    mock_result = MagicMock()
    mock_result.rowcount = 1
    mock_session.execute.return_value.rowcount = 1
    mock_session.begin.return_value.__enter__ = MagicMock(return_value=None)
    mock_session.begin.return_value.__exit__ = MagicMock(return_value=False)
    factory = MagicMock()
    factory.return_value.__enter__.return_value = mock_session
    factory.return_value.__exit__ = MagicMock(return_value=False)
    return factory, mock_session


def test_step_timeout_setting_default_and_validation() -> None:
    assert _settings().STEP_TIMEOUT_SECONDS == 900
    assert _settings(STEP_TIMEOUT_SECONDS=120).STEP_TIMEOUT_SECONDS == 120
    assert _settings(STEP_TIMEOUT_SECONDS=0.5).STEP_TIMEOUT_SECONDS == 0.5

    for bad in (0, -1, -0.1, float("inf"), float("-inf"), float("nan")):
        with pytest.raises(ValidationError):
            _settings(STEP_TIMEOUT_SECONDS=bad)


@pytest.mark.parametrize("bad", [0, -1, -0.5, float("inf"), float("nan"), True, False])
def test_repository_rejects_invalid_timeout(bad) -> None:
    with pytest.raises(ValueError, match="step_timeout_seconds"):
        PgSagaRepository(MagicMock(), step_timeout_seconds=bad)


def test_save_insert_sets_and_clears_deadline() -> None:
    factory, mock_session = _make_session()
    repo = PgSagaRepository(factory, step_timeout_seconds=45)
    state = SagaState("s1", SagaStatus.RUNNING, (StepState("a", "T", StepStatus.DISPATCHED),))
    cmd = DispatchStep("s1", "a", "T", "s1:a:execute")

    repo.save("s1", state, [cmd], expected_version=0)
    added_with_cmd = mock_session.add.call_args_list[0].args[0]
    assert isinstance(added_with_cmd, SagaModel)
    compiled = added_with_cmd.deadline_at.compile(dialect=pg_dialect())
    assert "now() +" in str(compiled)
    assert timedelta(seconds=45) in compiled.params.values()

    mock_session.add.reset_mock()
    repo.save("s1", state, [], expected_version=0)
    added_no_cmd = mock_session.add.call_args_list[0].args[0]
    assert added_no_cmd.deadline_at is None


def test_save_update_sets_and_clears_deadline() -> None:
    factory, mock_session = _make_session()
    repo = PgSagaRepository(factory, step_timeout_seconds=30)
    state = SagaState("s1", SagaStatus.RUNNING, (StepState("a", "T", StepStatus.DISPATCHED),))
    cmd = DispatchStep("s1", "a", "T", "s1:a:execute")

    repo.save("s1", state, [cmd], expected_version=1)
    compiled_set = mock_session.execute.call_args.args[0].compile(dialect=pg_dialect())
    assert "deadline_at=(now() +" in str(compiled_set)
    assert timedelta(seconds=30) in compiled_set.params.values()

    repo.save("s1", state, [], expected_version=2)
    compiled_clear = mock_session.execute.call_args.args[0].compile(dialect=pg_dialect())
    assert "deadline_at=" in str(compiled_clear)
    assert compiled_clear.params["deadline_at"] is None


def test_find_expired_sql_mapping_and_limit_validation() -> None:
    row_state = {
        "saga_id": "s-exp",
        "status": "RUNNING",
        "steps": [{"step_id": "a", "step_type": "T", "status": "DISPATCHED"}],
    }
    factory, mock_session = _make_session(rows=[("s-exp", row_state)])
    repo = PgSagaRepository(factory, step_timeout_seconds=900)

    result = repo.find_expired(limit=5)
    assert result == [
        (
            "s-exp",
            SagaState("s-exp", SagaStatus.RUNNING, (StepState("a", "T", StepStatus.DISPATCHED),)),
        )
    ]

    compiled = mock_session.execute.call_args.args[0].compile(dialect=pg_dialect())
    sql = str(compiled)
    assert "SELECT sagas.saga_id, sagas.state" in sql
    assert "sagas.deadline_at IS NOT NULL" in sql
    assert "sagas.deadline_at <= now()" in sql
    assert "ORDER BY sagas.deadline_at ASC, sagas.saga_id ASC" in sql
    assert "LIMIT" in sql
    assert 5 in compiled.params.values()

    mock_session.execute.reset_mock()
    for bad_limit in (0, 1001, True, False):
        with pytest.raises(ValueError, match="limit"):
            repo.find_expired(limit=bad_limit)
    mock_session.execute.assert_not_called()


def test_deadline_schema_column_and_partial_index() -> None:
    col = SagaModel.__table__.columns["deadline_at"]
    assert col.nullable is True
    assert col.type.timezone is True

    idx = {i.name: i for i in SagaModel.__table__.indexes}["ix_sagas_deadline_at"]
    assert [c.name for c in idx.columns] == ["deadline_at", "saga_id"]
    where = idx.dialect_options.get("postgresql", {}).get("where")
    assert where is not None
    assert "deadline_at IS NOT NULL" in str(where)


def test_all_production_sites_pass_step_timeout_seconds() -> None:
    from spindle_core.api.dependencies import get_saga_repository
    from spindle_core.api.lifespan import make_lifespan
    from spindle_core.results_consumer import main as consumer_main

    settings = _settings(STEP_TIMEOUT_SECONDS=123)

    # 1. api/dependencies.py
    fake_request = MagicMock()
    repo = get_saga_repository(fake_request, settings=settings)
    assert repo._step_timeout == timedelta(seconds=123)

    # 2. api/lifespan.py
    fake_redis = MagicMock()
    fake_redis.xreadgroup.return_value = []

    async def _run_lifespan() -> None:
        with (
            patch("spindle_core.api.lifespan.create_db_engine", return_value=MagicMock()),
            patch("spindle_core.api.lifespan.make_session_factory", return_value=MagicMock()),
            patch("spindle_core.api.lifespan.redis_lib.Redis.from_url", return_value=fake_redis),
            patch("spindle_core.api.lifespan.load_tapestry_store", return_value=MagicMock()),
            patch("spindle_core.api.lifespan.TemplateStore.from_dir", return_value=MagicMock()),
            patch("spindle_core.api.lifespan.PgSagaRepository") as mock_repo_cls,
            patch("spindle_core.api.lifespan.RedisCommandBus", return_value=MagicMock()),
            patch(
                "spindle_core.api.lifespan.OutboxRelay",
                return_value=MagicMock(run_forever=lambda stop: stop.wait()),
            ),
        ):
            async with make_lifespan(settings)(MagicMock()):
                pass
            assert mock_repo_cls.call_args.kwargs["step_timeout_seconds"] == 123

    asyncio.run(_run_lifespan())

    # 3. results_consumer.py
    with (
        patch("spindle_core.results_consumer.get_settings", return_value=settings),
        patch("spindle_core.results_consumer.create_db_engine", return_value=MagicMock()),
        patch("spindle_core.results_consumer.make_session_factory", return_value=MagicMock()),
        patch("spindle_core.results_consumer.PgSagaRepository") as mock_repo_cls,
        patch("spindle_core.results_consumer.Runner", return_value=MagicMock()),
        patch("spindle_core.results_consumer.redis.Redis.from_url", return_value=MagicMock()),
        patch("spindle_core.results_consumer.run"),
        patch("spindle_core.results_consumer.signal.signal"),
    ):
        assert consumer_main() == 0
        assert mock_repo_cls.call_args.kwargs["step_timeout_seconds"] == 123
