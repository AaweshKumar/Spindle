"""Integration test for Alembic migration 005 (sagas.deadline_at)."""

from __future__ import annotations

import os
import uuid
import psycopg2
import pytest
from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory


def _get_pg_env() -> dict[str, str]:
    return {
        "user": os.environ.get("POSTGRES_USER", "spindle"),
        "password": os.environ.get("POSTGRES_PASSWORD", "change-me"),
        "host": os.environ.get("POSTGRES_HOST", "127.0.0.1"),
        "port": os.environ.get("POSTGRES_PORT", "5433"),
        "maint_db": os.environ.get("POSTGRES_DB", "spindle"),
    }


pytestmark = pytest.mark.e2e


def test_migration_005_deadline_column_and_round_trip() -> None:
    env = _get_pg_env()
    maint_url = (
        f"postgresql://{env['user']}:{env['password']}@{env['host']}:{env['port']}/{env['maint_db']}"
    )

    try:
        conn = psycopg2.connect(maint_url, connect_timeout=3)
        conn.autocommit = True
    except Exception as exc:
        pytest.skip(f"Postgres server not reachable on {env['host']}:{env['port']}: {exc}")

    scratch_name = f"scratch_mig005_{uuid.uuid4().hex[:8]}"
    cur = conn.cursor()
    cur.execute(f"CREATE DATABASE {scratch_name};")
    conn.close()

    scratch_sa_url = (
        f"postgresql+psycopg2://{env['user']}:{env['password']}@{env['host']}:{env['port']}/{scratch_name}"
    )
    old_db_url = os.environ.get("DATABASE_URL")
    os.environ["DATABASE_URL"] = scratch_sa_url

    cfg = Config("alembic.ini")
    cfg.set_main_option("script_location", "migrations")
    cfg.config_file_name = None
    script = ScriptDirectory.from_config(cfg)
    assert script.get_current_head() == "005"

    try:
        # 1. Upgrade to 004 and insert a legacy row with no deadline_at column.
        command.upgrade(cfg, "004")
        pg_conn = psycopg2.connect(
            f"postgresql://{env['user']}:{env['password']}@{env['host']}:{env['port']}/{scratch_name}"
        )
        pg_conn.autocommit = True
        c = pg_conn.cursor()
        c.execute(
            """
            INSERT INTO sagas (saga_id, state, version, status)
            VALUES ('legacy-005', '{"saga_id": "legacy-005", "status": "RUNNING", "steps": []}'::jsonb, 1, 'RUNNING');
            """
        )

        # 2. Upgrade to head (005).
        command.upgrade(cfg, "head")

        # 3. Verify legacy row is NULL (no backfill).
        c.execute("SELECT deadline_at IS NULL FROM sagas WHERE saga_id = 'legacy-005';")
        assert c.fetchone() == (True,)

        # 4. Verify column type and nullability.
        c.execute(
            """
            SELECT data_type, is_nullable
            FROM information_schema.columns
            WHERE table_name = 'sagas' AND column_name = 'deadline_at';
            """
        )
        assert c.fetchone() == ("timestamp with time zone", "YES")

        # 5. Verify partial index where deadline_at IS NOT NULL.
        c.execute(
            """
            SELECT indexdef
            FROM pg_indexes
            WHERE tablename = 'sagas' AND indexname = 'ix_sagas_deadline_at';
            """
        )
        row = c.fetchone()
        assert row is not None
        assert "WHERE (deadline_at IS NOT NULL)" in row[0]

        pg_conn.close()

        # 6. Downgrade to 004 removes column and index while preserving rows.
        command.downgrade(cfg, "004")
        pg_conn = psycopg2.connect(
            f"postgresql://{env['user']}:{env['password']}@{env['host']}:{env['port']}/{scratch_name}"
        )
        pg_conn.autocommit = True
        c = pg_conn.cursor()
        c.execute(
            """
            SELECT count(*)
            FROM information_schema.columns
            WHERE table_name = 'sagas' AND column_name = 'deadline_at';
            """
        )
        assert c.fetchone() == (0,)
        c.execute("SELECT to_regclass('ix_sagas_deadline_at');")
        assert c.fetchone() == (None,)
        c.execute("SELECT saga_id, status FROM sagas WHERE saga_id = 'legacy-005';")
        assert c.fetchone() == ("legacy-005", "RUNNING")
        pg_conn.close()

        # 7. Re-upgrade to head (005).
        command.upgrade(cfg, "head")
    finally:
        if old_db_url is not None:
            os.environ["DATABASE_URL"] = old_db_url
        else:
            os.environ.pop("DATABASE_URL", None)

        try:
            cleanup_conn = psycopg2.connect(maint_url, connect_timeout=3)
            cleanup_conn.autocommit = True
            c_cur = cleanup_conn.cursor()
            c_cur.execute(
                f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                f"WHERE datname = '{scratch_name}' AND pid <> pg_backend_pid();"
            )
            c_cur.execute(f"DROP DATABASE IF EXISTS {scratch_name};")
            cleanup_conn.close()
        except Exception:
            pass
