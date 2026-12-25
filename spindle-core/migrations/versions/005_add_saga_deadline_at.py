"""add deadline_at column and partial index to sagas

Revision ID: 005
Revises: 004
Create Date: 2026-12-25
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

revision: str = "005"
down_revision: Union[str, None] = "004"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "sagas",
        sa.Column("deadline_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_index(
        "ix_sagas_deadline_at",
        "sagas",
        ["deadline_at", "saga_id"],
        postgresql_where=sa.text("deadline_at IS NOT NULL"),
    )


def downgrade() -> None:
    op.drop_index("ix_sagas_deadline_at", table_name="sagas")
    op.drop_column("sagas", "deadline_at")
