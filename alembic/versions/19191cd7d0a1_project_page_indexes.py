"""project_page_indexes

Revision ID: 19191cd7d0a1
Revises: c72e61a651db
Create Date: 2026-12-14 01:37:27.220256

"""
from typing import Sequence, Union

from alembic import op


revision: str = '19191cd7d0a1'
down_revision: Union[str, Sequence[str], None] = 'c72e61a651db'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_index(
        "ix_incidents_project_detected", "incidents", ["project_id", "detected_at", "id"]
    )
    op.create_index(
        "ix_investigations_project_created", "investigations", ["project_id", "created_at", "id"]
    )


def downgrade() -> None:
    op.drop_index('ix_investigations_project_created', table_name='investigations')
    op.drop_index('ix_incidents_project_detected', table_name='incidents')
