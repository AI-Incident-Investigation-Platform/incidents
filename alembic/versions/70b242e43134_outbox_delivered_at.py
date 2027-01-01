"""outbox_delivered_at

Revision ID: 70b242e43134
Revises: 15746531148c
Create Date: 2027-01-01 14:31:03.488529

"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "70b242e43134"
down_revision: str | Sequence[str] | None = "15746531148c"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


_INDEX_STATE = sa.text("""
    SELECT i.indisvalid AND i.indisready AND i.indislive
        AND i.indrelid = 'public.outbox'::regclass
        AND pg_catalog.pg_get_indexdef(i.indexrelid) =
            'CREATE INDEX ix_outbox_delivered_at ON public.outbox USING btree '
            '(delivered_at) WHERE (delivered_at IS NOT NULL)'
    FROM pg_catalog.pg_class c
    LEFT JOIN pg_catalog.pg_index i ON i.indexrelid = c.oid
    WHERE c.oid = pg_catalog.to_regclass('public.ix_outbox_delivered_at')
""")


def upgrade() -> None:
    # На чистой БД начальная миграция может уже создать индекс из metadata.
    connection = op.get_bind()
    existing = connection.execute(_INDEX_STATE).one_or_none()
    if existing is None:
        op.create_index(
            "ix_outbox_delivered_at",
            "outbox",
            ["delivered_at"],
            schema="public",
            postgresql_where=sa.text("delivered_at IS NOT NULL"),
        )
        existing = connection.execute(_INDEX_STATE).one()
    if existing[0] is not True:
        raise RuntimeError("conflicting ix_outbox_delivered_at")


def downgrade() -> None:
    raise NotImplementedError("The index may predate this revision")
