"""notify_dispatch_schedule

Revision ID: 15746531148c
Revises: 19191cd7d0a1
Create Date: 2026-12-23 21:06:14.271464

"""
from typing import Sequence, Union

from alembic import op


revision: str = '15746531148c'
down_revision: Union[str, Sequence[str], None] = '19191cd7d0a1'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.execute("""
        CREATE FUNCTION notify_dispatch_schedule() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM pg_notify('dispatch', '');
            RETURN NEW;
        END
        $$
    """)
    op.execute("""
        CREATE TRIGGER notify_dispatch_schedule
        AFTER INSERT OR UPDATE OF status, admission_state, lease_until, deadline,
            next_start_at, cancel_requested_at, cancel_delivered_at ON investigations
        FOR EACH ROW WHEN (NEW.status IN ('pending', 'running'))
        EXECUTE FUNCTION notify_dispatch_schedule()
    """)


def downgrade() -> None:
    op.execute("DROP TRIGGER notify_dispatch_schedule ON investigations")
    op.execute("DROP FUNCTION notify_dispatch_schedule()")
