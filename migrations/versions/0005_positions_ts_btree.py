"""btree on positions(ts): the map asks "what is the newest fix?" on every poll.

The BRIN index answers time *ranges* but cannot answer ``max(ts)``; without a btree that is a
sequential scan of the whole table, every 2 s, per open browser tab.

Revision ID: 0005
Revises: 0004
Create Date: 2026-12-15
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0005"
down_revision: str | None = "0004"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute("CREATE INDEX positions_ts_btree ON positions (ts DESC)")


def downgrade() -> None:
    op.execute("DROP INDEX positions_ts_btree")
