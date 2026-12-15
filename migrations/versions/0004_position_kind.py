"""positions.kind: why each fix was stored (D5, DESIGN §5.1).

Rows written before this migration were stored under the Phase 1/2 rule (every accepted
fix); they are labelled ``SAMPLED``, the closest honest reason. The column has no default
afterwards: a writer must say why it stores a fix.

Revision ID: 0004
Revises: 0003
Create Date: 2026-12-15
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0004"
down_revision: str | None = "0003"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute("CREATE TYPE position_kind AS ENUM ('SAMPLED', 'ANCHOR', 'LATE', 'GLITCH')")
    op.execute("ALTER TABLE positions ADD COLUMN kind position_kind NOT NULL DEFAULT 'SAMPLED'")
    op.execute("ALTER TABLE positions ALTER COLUMN kind DROP DEFAULT")


def downgrade() -> None:
    op.execute("ALTER TABLE positions DROP COLUMN kind")
    op.execute("DROP TYPE position_kind")
