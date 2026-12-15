"""Enable PostGIS.

The postgis/postgis image already enables it in POSTGRES_DB, but a managed Postgres
(RDS, Cloud SQL, ...) will not. The schema's requirements live in migrations, not in
whatever the container image happens to do at first boot.

Revision ID: 0001
Revises:
Create Date: 2026-12-15
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0001"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute("CREATE EXTENSION IF NOT EXISTS postgis")


def downgrade() -> None:
    op.execute("DROP EXTENSION IF EXISTS postgis")
