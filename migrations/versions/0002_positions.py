"""positions: accepted fixes, idempotent on (mmsi, ts).

Phase 1 stores every accepted fix. The D5 persistence policy (10 s sampling *after*
detection, plus event anchors, recorded in a ``kind`` column) needs per-vessel state, so
it arrives with the tracker state in Phase 2 as its own migration.

Revision ID: 0002
Revises: 0001
Create Date: 2026-12-15
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0002"
down_revision: str | None = "0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE positions (
            mmsi        integer     NOT NULL,
            ts          timestamptz NOT NULL,
            geom        geography(Point, 4326) NOT NULL,
            sog_kn      real,
            cog_deg     real,
            heading_deg smallint,
            nav_status  smallint    NOT NULL,
            -- Idempotency: a redelivered or re-ingested fix hits this key and is a no-op.
            PRIMARY KEY (mmsi, ts)
        )
        """
    )
    # Spatial queries (bbox, ST_DWithin) on geography.
    op.execute("CREATE INDEX positions_geom_gix ON positions USING GIST (geom)")
    # ts arrives roughly in order, so a BRIN index is tiny and fast for time ranges.
    op.execute("CREATE INDEX positions_ts_brin ON positions USING BRIN (ts)")


def downgrade() -> None:
    op.execute("DROP TABLE positions")
