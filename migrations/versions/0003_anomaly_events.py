"""anomaly_events: one row per anomaly, idempotent on a deterministic ``event_key``.

Revision ID: 0003
Revises: 0002
Create Date: 2026-12-15
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0003"
down_revision: str | None = "0002"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute("CREATE TYPE anomaly_type AS ENUM ('DARK_GAP', 'TELEPORT', 'RENDEZVOUS')")
    op.execute("CREATE TYPE anomaly_status AS ENUM ('OPEN', 'CLOSED')")
    op.execute(
        """
        CREATE TABLE anomaly_events (
            -- uuid5(namespace, event_key): the same anomaly always gets the same id.
            id               uuid PRIMARY KEY,
            -- Idempotency key, derived from data only (type, MMSI(s), event-time start).
            event_key        text UNIQUE NOT NULL,
            type             anomaly_type   NOT NULL,
            status           anomaly_status NOT NULL,
            mmsi             integer NOT NULL,
            other_mmsi       integer,
            start_ts         timestamptz NOT NULL,
            end_ts           timestamptz,
            geom             geography(Geometry, 4326) NOT NULL,
            h3_cell          text,
            score            real NOT NULL CHECK (score BETWEEN 0 AND 1),
            details          jsonb NOT NULL,
            detector_version text NOT NULL,
            updated_at       timestamptz NOT NULL DEFAULT now(),
            CHECK (status = 'OPEN' OR end_ts IS NOT NULL),
            CHECK ((type = 'RENDEZVOUS') = (other_mmsi IS NOT NULL)),
            CHECK (other_mmsi IS NULL OR mmsi < other_mmsi)
        )
        """
    )
    op.execute("CREATE INDEX anomaly_events_geom_gix ON anomaly_events USING GIST (geom)")
    op.execute("CREATE INDEX anomaly_events_type_start ON anomaly_events (type, start_ts DESC)")
    # Keyset pagination for GET /events is on (start_ts, id).
    op.execute("CREATE INDEX anomaly_events_start_id ON anomaly_events (start_ts DESC, id DESC)")


def downgrade() -> None:
    op.execute("DROP TABLE anomaly_events")
    op.execute("DROP TYPE anomaly_status")
    op.execute("DROP TYPE anomaly_type")
