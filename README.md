# DarkWake

Deterministic, replayable stream processing over public AIS ship-tracking data. It detects
vessels **going dark**, **position spoofing / teleports**, and **ship-to-ship rendezvous**.

> **Status:** Phase 0 (foundations). Design: [docs/DESIGN.md](docs/DESIGN.md).

## Quickstart (dev)

Requires Docker and [uv](https://docs.astral.sh/uv/).

```bash
uv sync                                   # create .venv with Python 3.12 + all deps (locked)
docker compose up -d --wait postgres redis
uv run alembic upgrade head               # apply migrations
```

## Checks (the same commands CI runs)

```bash
uv run ruff check .            # lint
uv run ruff format --check .   # formatting
uv run mypy                    # strict type-check of src/ and tests/
uv run pytest                  # unit tests (no services needed)
uv run pytest tests/integration   # needs the compose services + migrations
```
