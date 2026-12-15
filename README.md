# DarkWake

Deterministic, replayable stream processing over public AIS ship-tracking data. It detects
vessels **going dark**, **position spoofing / teleports**, and **ship-to-ship rendezvous**.

> **Status:** Phase 3 (distribution, live feed). Design: [docs/DESIGN.md](docs/DESIGN.md).

## Quickstart (dev)

Requires Docker and [uv](https://docs.astral.sh/uv/).

```bash
uv sync                                   # create .venv with Python 3.12 + all deps (locked)
docker compose up -d --wait postgres redis
uv run alembic upgrade head               # apply migrations
```

## Run the whole stack

```bash
docker compose up -d --build --wait            # postgres, redis, migrate, tracker, rendezvous, api, ui
docker compose run --rm ingestor               # replay tests/fixtures/mini.csv at 100x
# then open http://127.0.0.1:8080 for the live map
curl http://127.0.0.1:8000/vessels/219017081/track
docker compose up -d --scale tracker=3         # more trackers; shards move by lease
```

Replay another file with `REPLAY_FILE=data/replay/x.csv REPLAY_SPEED=max docker compose run --rm ingestor`.

## Data

AIS data © [Danish Maritime Authority](https://www.dma.dk/safety-at-sea/navigational-information/ais-data),
free historical downloads. Raw dumps are never committed; fetch and slice them with:

```bash
uv run python -m darkwake.tools.prepare_dma download 2026-12-10      # → data/raw/ (gitignored)
uv run python -m darkwake.tools.prepare_dma slice --help
```

Source, terms, timezone verification and measured data quirks: [docs/data.md](docs/data.md).
Only the 5k-row test fixture `tests/fixtures/mini.csv` is in the repo.

## Checks (the same commands CI runs)

```bash
uv run ruff check .            # lint
uv run ruff format --check .   # formatting
uv run mypy                    # strict type-check of src/ and tests/
uv run pytest                  # unit tests (no services needed)
uv run pytest tests/integration   # needs the compose services + migrations
```
