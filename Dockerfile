# One image for every Python service (DESIGN §1): `darkwake ingest | track | rendezvous | api`.
# Two stages: the builder has uv and resolves dependencies; the runtime has neither uv, pip,
# nor a compiler, only the finished virtualenv, and runs as an unprivileged user.

# ---------------------------------------------------------------- builder
FROM python:3.12-slim-bookworm AS builder
COPY --from=ghcr.io/astral-sh/uv:0.13.15 /uv /usr/local/bin/uv

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    UV_PROJECT_ENVIRONMENT=/opt/venv

WORKDIR /build

# Dependencies first: this layer is rebuilt only when pyproject.toml or uv.lock change,
# not on every source edit.
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev --no-install-project

# The project itself, installed non-editable so the venv stands alone without /build.
COPY README.md ./
COPY src ./src
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev --no-editable

# ---------------------------------------------------------------- runtime
FROM python:3.12-slim-bookworm AS runtime

# Fixed uid/gid: bind-mounted files and volumes get predictable ownership.
RUN groupadd --system --gid 10001 darkwake \
    && useradd --system --uid 10001 --gid darkwake --no-create-home --shell /usr/sbin/nologin darkwake

COPY --from=builder /opt/venv /opt/venv

ENV PATH="/opt/venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

# Alembic and the API's readiness check both resolve `alembic.ini` and `migrations/` relative
# to the working directory.
WORKDIR /app
COPY alembic.ini ./
COPY migrations ./migrations

USER darkwake
ENTRYPOINT ["darkwake"]
CMD ["--help"]
