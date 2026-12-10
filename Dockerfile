# pMax Performance Pack, packaged as a Cloud Run Job.
# Two stages: dependencies install before the source is
# copied, so a source edit reuses the dependency layer, and uv with its cache
# stays in the build stage.

# python:3.12-slim
FROM python:3.12-slim@sha256:7a8b475003c4fe15a2cd4e55e5cfc2f3560bdc9333d624f24cdd6d4340fd7a17 AS build

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never

# uv 0.10.4
COPY --from=ghcr.io/astral-sh/uv:0.10.4@sha256:4cac394b6b72846f8a85a7a0e577c6d61d4e17fe2ccee65d9451a8b3c9efb4ac /uv /uvx /bin/

WORKDIR /app

# Locked third-party dependencies only; this layer changes with uv.lock.
COPY pyproject.toml uv.lock README.md LICENSE NOTICE ./
RUN uv sync --locked --no-dev --no-editable --no-install-project

# The pack itself, installed non-editable into the same environment.
COPY src/ src/
RUN uv sync --locked --no-dev --no-editable

# python:3.12-slim, the same pinned base, so the environment's interpreter path holds.
FROM python:3.12-slim@sha256:7a8b475003c4fe15a2cd4e55e5cfc2f3560bdc9333d624f24cdd6d4340fd7a17

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PATH="/app/.venv/bin:$PATH"

RUN useradd --system --uid 10001 --create-home --user-group app \
    && mkdir -p /app \
    && chown app:app /app

WORKDIR /app

COPY --from=build --chown=app:app /app/.venv /app/.venv
COPY --from=build --chown=app:app /app/LICENSE /app/NOTICE /app/

USER app

ENTRYPOINT ["pmax-pack"]
