# The bronze writer: this repository's `lake` package and its locked dependencies.
FROM ghcr.io/astral-sh/uv:0.13.1-python3.13-trixie-slim@sha256:7dd72af08bdef012fdf433082190d2b5133a96b6a43aca0bb71c2aa793e47e20
WORKDIR /app
ENV UV_LINK_MODE=copy UV_COMPILE_BYTECODE=1 PYTHONUNBUFFERED=1
# Dependencies first, in a layer of their own: a code change does not install them again.
COPY pyproject.toml uv.lock .python-version ./
RUN uv sync --locked --no-dev --no-install-project
COPY source ./source
COPY lake ./lake
RUN uv sync --locked --no-dev
USER 1000:1000
# The interpreter directly, not `uv run`: the init that compose.yaml starts as process 1 then passes
# Docker's SIGTERM on to the writer itself.
CMD ["/app/.venv/bin/python", "-m", "lake.bronze.writer"]
