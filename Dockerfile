FROM ghcr.io/astral-sh/uv:0.7.9-python3.12-bookworm-slim

WORKDIR /app
# Dependencies first, so that a code change does not download them again.
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev --no-install-project
COPY src src
COPY migrations migrations
RUN uv sync --frozen --no-dev

ENV PATH=/app/.venv/bin:$PATH
USER nobody
ENTRYPOINT ["ledgerline"]
