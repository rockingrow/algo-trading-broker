FROM python:3.13-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Install uv
ENV UV_COMPILE_BYTECODE=1
ENV UV_LINK_MODE=copy
RUN curl -LsSf https://astral.sh/uv/install.sh | sh
ENV PATH="/root/.local/bin:${PATH}"

# Dependency files first (layer cache). `--locked` below fails the build when
# uv.lock is stale, rather than relocking inside the image.
COPY pyproject.toml uv.lock ./

# Install only the dependencies (project is not a package — see [tool.uv]).
RUN uv sync --no-dev --locked

# Application source
COPY README.md ./
COPY app/ app/

# Same reasoning as the broker image: the venv interpreter is the container's
# main process, with no `uv run` wrapper holding ~30 MB and relaying signals.
ENV PATH="/app/.venv/bin:${PATH}"

ENTRYPOINT []
CMD ["python", "-m", "app"]
