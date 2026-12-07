# Bumping Python: also change .python-version and requires-python in pyproject.toml
ARG PYTHON_VERSION=3.14
ARG UV_VERSION=0.12.18

# GitHub Container Registry
FROM ghcr.io/astral-sh/uv:${UV_VERSION} AS uv

#Docker Hub Registry is assumed
FROM python:${PYTHON_VERSION}-slim

COPY --from=uv /uv /usr/local/bin/uv

WORKDIR /app
# UV_COMPILE_BYTECODE makes the image a bit larger but compiled to .pyc instead of letting cloud run job cold start doing this
# UV_LINK_MODE=copy makes uv really copies packages files in .venv/ instead of producing links
# PYTHONUNBUFFERED=1 affects runtime with showing immediately logs without buffering
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy PYTHONUNBUFFERED=1

COPY pyproject.toml uv.lock .python-version ./
# uv sync builds the virtual environment at /app/.venv/ with python packages defined in the uv.lock file
# --frozen means uv must use uv.lock even if pyproject.toml has changed
# --no-dev avoids to install dev dependencies => smaller surface attack
# --no-install-project only installs dependencies; we copy source later so it would fail otherwise
RUN uv sync --frozen --no-dev --no-install-project

COPY src ./src
COPY main_extract.py ./

# Cloud Run Job entry point; configuration comes from environment variables
# --no-sync avoids uv to sync = install dev dependencies and the project with network connection
CMD ["uv", "run", "--no-sync", "python", "main_extract.py"]
