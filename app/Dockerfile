# Build context is the repo root (see docker-compose.yml), so the image can
# COPY common/. The base image is pinned by version and digest (in both
# stages) so rebuilds are reproducible; Dependabot proposes digest bumps.

# ---- deps: install the locked, hash-checked dependencies into a venv ----
FROM python:3.15.3-slim-bookworm@sha256:703fe652e2a2e47adbeaad9e7513221004a80f013c7c2e01a5ddccf2854c43cc AS deps
ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1
RUN python -m venv /opt/venv
COPY app/requirements.txt /tmp/requirements.txt
RUN /opt/venv/bin/pip install --require-hashes -r /tmp/requirements.txt

# ---- runtime: venv + source only, running as an unprivileged user ----
FROM python:3.15.3-slim-bookworm@sha256:703fe652e2a2e47adbeaad9e7513221004a80f013c7c2e01a5ddccf2854c43cc
# Streamlit writes small state files under $HOME; the root filesystem is
# read-only at runtime (docker-compose.yml), so point it at the /tmp tmpfs.
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PATH=/opt/venv/bin:$PATH \
    HOME=/tmp \
    STREAMLIT_BROWSER_GATHER_USAGE_STATS=false
RUN useradd --system --uid 10001 --no-create-home --shell /usr/sbin/nologin app
COPY --from=deps /opt/venv /opt/venv
WORKDIR /srv
# Source stays root-owned: the service can read its code but not modify it.
COPY common/ ./common/
COPY app/ui.py ./
USER 10001
EXPOSE 8501
CMD ["streamlit", "run", "ui.py", "--server.port=8501", "--server.address=0.0.0.0", "--server.headless=true"]
