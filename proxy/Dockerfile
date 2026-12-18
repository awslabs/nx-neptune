FROM node:22-slim AS ui
WORKDIR /src/proxy/ui-src
COPY proxy/ui-src/package.json proxy/ui-src/package-lock.json ./
RUN npm ci
COPY proxy/ui-src/ ./
ARG VITE_GRAPH_EXPLORER_URL
RUN npm run build

FROM python:3.11-slim
WORKDIR /app
COPY nx_neptune/ ./nx_neptune_src/nx_neptune/
COPY nx_plugin/ ./nx_neptune_src/nx_plugin/
COPY pyproject.toml ./nx_neptune_src/
COPY proxy/ ./proxy/
COPY --from=ui /src/proxy/ui/ ./proxy/ui/
# INSTALL THE AUDITED LOCK, THEN THE LOCAL SOURCE ON TOP OF IT.
#
# `pip install ./nx_neptune_src ./proxy` on its own re-resolves every dependency
# from PyPI at build time, so the tree in the image was not the tree
# proxy/requirements.txt pins and `make audit` checks. They really can differ:
# the lock resolves networkx 3.6.1.
#
# The lock's own `nx-neptune==` pin is dropped, because that package comes from
# the local source in the next step. Dropping it rather than relying on the two
# versions matching means a version bump cannot turn into an unsatisfiable
# constraint. `--no-deps` on the second step keeps pip from re-resolving what
# the first step just pinned.
RUN grep -v '^nx-neptune==' proxy/requirements.txt > /tmp/locked-deps.txt \
    && pip install --no-cache-dir -r /tmp/locked-deps.txt \
    && pip install --no-cache-dir --no-deps ./nx_neptune_src ./proxy \
    && rm /tmp/locked-deps.txt \
    && useradd --create-home appuser
USER appuser
RUN mkdir -p /home/appuser/.nx-neptune
EXPOSE 8080
# The container must bind 0.0.0.0 so Docker's published-port forwarding can
# reach it (container-internal 127.0.0.1 is unreachable from the host). Real
# network exposure is controlled by how the port is published (see the run
# target's -p 127.0.0.1:8080:8080). ALLOW_NON_LOOPBACK_BIND acknowledges this
# deliberate bind so the startup guard permits it.
# PYTHONUNBUFFERED=1: flush stdout immediately so the startup token launch URL
# (printed once at startup) reaches the container log driver / `finch logs`.
ENV HOST=0.0.0.0 ALLOW_NON_LOOPBACK_BIND=1 PYTHONUNBUFFERED=1
HEALTHCHECK --interval=10s --timeout=3s --retries=3 \
    CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://localhost:8080/health', timeout=2)"]
CMD ["python", "-m", "nx_neptune_proxy"]
