# Container image with the four Python packages installed: workload-models, workload-extractor
# (no engine drivers), workload-planner[verify] and workload-engine (Rust engine compiled in).
# Everything is a Python API: run your own script with `python`. No credentials or customer
# material go into any layer; pass credentials at run time (docs/ext/container-and-wheels.md).
#
#   docker buildx build --platform linux/amd64,linux/arm64 \
#     --build-arg VERSION=0.1.0rc1 --build-arg REVISION=$(git rev-parse HEAD) -t <ref> .

# --- stage 1: build the wheels for the target platform ---------------------------------------
FROM rust:1-slim-bookworm AS build
COPY --from=ghcr.io/astral-sh/uv:0.9 /uv /usr/local/bin/uv
ENV UV_PYTHON_INSTALL_DIR=/opt/python UV_LINK_MODE=copy
RUN uv python install 3.12
WORKDIR /src
COPY pyproject.toml uv.lock LICENSE README.md ./
COPY packages ./packages
COPY engine ./engine
RUN for p in workload-models workload-extractor workload-planner workload-engine; do \
      uv build --python 3.12 --wheel --package "$p" --out-dir /wheels || exit 1; \
    done \
 && ls -l /wheels

# --- stage 2: runtime ------------------------------------------------------------------------
FROM python:3.12-slim-bookworm
ARG VERSION=0.1.0rc1
ARG REVISION=unknown
LABEL org.opencontainers.image.title="workload-data-generator" \
      org.opencontainers.image.description="Synthetic data for a customer's schema and query workload (Python APIs)" \
      org.opencontainers.image.source="https://github.com/deepakdixit-e6x/workload-data-generator" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}"
RUN --mount=type=bind,from=build,source=/wheels,target=/wheels \
    pip install --no-cache-dir --find-links /wheels \
      "workload-models==${VERSION}" "workload-extractor==${VERSION}" \
      "workload-planner[verify]==${VERSION}" "workload-engine==${VERSION}"
RUN useradd --create-home --uid 10001 wdg
USER wdg
WORKDIR /work
CMD ["python"]
