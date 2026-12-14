# Container image with the four Python packages installed: workload-models, workload-extractor
# (no engine drivers), workload-planner[verify] and workload-engine (Rust engine compiled in).
# Everything is a Python API: run your own script with `python`. No credentials or customer
# material go into any layer; pass credentials at run time (docs/ext/container-and-wheels.md).
#
#   docker buildx build --platform linux/amd64,linux/arm64 \
#     --annotation "index:org.opencontainers.image.source=https://github.com/deepakdixit-e6x/workload-data-generator" \
#     --build-arg VERSION=0.1.0rc1 --build-arg REVISION=$(git rev-parse HEAD) -t <ref> --push .
#
# The --annotation puts the source on the multi-arch index, which is where GitHub looks to link a
# pushed image to the repository; the LABEL below only reaches each platform's image.

# --- stage 1: build the wheels -----------------------------------------------------------------
# Runs on the build machine's own platform and cross-compiles the engine for the target platform
# with zig (manylinux_2_28), as the release wheels are built: compiling Rust under QEMU emulation
# crashes. The other three wheels are pure Python.
FROM --platform=$BUILDPLATFORM ghcr.io/astral-sh/uv:0.9 AS uv
FROM --platform=$BUILDPLATFORM rust:1-slim-bookworm AS build
ARG TARGETARCH
COPY --from=uv /uv /uvx /usr/local/bin/
ENV UV_PYTHON_INSTALL_DIR=/opt/python UV_LINK_MODE=copy
RUN uv python install 3.12
WORKDIR /src
COPY pyproject.toml uv.lock LICENSE README.md ./
COPY packages ./packages
COPY engine ./engine
RUN case "$TARGETARCH" in \
      amd64) target=x86_64-unknown-linux-gnu ;; \
      arm64) target=aarch64-unknown-linux-gnu ;; \
      *) echo "unsupported platform: $TARGETARCH" >&2; exit 1 ;; \
    esac \
 && rustup target add "$target" \
 && for p in workload-models workload-extractor workload-planner; do \
      uv build --python 3.12 --wheel --package "$p" --out-dir /wheels || exit 1; \
    done \
 && cd packages/workload-engine \
 && uvx --python 3.12 --with ziglang maturin build --release --target "$target" --manylinux 2_28 --zig \
      --out /wheels \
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
