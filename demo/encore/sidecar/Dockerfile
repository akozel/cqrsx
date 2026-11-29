# Build context: repository root. The sidecar does not depend on cqrsx, but shares the workspace of the Encore project,
# whose back-end does: the crates of the library inherit their dependencies and lints from the library's workspace, so
# the image copies the whole of `cqrsx/`, or cargo stops with `failed to find a workspace root`.
FROM docker.io/library/rust:1.98-bookworm AS build
WORKDIR /src
COPY rust-toolchain.toml rustfmt.toml ./
COPY cqrsx ./cqrsx
COPY demo/encore/Cargo.toml demo/encore/Cargo.lock ./demo/encore/
COPY demo/encore/back-end ./demo/encore/back-end
COPY demo/encore/sidecar ./demo/encore/sidecar
RUN cd demo/encore && cargo build --release --locked -p encore-sidecar

FROM docker.io/library/debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/demo/encore/target/release/encore-sidecar /usr/local/bin/encore-sidecar
ENV SIDECAR_HTTP_ADDR=0.0.0.0:8090 RUST_LOG=info
EXPOSE 8090
HEALTHCHECK --interval=5s --timeout=3s --retries=20 CMD curl -fsS http://127.0.0.1:8090/inspect/health || exit 1
CMD ["encore-sidecar"]
