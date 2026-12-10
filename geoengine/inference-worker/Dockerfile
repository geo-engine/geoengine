# The inference worker that runs the ML models of Geo Engine.
# Build from the repository root, because the Cargo workspace reaches into `api-clients/rust`:
#   docker build -f geoengine/inference-worker/Dockerfile -t geoengine-inference-worker .
# Run:
#   docker run -e API_KEY=<key> -p 8000:8000 geoengine-inference-worker

# same Debian release in both stages: the ONNX Runtime that `ort` downloads and links needs its glibc
FROM rust:1.100.1-trixie AS build
WORKDIR /src
COPY geoengine geoengine
COPY api-clients/rust api-clients/rust
RUN cargo build --manifest-path geoengine/Cargo.toml --package geoengine-inference-worker --release --locked

FROM debian:trixie-slim
# libssl is not needed: the worker serves plain HTTP; put TLS in front of it
RUN useradd --system --no-create-home worker
COPY --from=build /src/geoengine/target/release/geoengine-inference-worker /usr/local/bin/
USER worker
# the default only listens on localhost, which nothing outside the container reaches
ENV BIND_ADDRESS=0.0.0.0:8000
EXPOSE 8000
CMD ["geoengine-inference-worker"]
