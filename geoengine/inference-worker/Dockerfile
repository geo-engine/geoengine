# The inference worker that runs the ML models of Geo Engine.
# Build from the repository root, because the Cargo workspace reaches into `api-clients/rust`:
#   docker build -f geoengine/inference-worker/Dockerfile -t geoengine-inference-worker .
# Run:
#   docker run -e INFERENCE_WORKER__WEB__API_KEY=<key> -p 8000:8000 geoengine-inference-worker

# This image runs the models on the CPU. A CUDA flavor is not built yet; it needs
# - `ort`'s `cuda` feature and the CUDA execution provider registered where the worker builds its sessions,
# - a base image with the CUDA and cuDNN versions that `ort`'s binaries expect (several GB, e.g. `nvidia/cuda`),
# - other limits: one or two sessions per model, and several tiles per request.

# same Debian release in both stages: the ONNX Runtime that `ort` downloads and links needs its glibc
FROM rust:1.100.1-trixie AS build
WORKDIR /src
COPY geoengine geoengine
COPY api-clients/rust api-clients/rust
RUN cargo build --manifest-path geoengine/Cargo.toml --package geoengine-inference-worker --release --locked

# glibc, libstdc++ and libgcc are all the binary needs; no shell, and the user is not root
FROM gcr.io/distroless/cc-debian13:nonroot
COPY --from=build /src/geoengine/target/release/geoengine-inference-worker /usr/local/bin/
# the default only listens on localhost, which nothing outside the container reaches
ENV INFERENCE_WORKER__WEB__BIND_ADDRESS=0.0.0.0:8000
EXPOSE 8000
CMD ["geoengine-inference-worker"]
