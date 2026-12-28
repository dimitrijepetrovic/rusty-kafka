# syntax=docker/dockerfile:1
# Build from the root of the repo: docker build -f deploy/docker/Dockerfile -t rusty-kafka .

# The same version as in rust-toolchain.toml. That file is left out of the build, as it
# would have rustup download clippy and rustfmt as well.
FROM rust:1.99.1-slim-trixie AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src src
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked && cp target/release/rusty-kafka /rusty-kafka && mkdir /data

FROM gcr.io/distroless/cc-debian13:nonroot
COPY --from=build /rusty-kafka /usr/local/bin/rusty-kafka
COPY --from=build --chown=65532:65532 /data /data
USER 65532:65532
VOLUME /data
EXPOSE 9092
# A directory below the mount, which can have a lost+found of its own.
ENTRYPOINT ["/usr/local/bin/rusty-kafka", "--data-dir", "/data/broker"]
# For clients on the same machine. Others need another --advertise.
CMD ["--listen", "0.0.0.0:9092", "--advertise", "localhost:9092"]
