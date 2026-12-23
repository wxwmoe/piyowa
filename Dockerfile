FROM rust:1.96.0-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 libcurl4 && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /config /data && chown 10001:10001 /data
WORKDIR /config
COPY --from=build /src/target/release/piyowa /usr/local/bin/piyowa
USER 10001:10001
EXPOSE 8080
ENTRYPOINT ["piyowa"]
