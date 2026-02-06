FROM rust:1.85 AS build

WORKDIR /app
COPY . .
RUN cargo build --release

FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY --from=build /app/target/release/persistent_paradox_plex /app/persistent_paradox_plex
COPY --from=build /app/config.toml /app/config.toml

EXPOSE 7999
EXPOSE 8000

ENTRYPOINT ["./persistent_paradox_plex"]
