---
sidebar_position: 1
---

# Docker

## Running with Docker

```bash
docker run -p 7999:7999 -p 8000:8000 tanguc/pplex:latest
```

## Custom config

Mount your own `config.toml`:

```bash
docker run \
  -v $(pwd)/config.toml:/app/config.toml \
  -p 7999:7999 \
  -p 8000:8000 \
  tanguc/pplex:latest
```

## Building the image locally

```bash
docker build -t pplex:local .
docker run -p 7999:7999 -p 8000:8000 pplex:local
```

## Networking

When running in Docker, upstream gRPC peers must be reachable from the container network. Common approaches:

- **Host network mode**: `docker run --network host` (Linux only)
- **Docker Compose**: put PPlex and upstream services in the same network
- **macOS/Windows**: use `host.docker.internal` as the upstream host

Example with Docker for Mac:

```toml
[[upstream]]
host = "host.docker.internal"
port = 45888
```

## Ports

| Port | Protocol | Description |
|------|----------|-------------|
| 7999 | TCP | Main TCP listener for downstream clients |
| 8000 | HTTP(S) | Management API |
