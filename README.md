# PersistentParadoxPlex

**TCP load balancer that demultiplexes to gRPC upstream microservices.**

Get rid of your big monolithic app where long-lived TCP sockets are a bottleneck. PPlex identifies connections, manages their lifecycle, and routes them to stateless gRPC peers.

[![CI](https://github.com/tanguc/PersistentParadoxPlex/actions/workflows/ci.yml/badge.svg)](https://github.com/tanguc/PersistentParadoxPlex/actions/workflows/ci.yml)
[![Release](https://github.com/tanguc/PersistentParadoxPlex/actions/workflows/release.yml/badge.svg)](https://github.com/tanguc/PersistentParadoxPlex/actions/workflows/release.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

[Documentation](https://tanguc.github.io/PersistentParadoxPlex/)

![logo](./logo.svg)

## The problem

Your monolith handles TCP connections directly:

- **Can't transfer sockets** -- TCP connections are bound to the process that accepted them
- **Can't scale out** -- pure TCP servers don't mix with microservices or the cloud
- **Monolith bottleneck** -- I/O and business logic are coupled, networking becomes the limit

## What PPlex solves

| Feature | Description |
|---------|-------------|
| **TCP demultiplexing** | Accept raw TCP connections and fan them out to multiple gRPC upstream peers |
| **Socket lifecycle** | Automatic identification, UUID assignment, and lifecycle management |
| **Round-robin routing** | Fair distribution of downstream sockets across upstream peers |
| **Health checks** | Alive and readiness probes on all upstream gRPC peers |
| **Management API** | HTTP API for dynamic control of upstream and downstream peers |
| **Broadcast** | Send to all, active, or inactive downstream peers |
| **Multi-language** | Generic Protobuf definitions -- upstream in Go, Java, Python, anything |

## Quick start

### Installation

#### Homebrew (macOS / Linux)

```bash
brew tap tanguc/tap
brew install persistent_paradox_plex
```

#### Pre-built binaries

Download from the [Releases page](https://github.com/tanguc/PersistentParadoxPlex/releases):

| Platform | Architecture | Download |
|----------|--------------|----------|
| Linux | x86_64 | `persistent_paradox_plex-linux-x86_64.tar.gz` |
| Linux | ARM64 | `persistent_paradox_plex-linux-aarch64.tar.gz` |
| macOS | Intel | `persistent_paradox_plex-darwin-x86_64.tar.gz` |
| macOS | Apple Silicon | `persistent_paradox_plex-darwin-aarch64.tar.gz` |
| Windows | x86_64 | `persistent_paradox_plex-windows-x86_64.zip` |

#### Docker

```bash
docker run -p 7999:7999 -p 8000:8000 tanguc/pplex:latest
```

#### From source

```bash
git clone https://github.com/tanguc/PersistentParadoxPlex
cd PersistentParadoxPlex
cargo build --release
```

### First run

```bash
# start pplex with trace logging
RUST_LOG=trace cargo run

# connect a TCP client
nc 127.0.0.1 7999
```

## Architecture overview

![Architecture overview](./architecture_overview.svg)

Downstream TCP clients connect to PPlex. Each connection is identified, assigned a UUID, and routed to an upstream gRPC peer via round-robin. Upstream services stay stateless and scale independently.

## Configuration

```toml
[server]
host = "0.0.0.0"
port = 7999                    # TCP listener port

[[upstream]]
host = "127.0.0.1"
port = 45888                   # gRPC upstream target
alive_timeout = 30             # health check interval (seconds)
ready_timeout = 5              # readiness probe timeout

# add more upstreams to distribute load
# [[upstream]]
# host = "127.0.0.1"
# port = 45887

[management_server]
host = "0.0.0.0"
port = 8000                    # HTTP management API

[management_server.tls]
cert_path = ""
key_path = ""
```

## Protobuf / gRPC

Upstream peers implement the service defined in [`misc/grpc/proto/upstream.proto`](misc/grpc/proto/upstream.proto). Use any language with gRPC support -- Go, Java, Python, Node.js, C#, etc.

Reference upstream server: [tanguc/golang-grpc-server](https://github.com/tanguc/golang-grpc-server)

## Docker

```bash
# run with default config
docker run -p 7999:7999 -p 8000:8000 tanguc/pplex:latest

# run with custom config
docker run -v $(pwd)/config.toml:/app/config.toml -p 7999:7999 -p 8000:8000 tanguc/pplex:latest
```

## Development

```bash
# build
cargo build

# run with logging
RUST_LOG=trace cargo run

# regenerate protobuf stubs
./generate_rs_from_proto.sh && cargo build
```

## Contributing

```bash
cargo test --all-features
cargo clippy --all-features -- -D warnings
cargo fmt --all -- --check
```

## License

MIT -- see [LICENSE](LICENSE).
