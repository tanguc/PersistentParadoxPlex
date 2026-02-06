---
sidebar_position: 2
---

# Quick Start

This guide walks through starting PPlex, connecting a TCP client, and seeing gRPC routing in action.

## 1. Prepare the config

Create a `config.toml` in your working directory:

```toml
[server]
host = "0.0.0.0"
port = 7999

[[upstream]]
host = "127.0.0.1"
port = 45888
alive_timeout = 30
ready_timeout = 5

[management_server]
host = "0.0.0.0"
port = 8000

[management_server.tls]
cert_path = ""
key_path = ""
```

## 2. Start an upstream gRPC server

You need a gRPC server implementing the upstream protocol defined in `misc/grpc/proto/upstream.proto`.

For development, use the reference Go server:

```bash
# clone the reference upstream
git clone https://github.com/tanguc/golang-grpc-server
cd golang-grpc-server
go run main.go --port 45888
```

## 3. Start PPlex

```bash
# with trace logging
RUST_LOG=trace cargo run

# or with the release binary
RUST_LOG=info ./persistent_paradox_plex
```

PPlex starts listening on port 7999 (TCP) and 8000 (management API).

## 4. Connect a TCP client

```bash
nc 127.0.0.1 7999
```

Type any message and press Enter. PPlex identifies the socket, assigns a UUID, and forwards data to the upstream gRPC peer.

## 5. Check the management API

The management server exposes HTTP endpoints for controlling upstream and downstream peers at `http://localhost:8000`.
