---
sidebar_position: 2
---

# Testing

## Running tests

```bash
cargo test --all-features
```

With verbose output:

```bash
cargo test --all-features -- --nocapture
```

## Development upstream server

For integration testing, you need a gRPC upstream peer. Use the reference Go implementation:

```bash
git clone https://github.com/tanguc/golang-grpc-server
cd golang-grpc-server
go run main.go --port 45888
```

This starts a dummy gRPC server that responds to messages from PPlex.

## Manual testing

1. Start the upstream server (see above)
2. Start PPlex: `RUST_LOG=trace cargo run`
3. Connect a TCP client: `nc 127.0.0.1 7999`
4. Send messages and observe the logs

## Logging

PPlex uses the `RUST_LOG` environment variable to control log levels:

```bash
# trace level -- everything
RUST_LOG=trace cargo run

# info level -- operational messages
RUST_LOG=info cargo run

# specific module
RUST_LOG=persistent_paradox_plex=debug cargo run
```
