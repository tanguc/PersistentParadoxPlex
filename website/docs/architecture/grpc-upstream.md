---
sidebar_position: 3
---

# gRPC Upstream

## Protocol

Upstream peers implement the gRPC service defined in `misc/grpc/proto/upstream.proto`. The protocol uses bidirectional streaming to relay data between TCP sockets and upstream services.

The Protobuf definition is designed to be highly generic, supporting most use cases out of the box.

## Multi-language support

Because the upstream protocol is defined via Protobuf, you can implement upstream peers in any language with gRPC support:

- **Go** -- reference implementation at [tanguc/golang-grpc-server](https://github.com/tanguc/golang-grpc-server)
- **Java / Kotlin** -- generate stubs with `protoc-gen-grpc-java`
- **Python** -- generate with `grpcio-tools`
- **Node.js** -- use `@grpc/proto-loader` or `grpc-tools`
- **C# / .NET** -- use `Grpc.Tools`
- **Rust** -- use `tonic-build` (already integrated in the project)

## Generating client stubs

The project includes a script to generate Rust stubs:

```bash
./generate_rs_from_proto.sh && cargo build
```

For other languages, use `protoc` with the appropriate plugin:

```bash
# go
protoc --go_out=. --go-grpc_out=. misc/grpc/proto/upstream.proto

# python
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. misc/grpc/proto/upstream.proto
```

## Health checks

PPlex performs two types of health checks on each upstream peer:

| Check | Config key | Description |
|-------|-----------|-------------|
| **Alive** | `alive_timeout` | Periodic check that the upstream is reachable |
| **Ready** | `ready_timeout` | Check that the upstream is ready to accept new streams |

If an upstream peer fails health checks, it is removed from the round-robin rotation until it recovers.
