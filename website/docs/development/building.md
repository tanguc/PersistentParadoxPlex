---
sidebar_position: 1
---

# Building

## Prerequisites

- Rust stable toolchain (1.70+)
- Protobuf compiler (`protoc`) for generating gRPC stubs

## Build

```bash
cargo build
```

Release build with optimizations:

```bash
cargo build --release
```

## Protobuf generation

The project uses `tonic-build` to generate Rust gRPC code from the Protobuf definitions in `misc/grpc/proto/`.

To regenerate after modifying the proto file:

```bash
./generate_rs_from_proto.sh && cargo build
```

The generated Rust files are placed in the `proto_gen` sub-project.

## Project structure

```
PersistentParadoxPlex/
  src/               -- main application source
  proto_gen/         -- generated Rust gRPC stubs
  misc/grpc/proto/   -- Protobuf definitions
  config.toml        -- default configuration
  generated/         -- additional generated files
```
