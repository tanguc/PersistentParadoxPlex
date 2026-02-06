---
sidebar_position: 1
---

# Architecture Overview

PersistentParadoxPlex is a TCP-to-gRPC demultiplexer. It accepts raw TCP connections from downstream clients and routes their data to upstream gRPC microservices.

## System design

![Architecture overview](/img/architecture_overview.svg)

### Data flow

1. **Downstream TCP clients** connect to PPlex on the configured port (default 7999)
2. PPlex **identifies** each connection and assigns a unique UUID
3. Incoming data is **demultiplexed** to upstream gRPC peers via round-robin
4. Upstream peers process the data and respond via gRPC streaming
5. Responses are routed back to the correct downstream TCP socket

### Components

| Component | Role |
|-----------|------|
| **TCP Listener** | Accepts incoming TCP connections on the configured host/port |
| **Socket Manager** | Tracks all downstream connections, assigns UUIDs, manages lifecycle |
| **Demultiplexer** | Routes data from TCP sockets to upstream gRPC peers using round-robin |
| **gRPC Client Pool** | Maintains connections to upstream peers with health/readiness checks |
| **Management Server** | HTTP API for dynamic control of upstream and downstream peers |

### Key properties

- **Persistent connections**: TCP sockets are long-lived and maintained throughout their lifecycle
- **Sticky routing**: once a socket is assigned to a PPlex instance, it stays there for its lifetime
- **Stateless upstreams**: gRPC peers are stateless and can be scaled independently
- **Fair distribution**: round-robin ensures even load across upstream peers
