---
sidebar_position: 2
---

# TCP Demultiplexing

## How TCP sockets are identified and routed

When a downstream client opens a TCP connection to PPlex, the following happens:

1. **Connection accepted**: the TCP listener accepts the socket
2. **UUID assigned**: a unique UUID v4 is generated for the connection
3. **Metadata extraction**: connection metadata (source IP, port, timestamp) is captured
4. **Upstream selection**: the demultiplexer picks an upstream peer via round-robin
5. **Stream established**: a gRPC stream is opened to the selected upstream
6. **Bidirectional relay**: data flows between the TCP socket and the gRPC stream

## Socket lifecycle

Each TCP socket goes through these states:

| State | Description |
|-------|-------------|
| **Connected** | Socket accepted, UUID assigned |
| **Active** | Data flowing between downstream and upstream |
| **Inactive** | No data for a configurable period |
| **Disconnected** | Socket closed by client or upstream |

## Round-robin distribution

PPlex distributes downstream sockets across upstream peers using a fair round-robin algorithm. This ensures even load distribution when multiple upstream instances are available.

If an upstream peer becomes unhealthy (fails alive/ready checks), it is temporarily removed from the rotation until it recovers.

## Broadcast

PPlex supports broadcasting messages to:
- **All** downstream peers
- **Active** downstream peers only
- **Inactive** downstream peers only

This is useful for push notifications, keep-alive pings, or administrative messages.
