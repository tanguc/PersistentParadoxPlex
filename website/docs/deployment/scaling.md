---
sidebar_position: 3
---

# Scaling

## Scaling upstream peers

Upstream gRPC peers are stateless and can be scaled horizontally without restrictions. Add more `[[upstream]]` entries to the config or use service discovery in Kubernetes.

PPlex distributes connections via round-robin. Adding more upstream peers increases throughput proportionally.

## Scaling PPlex instances

PPlex maintains persistent TCP connections, so scaling requires careful coordination:

### DNS round-robin

Place a DNS round-robin mechanism in front of multiple PPlex instances. New TCP connections are distributed across instances, but existing connections remain sticky to their original instance.

```
DNS Round Robin
    |
    +-- PPlex Instance 1 (TCP sockets 1-100)
    +-- PPlex Instance 2 (TCP sockets 101-200)
    +-- PPlex Instance 3 (TCP sockets 201-300)
```

### State synchronization

When multiple PPlex instances serve the same pool of downstream clients, requests from a single TCP socket may be routed to different upstream peers. If upstream services need shared state (e.g. cross-socket transactions), add a synchronization layer:

- **Redis**: recommended for real-time state sharing across upstream instances
- **PostgreSQL**: for durable state that survives restarts

### Recommendations

- Start with a single PPlex instance and scale upstream peers first
- Use DNS round-robin when a single PPlex instance reaches connection limits
- Avoid VRRP/CARP protocols -- let external DNS handle load balancer distribution
- Monitor connection counts via the management API to determine when to add instances
