---
sidebar_position: 2
---

# Upstream Configuration

The `[[upstream]]` sections in `config.toml` define gRPC upstream peers. You can configure multiple upstreams by repeating the section.

## Options

```toml
[[upstream]]
host = "127.0.0.1"
port = 45888
alive_timeout = 30
ready_timeout = 5
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `host` | string | required | Hostname or IP of the upstream gRPC server |
| `port` | integer | required | Port of the upstream gRPC server |
| `alive_timeout` | integer | `30` | Interval in seconds between alive checks |
| `ready_timeout` | integer | `5` | Timeout in seconds for readiness probes |

## Multiple upstreams

Add multiple `[[upstream]]` blocks to distribute load across peers:

```toml
[[upstream]]
host = "10.0.1.10"
port = 45888
alive_timeout = 30
ready_timeout = 5

[[upstream]]
host = "10.0.1.11"
port = 45888
alive_timeout = 30
ready_timeout = 5

[[upstream]]
host = "10.0.1.12"
port = 45888
alive_timeout = 30
ready_timeout = 5
```

PPlex distributes TCP sockets across these peers using round-robin. If a peer fails health checks, it is skipped until it recovers.

## Health checks

- **Alive check**: runs every `alive_timeout` seconds. Verifies the upstream is reachable.
- **Ready check**: runs with a timeout of `ready_timeout` seconds. Verifies the upstream can accept new gRPC streams.
