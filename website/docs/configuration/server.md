---
sidebar_position: 1
---

# Server Configuration

The `[server]` section in `config.toml` controls the main TCP listener.

## Options

```toml
[server]
host = "0.0.0.0"
port = 7999
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `host` | string | `"0.0.0.0"` | Bind address for the TCP listener |
| `port` | integer | `7999` | Port for incoming TCP connections |

## Examples

### Listen on all interfaces

```toml
[server]
host = "0.0.0.0"
port = 7999
```

### Listen on localhost only

```toml
[server]
host = "127.0.0.1"
port = 7999
```

### Custom port

```toml
[server]
host = "0.0.0.0"
port = 9000
```
