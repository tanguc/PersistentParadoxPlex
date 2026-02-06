---
sidebar_position: 3
---

# Management Server

The `[management_server]` section configures the HTTP API used for administrative control of PPlex at runtime.

## Options

```toml
[management_server]
host = "0.0.0.0"
port = 8000

[management_server.tls]
cert_path = ""
key_path = ""
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `host` | string | `"0.0.0.0"` | Bind address for the management HTTP server |
| `port` | integer | `8000` | Port for the management API |
| `tls.cert_path` | string | `""` | Path to TLS certificate (leave empty to disable TLS) |
| `tls.key_path` | string | `""` | Path to TLS private key |

## Capabilities

The management server provides HTTP endpoints for:

- **Upstream peer control**: add, remove, or inspect upstream gRPC peers at runtime
- **Downstream peer control**: inspect or disconnect TCP sockets
- **Runtime status**: view current connection counts, peer states, and health check results

## TLS

To enable TLS on the management server, provide paths to a certificate and private key:

```toml
[management_server.tls]
cert_path = "/etc/pplex/cert.pem"
key_path = "/etc/pplex/key.pem"
```

When TLS is enabled, the management API is only accessible over HTTPS.
