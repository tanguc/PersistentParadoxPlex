---
sidebar_position: 2
---

# Kubernetes

## Deployment considerations

PPlex maintains persistent TCP connections, which requires careful consideration in Kubernetes:

- **Session affinity**: downstream TCP clients must consistently reach the same PPlex pod. Use `sessionAffinity: ClientIP` on the Service or a TCP-aware ingress controller.
- **Graceful shutdown**: configure appropriate `terminationGracePeriodSeconds` to allow existing connections to drain.
- **Resource limits**: set memory and CPU limits based on expected connection count.

## Example deployment

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: pplex
spec:
  replicas: 2
  selector:
    matchLabels:
      app: pplex
  template:
    metadata:
      labels:
        app: pplex
    spec:
      terminationGracePeriodSeconds: 60
      containers:
        - name: pplex
          image: tanguc/pplex:latest
          ports:
            - containerPort: 7999
              name: tcp
            - containerPort: 8000
              name: mgmt
          volumeMounts:
            - name: config
              mountPath: /app/config.toml
              subPath: config.toml
      volumes:
        - name: config
          configMap:
            name: pplex-config
---
apiVersion: v1
kind: Service
metadata:
  name: pplex
spec:
  type: LoadBalancer
  sessionAffinity: ClientIP
  ports:
    - port: 7999
      targetPort: tcp
      name: tcp
    - port: 8000
      targetPort: mgmt
      name: mgmt
  selector:
    app: pplex
```

## ConfigMap

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: pplex-config
data:
  config.toml: |
    [server]
    host = "0.0.0.0"
    port = 7999

    [[upstream]]
    host = "upstream-svc.default.svc.cluster.local"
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
