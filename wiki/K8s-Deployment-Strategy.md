# K8s Deployment Strategy

This page documents how Tag Publisher is intended to run in Kubernetes, including persistence, probes, upgrades, and how the Helm chart is structured.

Related pages:

- [Polling Engine & Chunking Logic](./Polling-Engine-and-Chunking-Logic.md)
- [Troubleshooting & Operations](./Troubleshooting-and-Operations.md)

## Goals

- **Persistence**: configuration DB and Store & Forward queue must survive pod restarts.
- **Safe upgrades**: avoid concurrent writers to SQLite by using a single replica and a Recreate strategy.
- **Operational visibility**: health/readiness endpoints for standard probes.

## Helm Chart Layout

The chart is in [deploy/worker-chart](../deploy/worker-chart) and includes:

- Deployment: [deployment.yaml](../deploy/worker-chart/templates/deployment.yaml)
- StatefulSet (shard mode): [statefulset-shard.yaml](../deploy/worker-chart/templates/statefulset-shard.yaml)
- Service: [service.yaml](../deploy/worker-chart/templates/service.yaml)
- Shard Service: [shard-service.yaml](../deploy/worker-chart/templates/shard-service.yaml)
- PVC: [pvc.yaml](../deploy/worker-chart/templates/pvc.yaml)
- Values: [values.yaml](../deploy/worker-chart/values.yaml)

## Worker Mode Resolution Rules

Worker mode behavior is controlled by `fleet.workerMode` and `fleet.managerUrl`.

| `fleet.workerMode` | `fleet.managerUrl` | Result |
|---|---|---|
| not set | not set | `standalone` mode |
| `standalone` | empty or not set | `standalone` mode |
| `managed` | set | `managed` mode |
| `shard` | set | `shard` mode |

Operational requirements:

1. If both values are omitted, worker runs standalone.
2. `managed` requires `fleet.managerUrl`.
3. `shard` requires `fleet.managerUrl`.
4. Helm template validation now fails render for `managed` or `shard` when `fleet.managerUrl` is empty.

## Container Image

The image is built via a multi-stage build in [Containerfile](../Containerfile):

- Build stage compiles a static-ish Go binary with `CGO_ENABLED=0` (no libc dependency) for Linux/amd64.
- Runtime stage is Alpine and runs as a non-root user.

### Data Directory

The container expects persistent storage mounted at `/data`:

- `CONFIG_PATH` defaults to `/data/config.db`
- `QUEUE_PATH` defaults to `/data/queue.db`

If `/data` is not persisted, configuration and Store & Forward state will be lost on pod reschedule.

## Persistence Strategy (PVC)

The chart creates a PVC and mounts it at `/data`:

- PVC definition: [pvc.yaml](../worker/chart/templates/pvc.yaml)
- Volume mount: [deployment.yaml](../worker/chart/templates/deployment.yaml)

Why this matters:

- The **config DB** drives the gateway configuration and UI.
- The **queue DB** is the Store & Forward buffer during broker outages.

## Replica and Upgrade Strategy

### Replicas

Run **1 replica**.

SQLite is a local embedded database; running multiple writers against a single PVC is not supported in this deployment model.

### Deployment Strategy

The chart uses `strategy: Recreate`.

This prevents two pods from writing the DB concurrently during an upgrade.

## Security Context

The deployment sets a pod `fsGroup` to handle storage providers where volumes are owned by root (example: Longhorn).

See: [deployment.yaml](../deploy/worker-chart/templates/deployment.yaml)

This allows the non-root container user to read/write `/data`.

## Service Exposure

The chart creates a Service for the Web UI.

By default it is a NodePort service:

- Web UI port: 8080
- NodePort configurable via `values.yaml`

See: [service.yaml](../deploy/worker-chart/templates/service.yaml)

## Probes

The application exposes:

- `GET /health` for liveness
- `GET /ready` for readiness (checks DB connectivity)

Probe configuration is defined in [deployment.yaml](../deploy/worker-chart/templates/deployment.yaml).

## Configuration Injection

The chart injects environment variables, including:

- `CONFIG_PATH`
- `QUEUE_PATH`
- `WEB_PORT`
- `DEBUG`
- `MAX_QUEUE_SIZE_MB`

See: [deployment.yaml](../deploy/worker-chart/templates/deployment.yaml)

## Resource Sizing

Default resource requests/limits are set in values.

See: [values.yaml](../deploy/worker-chart/values.yaml)

Practical guidance:

- **Memory** is usually driven by:
  - the number of tags held in the in-memory state map
  - queued batches during outages (stored on disk, but in-flight batches exist in memory)
- **CPU** is driven by:
  - PLC polling frequency
  - payload formatting (e.g., JSON serialization for AVEVA)
  - drain throughput when a backlog is being flushed

## Upgrade Workflow

A typical safe upgrade is:

1. Build and push a new image tag
2. `helm upgrade --install` with `--set image.tag=<tag>`
3. Confirm readiness and UI health

Example (generic):

```bash
helm upgrade --install tag-publisher-worker ./deploy/worker-chart \
  --namespace tag-publisher \
  --create-namespace \
  -f ./deploy/worker-chart/values.yaml \
  --set image.repository=registry.example.com/tag-publisher-worker \
  --set image.tag=123
```

## Rollback

Because configuration and queue state live on a PVC, a rollback is straightforward:

```bash
helm rollback tag-publisher-worker
```

Notes:

- Schema changes to the SQLite DB should be treated carefully. The app includes migrations, but a rollback across DB schema boundaries may not always be safe.

## Backup and Restore (Operational Considerations)

The application can create and restore backups via the Web UI. Backups are stored under `BACKUP_PATH` (default `/data/backups`).

Operational strategy:

- Ensure backups are written to the same persistent volume (or a separate mounted volume).
- Consider using scheduled snapshots at the storage layer if required by your RPO/RTO.

For restore runbooks and failure modes, see [Troubleshooting & Operations](./Troubleshooting-and-Operations.md).
