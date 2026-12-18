# Tag Publisher

Tag Publisher is an industrial edge data platform written in Go for direct PLC polling and MQTT publishing. It includes:

- Worker service: polls PLC tags and publishes to MQTT with on-device Store and Forward.
- Manager service: centrally manages a fleet of workers, adoption, config push, diagnostics, and shard orchestration.
- Shared static web UI: served by both Worker and Manager in different modes.

The design is aimed at high-throughput, resilient OT telemetry pipelines where PLC connectivity, broker availability, and remote site reliability can vary.

## Repository Layout

- `worker/`: edge runtime (pollers, MQTT agent, SQLite config and queue, worker fleet client)
- `manager/`: fleet control plane (worker registry, auth, config orchestration, backup system)
- `shared/`: shared models and embedded static UI assets
- `deploy/worker-chart/`: Helm chart for worker (single deployment or shard StatefulSet)
- `deploy/manager-chart/`: Helm chart for manager
- `auditor/`: MQTT stream auditor utility for timing/jitter anomaly detection
- `sparkplug_b/`: generated protobuf bindings for Sparkplug B payloads

## Architecture Overview

### Runtime Planes

1. Polling plane
- Worker polls Allen-Bradley, Siemens S7, and Modbus TCP devices.
- Tag values are normalized into a sharded in-memory state manager keyed by `PLC::TagAddress`.

2. Publish plane
- Worker MQTT agents evaluate mappings and publish by interval and/or change detection.
- Supported payload modes: `raw`, `json-vtq1`, `json-vtq2`, `sparkplugb`.

3. Store and Forward plane
- When enabled per agent, outbound messages are batched, zstd-compressed, and persisted in SQLite.
- Draining resumes automatically when broker connectivity returns.
- Delivery confirmation uses QoS 1 sentinel strategy per batch.

4. Control and fleet plane
- Worker hosts configuration and operations UI/API.
- Manager hosts fleet dashboard, auth/RBAC, worker adoption workflow, and config distribution.
- Worker heartbeats report metrics and receive pushed config.

```mermaid
flowchart LR
    subgraph PLCs
      AB[Allen-Bradley PLC]
      S7[Siemens S7 PLC]
      MB[Modbus TCP Device]
    end

    subgraph Worker[Tag Publisher Worker]
      POLL[Protocol Pollers]
      STATE[Sharded State Manager]
      AGENT[MQTT Agents]
      SNF[Store and Forward Queue]
      CDB[(Config Store)]
      QDB[(Queue Store)]
      WUI[Worker Web UI/API]
    end

    subgraph MQTT[MQTT Brokers]
      B1[(Broker A)]
      B2[(Broker B)]
    end

    subgraph Manager[Tag Publisher Manager]
      MUI[Manager Web UI/API]
      FLEET[Fleet Service]
      FDB[(Fleet Store)]
      AUTH[Auth + RBAC]
    end

    AB --> POLL
    S7 --> POLL
    MB --> POLL
    POLL --> STATE
    STATE --> AGENT
    AGENT -->|direct publish| B1
    AGENT -->|direct publish| B2
    AGENT -->|S&F enabled| SNF
    SNF <--> QDB
    WUI <--> CDB

    Worker -->|heartbeat/adopt/diag/log stream| Manager
    Manager -->|config push| Worker
    MUI --> FLEET
    FLEET <--> FDB
    AUTH --> MUI
```

## Worker Capabilities

### PLC Protocol Support

- Allen-Bradley Ethernet/IP (via `gologix`)
  - Chunked bulk reads with optional Large Forward Open path for larger packets.
- Siemens S7 (via `gos7`)
  - `AGReadMulti` batching with adaptive batch-size reduction on PDU errors.
- Modbus TCP (via `simonvetter/modbus`)
  - Address parsing and greedy contiguous block packing for efficient register reads.

### MQTT and Payload Modes

- Multi-agent architecture (one or more MQTT brokers).
- Per-mapping controls:
  - publish interval
  - on-change-only behavior
  - topic templates with placeholders
- Payload modes:
  - `raw`: scalar string payload
  - `json-vtq1`: VTQ JSON (`d`, `dt`, `q`, `ts`)
  - `json-vtq2`: batched VTQ JSON
  - `sparkplugb`: protobuf Sparkplug B payload

### Store and Forward (S&F)

- Queue storage in local SQLite WAL.
- Batches grouped per agent and compressed with zstd.
- Size-based trimming when queue exceeds configured MB limit.
- Incremental vacuum to reclaim disk space from deleted rows.
- Batch delivery strategy:
  - publish all messages
  - upgrade final message in batch to QoS 1 as sentinel
  - sweep batch only after QoS 1 ACK success

## Manager Capabilities

- Fleet registry for managed workers and pending workers.
- Adoption workflow:
  - unknown worker requests adoption
  - manager collects config
  - operator approves pending worker
- Config orchestration:
  - queued config pushes with config hash verification
  - central config normalization table (`fleet_configs`)
- Cluster orchestration:
  - cluster templates
  - worker assignment to cluster
  - weighted PLC distribution using scan-rate fan-out formula
- Security and access:
  - local auth (bcrypt)
  - optional LDAP bind
  - role hierarchy: `viewer`, `editor`, `admin`

## Configuration and Data Model

Runtime config is persisted in SQLite and represented by `shared.AppConfig`:

- `PLCs[]`
  - protocol-specific connection fields and polling controls
  - `Tags[]` with address, datatype, scan rate, enabled state
- `Agents[]`
  - MQTT endpoint/security/payload settings
  - `Mappings[]` from PLC tags to MQTT topics

Worker identity metadata (stored in worker `metadata` table):

- `worker_id`: persistent worker UUID
- `worker_name`: editable friendly name
- `join_id`: manager adoption pairing state

## Environment Variable Configuration

Both services support startup environment injection and local env-file loading for development workflows.

### Worker Environment Variables

| Variable | Required | Description |
|---|---|---|
| `CONFIG_PATH` | No | Worker configuration SQLite path |
| `QUEUE_PATH` | No | S&F queue SQLite path |
| `WEB_PORT` | No | Worker HTTP UI/API port |
| `DEBUG` | No | Enables extra debug logging |
| `LOG_PATH` | No | Worker log directory path |
| `BACKUP_PATH` | No | Worker backup directory path |
| `MAX_QUEUE_SIZE_MB` | No | S&F queue size threshold for trimming |
| `MANAGER_URL` | No | Manager base URL for fleet heartbeat/adoption |
| `API_SECRET` | No | Optional machine API secret header value |
| `CLUSTER_JOIN_ID` | No | Optional zero-touch cluster enrollment join ID |
| `DEV_STATIC` | No | Serve static assets from disk instead of embedded files |

Notes:

- Worker managed mode is derived from manager connectivity and `join_id` metadata, not from a `MODE` runtime variable.
- Helm uses `fleet.workerMode` to choose deployment type (single worker vs shard StatefulSet).

### Worker Mode Rules (Helm)

The worker chart mode behavior is:

| `fleet.workerMode` | `fleet.managerUrl` | Result |
|---|---|---|
| not set | not set | `standalone` mode |
| `standalone` | empty or not set | `standalone` mode |
| `managed` | set | `managed` mode |
| `shard` | set | `shard` mode |

Important constraints:

1. If both `fleet.workerMode` and `fleet.managerUrl` are not set, the worker runs in standalone mode.
2. `managed` mode requires `fleet.managerUrl`.
3. `shard` mode requires `fleet.managerUrl`.
4. Setting `managed` or `shard` without `fleet.managerUrl` is an invalid operational configuration.

### Manager Environment Variables

| Variable | Required | Description |
|---|---|---|
| `FLEET_DB_PATH` | No | Fleet SQLite database path |
| `WEB_PORT` | No | Manager HTTP UI/API port |
| `LOG_PATH` | No | Manager log directory path |
| `BACKUP_PATH` | No | Manager backup directory path |
| `JWT_SECRET` | No | Session token secret for auth service |
| `LDAP_SERVER` | No | LDAP/AD endpoint (for example `ldaps://dc.example.com:636`) |
| `LDAP_BASE_DN` | No | LDAP base DN (for example `DC=example,DC=com`) |
| `API_SECRET` | No | Optional machine API secret for worker fleet APIs |
| `DEV_STATIC` | No | Serve static assets from disk instead of embedded files |

### Helm Values Surface

Worker chart values (`deploy/worker-chart/values.yaml`) include:

- image repository/tag/pullPolicy
- service type and NodePort
- config paths, web port, debug mode, queue size limit
- fleet manager URL, worker mode, and API secret
- shard replica count and PVC storage settings

Manager chart values (`deploy/manager-chart/values.yaml`) include:

- image repository/tag/pullPolicy
- service exposure settings
- persistence, auth, LDAP, and machine API secret

## Quick Start Deployment Guide

## 1) Local Development (Go)

Prerequisites:

- Go `1.25.2` or newer

Install dependencies once:

```bash
go mod download
```

Start manager:

```bash
go run ./manager
```

Start worker (second terminal):

```bash
go run ./worker
```

Default endpoints:

- Worker UI: `http://localhost:8080`
- Worker health: `http://localhost:8080/health`
- Worker ready: `http://localhost:8080/ready`
- Manager UI: `http://localhost:8090`
- Manager health: `http://localhost:8090/health`
- Manager ready: `http://localhost:8090/ready`

Default manager credentials on first boot:

- username: `admin`
- password: `admin`

Change the default password immediately for any non-test environment.

## 2) Container Build and Run

Build worker image:

```bash
docker build -f worker/Containerfile -t tag-publisher-worker:local .
```

Build manager image:

```bash
docker build -f manager/Containerfile -t tag-publisher-manager:local .
```

Run manager with persisted data:

```bash
docker run --rm -p 8090:8090 \
  -v "$(pwd)/data-manager:/data" \
  -e WEB_PORT=8090 \
  tag-publisher-manager:local
```

Run worker with persisted data:

```bash
docker run --rm -p 8080:8080 \
  -v "$(pwd)/data-worker:/data" \
  -e WEB_PORT=8080 \
  -e MANAGER_URL=http://host.docker.internal:8090 \
  tag-publisher-worker:local
```

## 3) Kubernetes Deployment (Helm)

### Deploy Manager

```bash
helm upgrade --install tag-publisher-manager ./deploy/manager-chart \
  --namespace tag-publisher --create-namespace \
  -f ./deploy/manager-chart/values.yaml
```

### Deploy Worker (single managed worker)

```bash
helm upgrade --install tag-publisher-worker ./deploy/worker-chart \
  --namespace tag-publisher --create-namespace \
  -f ./deploy/worker-chart/values.yaml \
  --set fleet.managerUrl=http://tag-publisher-manager.tag-publisher.svc.cluster.local:8090 \
  --set fleet.workerMode=managed
```

### Deploy Worker Shard Cluster

```bash
helm upgrade --install tag-publisher-shard-worker ./deploy/worker-chart \
  --namespace tag-publisher --create-namespace \
  -f ./deploy/worker-chart/values.yaml \
  --set fleet.managerUrl=http://tag-publisher-manager.tag-publisher.svc.cluster.local:8090 \
  --set fleet.workerMode=shard \
  --set shard.replicas=3
```

### Deploy Worker Standalone (no manager)

If you do not set `fleet.workerMode` and do not set `fleet.managerUrl`, the chart resolves to standalone behavior.

```bash
helm upgrade --install tag-publisher-worker ./deploy/worker-chart \
  --namespace tag-publisher --create-namespace \
  -f ./deploy/worker-chart/values.yaml
```

## 4) CI/CD Deployment Pattern

Recommended release flow:

1. Build and tag manager and worker images in your pipeline.
2. Push images to your container registry.
3. Run `helm upgrade --install` for manager first, then workers.
4. Use environment-specific Helm values files for non-sensitive settings.
5. Inject secrets (for example API secret and JWT secret) from cluster secrets.

## Fleet Adoption Workflow

1. Start manager service.
2. Start worker with `MANAGER_URL` set.
3. Worker sends heartbeat and enters pending state if unrecognized.
4. Approve adoption from manager UI.
5. Manager and worker synchronize on config hash.

## Operations and Observability

### Worker APIs

- `GET /api/config`, `POST /api/config`
- `GET /api/status`
- `GET /api/logs`, `GET /api/logs/view`
- `GET|POST /api/backups`, `POST /api/backups/create`, `POST /api/backups/delete`, `GET /api/backups/download`, `POST /api/backups/restore`
- `GET /api/fleet/status`
- `GET|POST /api/worker/name`

### Manager APIs

- Auth: `/api/auth/*`
- Fleet: `/api/fleet/*` (workers, pending, adopt, heartbeat, push-config, remove, diagnostics)
- Backups: `/api/backups*` and worker backup routes
- Logs: `/api/system/logs*` and `/api/fleet/worker-logs*`

### Health Probes

- `/health`: process liveness
- `/ready`: DB reachability readiness

## Auditor Utility

The `auditor/tag_auditor.go` utility subscribes to MQTT and flags timing anomalies:

- malformed payloads
- timestamp parsing failures
- high latency messages
- late arrivals against expected interval+tolerance
- sudden stutter deviations using sliding window behavior

Run example:

```bash
go run ./auditor -broker tcp://localhost:1883 -topic "#" -interval 1s -tolerance 600ms
```

## Dependencies

Primary runtime libraries:

- PLC drivers: `gologix`, `gos7`, `modbus`
- MQTT: `eclipse/paho.mqtt.golang`
- SQLite driver: `modernc.org/sqlite` (pure Go)
- Compression: `klauspost/compress` (zstd)
- Protobuf: `google.golang.org/protobuf`

## License

Internal use.