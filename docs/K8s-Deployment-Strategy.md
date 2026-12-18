# K8s Deployment Strategy

This page defines the Kubernetes deployment model for both services, with emphasis on persistence, safety, and fleet scaling.

Related pages:

- [Polling Engine and Chunking Logic](./Polling-Engine-and-Chunking-Logic.md)
- [Manager and Worker Relationship and Cluster Config Division](./Manager-and-Worker-Relationship-and-Cluster-Config-Division.md)
- [Troubleshooting and Operations](./Troubleshooting-and-Operations.md)

## Objectives

1. Preserve configuration and queue state across restarts and reschedules.
2. Avoid multi-writer contention on embedded SQLite databases.
3. Support both single-worker and shard fleet topologies.
4. Provide standard health/readiness integration for orchestration.

## Helm Assets and Deployment Modes

Worker chart:

- [deploy/worker-chart/Chart.yaml](../deploy/worker-chart/Chart.yaml)
- [deploy/worker-chart/values.yaml](../deploy/worker-chart/values.yaml)
- [deploy/worker-chart/templates/deployment.yaml](../deploy/worker-chart/templates/deployment.yaml)
- [deploy/worker-chart/templates/statefulset-shard.yaml](../deploy/worker-chart/templates/statefulset-shard.yaml)
- [deploy/worker-chart/templates/pvc.yaml](../deploy/worker-chart/templates/pvc.yaml)
- [deploy/worker-chart/templates/service.yaml](../deploy/worker-chart/templates/service.yaml)
- [deploy/worker-chart/templates/shard-service.yaml](../deploy/worker-chart/templates/shard-service.yaml)

Manager chart:

- [deploy/manager-chart/Chart.yaml](../deploy/manager-chart/Chart.yaml)
- [deploy/manager-chart/values.yaml](../deploy/manager-chart/values.yaml)
- [deploy/manager-chart/templates/deployment.yaml](../deploy/manager-chart/templates/deployment.yaml)
- [deploy/manager-chart/templates/pvc.yaml](../deploy/manager-chart/templates/pvc.yaml)
- [deploy/manager-chart/templates/service.yaml](../deploy/manager-chart/templates/service.yaml)

Worker deployment mode selection is controlled by fleet.workerMode:

- standalone or managed: Deployment
- shard: StatefulSet

## Persistence Strategy

### Worker Persistence

Worker data is mounted at /data and stores:

- configuration database
- outbound queue database
- logs
- backup artifacts

In deployment mode, one PVC is mounted for the worker pod.
In shard mode, each replica gets its own per-pod PVC through volume claim templates.

### Manager Persistence

Manager persists fleet registry and auth/session data in its fleet database under /data.
Manager backup artifacts and logs are also persisted under /data.

## Safety Model for SQLite Workloads

### Single Worker Deployment

When running a single worker instance:

- replicas are fixed at 1
- strategy is Recreate

This avoids two pods writing the same SQLite files during rollouts.

### Shard Deployment

In shard mode each pod has isolated storage, so horizontal scale does not introduce shared SQLite contention.

Shard strategy characteristics:

- StatefulSet identity for stable pod naming
- dedicated queue storage per shard
- pod anti-affinity preference for host spread

## Service Exposure

### Worker Service

Non-shard mode creates a primary service for web UI access.
Shard mode uses shard-specific service templates.

### Manager Service

Manager service exposes the control plane HTTP interface and can run as ClusterIP or NodePort based on values.

## Health and Readiness

Both services expose:

- /health for liveness
- /ready for readiness

Readiness is database-aware and should be wired into probes exactly as chart templates define.

## Resource Sizing Guidance

Worker CPU drivers:

- polling rates and tag counts
- payload formatting mode
- backlog drain throughput during broker recovery

Worker memory drivers:

- in-memory state map cardinality
- in-flight publish buffers

Manager CPU and memory drivers:

- fleet size and heartbeat volume
- auth and API request concurrency
- cluster rebalance activity during topology changes

## Recommended Rollout Sequence

1. Deploy or upgrade manager first.
2. Deploy or upgrade workers.
3. Verify manager readiness, then worker readiness.
4. Confirm heartbeat population and config hash convergence in fleet UI.

## Upgrade and Rollback Playbook

### Upgrade

1. Push versioned images.
2. Run helm upgrade --install for manager chart.
3. Run helm upgrade --install for worker chart with desired worker mode.
4. Verify readiness and API health.

### Rollback

1. Helm rollback release.
2. Confirm pod restart and readiness.
3. Validate DB compatibility if rollback crosses schema boundaries.

## Secrets and Security

Sensitive values should be sourced from Kubernetes secrets and referenced by chart templates.

Typical secret-backed values:

- manager JWT secret
- machine API shared secret

## Example Topologies

### Site Pair, Managed Workers

- single manager deployment
- multiple worker deployments in managed mode

### High Throughput Cluster

- single manager deployment
- multiple shard worker StatefulSets with N replicas
- cluster template configuration maintained in manager
- automatic shard config division and push through heartbeat workflow

