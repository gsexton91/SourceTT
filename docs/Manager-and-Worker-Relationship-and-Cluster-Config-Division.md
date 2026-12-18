# Manager and Worker Relationship and Cluster Config Division

This page documents the control-plane contract between manager and worker services, including heartbeat, adoption, config push, and shard configuration division.

Related pages:

- [Polling Engine and Chunking Logic](./Polling-Engine-and-Chunking-Logic.md)
- [K8s Deployment Strategy](./K8s-Deployment-Strategy.md)
- [Troubleshooting and Operations](./Troubleshooting-and-Operations.md)

## System Roles

### Worker Role

The worker is the edge execution plane.

Responsibilities:

1. Poll PLCs and maintain in-memory tag state.
2. Publish MQTT payloads and manage Store and Forward.
3. Persist local configuration and metadata.
4. Emit periodic heartbeat and diagnostics to manager.

Primary implementation:

- [worker/fleet.go](../worker/fleet.go)
- [worker/main.go](../worker/main.go)

### Manager Role

The manager is the fleet control plane.

Responsibilities:

1. Track managed workers and pending workers.
2. Authorize adoption and role-based user access.
3. Queue and enforce configuration updates.
4. Orchestrate cluster templates and shard config distribution.

Primary implementation:

- [manager/fleet.go](../manager/fleet.go)
- [manager/main.go](../manager/main.go)
- [manager/auth.go](../manager/auth.go)

## Worker Identity Model

Worker identity state is persisted in worker metadata:

- worker_id: stable device identifier
- worker_name: friendly name
- join_id: adoption state token

Managed-mode behavior is derived from manager URL plus join state, not from static deployment labels alone.

## Heartbeat Contract

Worker sends periodic heartbeat payloads including:

- worker identity
- config hash
- bad tag count
- queue metrics
- optional tag status map

Manager processes each heartbeat and returns control directives:

- ok
- send_config
- pending_approval
- adopted
- unrecognized

This response may also include:

- worker name override
- pushed config payload
- diagnostic stream control flags

## Adoption Workflow

### Initial Contact

When worker is unknown to manager:

1. manager requests config upload
2. worker uploads current config
3. manager stores worker as pending

### Operator Approval

Operator adopts pending worker through manager UI/API.
After adoption, worker receives managed-state response and manager-controlled config lifecycle begins.

## Config Hash and Drift Control

Worker computes and reports a compact config hash.
Manager uses hash for convergence detection and config push acknowledgement.

Behavioral outcomes:

- hashes match: worker is converged
- hashes differ with pending push: manager re-sends target config
- hashes differ without pending push: manager can treat as rogue local drift and demote to pending/re-adoption path

## Config Push Lifecycle

Manager enqueues pending config per worker.
Worker receives pushed config via heartbeat response and applies it locally.
After apply, worker reports new hash and manager clears queued push when matched.

## Cluster Template and Division Model

Cluster support uses a template-plus-shards model.

### Cluster Entities

- template node: is_cluster equals true
- shard workers: regular workers assigned by cluster_id

Template contains the source full configuration set. Shard workers receive divided sub-configs.

### Division Trigger Events

Re-division is triggered when:

1. cluster template config changes
2. worker assigned to or removed from cluster
3. shard worker returns online
4. shard worker drops offline

### Division Algorithm

Manager computes PLC weights and distributes PLCs using a greedy least-loaded bin-packing approach.

Weight formula:

W_PLC = sum over enabled tags of (1000 / scanRateMs) times (1 + numberOfAgents)

Algorithm outline:

1. compute per-PLC weights
2. sort PLCs descending by weight
3. sort workers deterministically
4. assign each PLC to currently least-loaded shard
5. rebuild per-shard app config

Per-shard agent mapping is rebuilt so each shard retains only mappings for PLCs assigned to that shard.

## MQTT Client Identity in Divided Configs

When manager generates shard configs, it appends shard worker identity to base client ID to reduce broker session collisions across replicas.

## Diagnostics Streaming Relationship

Manager activates short-lived diagnostic windows for the currently viewed worker or cluster.
Worker streams narrowed tag-status payloads during active windows.

For cluster views, manager aggregates child shard diagnostics into one composite response.

## Security Boundaries

### Human Control Plane

Manager UI and admin endpoints require session authentication with role checks.

Role hierarchy:

- viewer
- editor
- admin

### Machine-to-Machine Plane

Worker-manager fleet endpoints use structured payloads and can enforce shared API secret validation.

## Data Flow Summary

1. worker polls PLC and updates state
2. worker publishes to broker and tracks queue metrics
3. worker heartbeats to manager
4. manager returns control instructions
5. worker applies config and reports converged hash
6. manager orchestrates ongoing cluster division as topology changes

## Source References

- [shared/models.go](../shared/models.go)
- [worker/fleet.go](../worker/fleet.go)
- [worker/main.go](../worker/main.go)
- [manager/fleet.go](../manager/fleet.go)
- [manager/main.go](../manager/main.go)
- [manager/auth.go](../manager/auth.go)
