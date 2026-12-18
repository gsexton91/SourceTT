# Troubleshooting and Operations

This page is an operator runbook for diagnosing and resolving worker and manager issues in production.

Related pages:

- [Polling Engine and Chunking Logic](./Polling-Engine-and-Chunking-Logic.md)
- [K8s Deployment Strategy](./K8s-Deployment-Strategy.md)
- [Manager and Worker Relationship and Cluster Config Division](./Manager-and-Worker-Relationship-and-Cluster-Config-Division.md)

## Rapid Triage Checklist

1. Verify pod status and restart counts.
2. Verify liveness and readiness endpoints.
3. Verify database mount and write permissions.
4. Check worker heartbeat flow in manager UI.
5. Check queue growth versus drain behavior.

## Health Endpoints

Worker endpoints:

- /health
- /ready

Manager endpoints:

- /health
- /ready

Readiness failures generally indicate database reachability or file permission issues.

## Logging and Diagnostics

### Worker Logging

Worker logs are emitted to stdout and to rotating daily files in LOG_PATH.

Useful APIs:

- /api/logs
- /api/logs/view
- /api/status

### Manager Logging

Manager logs are emitted to stdout and to daily files in LOG_PATH.

Useful APIs:

- /api/system/logs
- /api/system/logs/view
- /api/fleet/worker-logs
- /api/fleet/worker-logs/view

## PLC Polling Failures

### Allen-Bradley

Symptoms:

- sustained bad tag status
- repeating reconnect loops

Checks:

1. Verify host reachability from pod network namespace.
2. Verify route path and slot mapping.
3. Validate large forward open compatibility if enabled.

### Siemens S7

Symptoms:

- AGReadMulti errors
- repeated reconnect cycles

Checks:

1. Verify rack and slot values.
2. Verify connection type.
3. Validate address syntax and datatype compatibility.
4. Watch for PDU exceed errors indicating batch-size pressure.

### Modbus TCP

Symptoms:

- register decode errors
- nil values on specific tags

Checks:

1. Validate address family and base index assumptions.
2. Validate datatype suffix and string format usage.
3. Confirm endianness expectations with PLC register layout.

## MQTT and Store and Forward Issues

### Broker Outage Behavior

With Store and Forward enabled:

- outgoing publishes are persisted and drained after reconnect

Without Store and Forward:

- publishes are fire-and-forget and may be lost during outages

### Duplicate Message Expectation

Batch acknowledgement uses QoS 1 sentinel semantics. This prevents silent loss at the worker boundary, but duplicates are still possible in edge disconnect timing.

### Queue Growth and Trimming

Queue growth is expected when broker is unavailable. If queue cap is exceeded, oldest batches are trimmed.

Operator actions:

1. Confirm broker availability and auth.
2. Confirm queue growth rate versus expected publish load.
3. Increase queue cap only with adequate disk sizing.

## Fleet Adoption and Heartbeat Issues

Symptoms:

- worker remains pending
- worker repeatedly flips managed and unrecognized
- pushed config not converging

Checks:

1. Confirm MANAGER_URL and network route.
2. Confirm optional API secret alignment between manager and worker.
3. Verify worker identity metadata continuity.
4. Verify config hash convergence from heartbeat stream.

If local edits cause hash divergence on managed workers, manager can demote the node and require re-adoption.

## Backup and Restore Operations

Worker and manager both support backup management through HTTP APIs and UI operations.

Restore behavior is restart-based:

1. DB file replacement is performed.
2. Process exits.
3. Orchestrator restarts container with restored state.

Operational precautions:

1. Ensure sufficient free disk before backup creation.
2. Validate backup retention policies.
3. Plan a short service interruption window for restore procedures.

## Kubernetes Runbooks

### Inspect Health

Use standard kubectl diagnostics:

1. get pods
2. describe pod
3. logs

### Validate Volume Mount

Confirm /data exists and is writable inside containers.

### Validate Probe Integration

Ensure charts are still using /health and /ready endpoints and probe timing values match your environment latency.

### Rollout Validation

After upgrade:

1. manager ready
2. workers ready
3. heartbeats flowing
4. no sustained queue growth unless broker outage exists

## Performance and Stability Playbook

If backlog increases or latency rises:

1. Reduce non-critical publish rates.
2. Prefer on-change mappings where acceptable.
3. Review scan-rate aggressiveness for high-cardinality PLCs.
4. Verify broker throughput and acknowledgement latency.

If reconnect storms occur:

1. Verify network path stability and firewall idle timeouts.
2. Verify PLC-side session limits and CPU load.
3. Inspect DNS and service endpoint consistency in cluster.

## High-Value Source References

- [worker/main.go](../worker/main.go)
- [worker/gateway.go](../worker/gateway.go)
- [worker/agent_mqtt.go](../worker/agent_mqtt.go)
- [worker/queue.go](../worker/queue.go)
- [worker/db.go](../worker/db.go)
- [manager/main.go](../manager/main.go)
- [manager/fleet.go](../manager/fleet.go)
- [manager/auth.go](../manager/auth.go)

