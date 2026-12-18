# Polling Engine and Chunking Logic

This page explains how the worker polling subsystem schedules PLC reads, batches requests for throughput, and propagates quality state to downstream MQTT publishing.

Related pages:

- [K8s Deployment Strategy](./K8s-Deployment-Strategy.md)
- [Manager and Worker Relationship and Cluster Config Division](./Manager-and-Worker-Relationship-and-Cluster-Config-Division.md)
- [Troubleshooting and Operations](./Troubleshooting-and-Operations.md)

## Polling Architecture

The gateway builds pollers from applied configuration and runs each poller as a long-lived goroutine.

Core responsibilities:

1. Establish protocol connection to PLC endpoint.
2. Execute periodic reads for enabled tags.
3. Write latest value and status into the in-memory state store.
4. Recover cleanly from transient and hard connection failures.

Primary implementation references:

- [worker/gateway.go](../worker/gateway.go)
- [worker/poller_ab.go](../worker/poller_ab.go)
- [worker/poller_s7.go](../worker/poller_s7.go)
- [worker/poller_modbus.go](../worker/poller_modbus.go)
- [worker/state.go](../worker/state.go)

## Scheduling Model

### Effective Scan Rate Bucketing

For each configured PLC, tags are grouped by effective scan rate and each rate bucket gets a dedicated polling goroutine.

Effective rate rules:

- If PLC useMasterRate is enabled, all tags use masterRateMs.
- Otherwise, each tag uses its own scanRateMs.
- Rate floor is enforced at 50 ms.

Practical result:

- One PLC can run multiple concurrent poll loops, each optimized for its own interval group.

### Poll Loop Lifecycle

Each poller follows this sequence:

1. Connect to target PLC.
2. On connect failure, mark bucket tags as bad and retry after 5 seconds.
3. Start ticker at configured interval.
4. Execute batch read/decode on each tick.
5. Update state as good or bad per tag.

Connection-like errors immediately break the inner loop so reconnect can occur quickly.

## State Contract Between Pollers and MQTT Agents

Pollers do not publish MQTT directly. They update a shared sharded state map keyed as:

- plcName::tagAddress

Stored payload:

- Value as interface
- Status as good, bad, or unknown

This separation keeps polling deterministic while allowing MQTT agents to run independent publish cadence and on-change logic.

## Allen-Bradley Poller Behavior

### Batching and Chunk Size

AB polling uses chunked bulk ReadMap operations.

Chunk size:

- 100 tags when large forward open is enabled.
- 20 tags otherwise.

Connection size:

- 4000 bytes with large forward open.
- 508 bytes otherwise.

### Degradation Strategy

If a chunk bulk read fails:

- Connection-class failure: reconnect immediately.
- Non-connection failure: degrade to per-tag fallback reads for that chunk.

Fallback reads allow partial progress and preserve continuity for healthy tags.

## Siemens S7 Poller Behavior

### Address Parsing and Normalization

Supported forms include DB, marker memory, and I/O styles:

- DBx,typeOffset.bit
- M/MB/MW/MD/MR
- I/Q with B/W/D prefixes and bit forms

Addresses are normalized into area, db, offset, bit, word length, and decode type.

### AGReadMulti PDU Batching

S7 batch defaults:

- Default PDU batch size: 20
- Minimum batch size: 1

When PDU-size exceed errors occur, batch size halves and poller reconnects using smaller batch composition.

String tags are handled in dedicated requests to accommodate variable payload length handling.

## Modbus TCP Poller Behavior

The Modbus poller precomputes contiguous block reads from tag addresses and data types.

Key optimizations:

- Tag parsing supports legacy numeric and explicit prefixed addressing.
- Tags are grouped by table type (coils, discrete inputs, input registers, holding registers).
- Greedy block packing minimizes round trips while respecting protocol read limits.

Register payloads are decoded by configured data type, including string extraction modes.

## Error Classification and Recovery

A shared connection error classifier drives fast reconnect behavior across protocol pollers.

Typical reconnect triggers:

- timeout
- EOF
- connection reset
- broken pipe
- closed network connection

Non-connection read/decode faults mark tag bad but keep loop alive for next tick.

## Data Quality Semantics

Status values:

- good: most recent read/decode succeeded
- bad: most recent operation failed
- unknown: no successful read yet

Downstream effect in MQTT agent:

- bad transitions are published as state changes.
- good recovery resumes regular interval/on-change publishing.

## Tuning Guidance

1. Keep scan rates realistic for PLC/network limits, especially under high tag counts.
2. Enable AB large forward open only when device/network path supports it reliably.
3. For S7, persistent PDU exceed events indicate too much read density per cycle.
4. For Modbus, group registers contiguously in PLC memory design where possible.

