---
description: Fixed bounds and timers for control sessions, SIP traffic, state capacity, controller leases and shutdown, for capacity planning and controller timeouts.
---

# Limits and Timers

Every queue, table and timer in sipbridge has an upper bound, so overload
leads to refused work instead of unbounded memory growth. The values are
compiled in unless a setting is named, and they are maximums: nothing is
allocated up front. The exact rules are in
[Protocol section 10](../spec/protocol.md#_10-bounds-scheduling-and-deadlines),
[Service runtime](../runtime.md), [Resident Memory core](../memory-core.md) and
[Binary Redis core](../redis-core.md).

## Control sessions

| Resource | Bound |
| --- | --- |
| Envelope size | 1 MiB maximum; can be negotiated down to 512 bytes |
| Reference and correlation strings | `[A-Za-z0-9_.:@+-]{1,96}` |
| Capabilities per `hello` | 32 |
| Time to send `hello` | 5 seconds |
| One control write, including waiting for the writer | 2 seconds |
| Heartbeat interval / timeout | 1 second / 6 seconds |
| Control sessions | 64 |
| Controller instance IDs remembered | 256 |
| Memory of a closed session's connection attempt, and of late replies | 5 minutes |
| Pending RPCs / total pending and remembered late replies per session | 4,096 / 8,192 by default. Set with `SIPBRIDGE_CONTROL_PENDING_LIMIT` and `SIPBRIDGE_CONTROL_RETAINED_LIMIT`. |

## Requests, decisions and commands

| Item | Bound |
| --- | --- |
| Time to answer a `request` with a decision | By default, 10 seconds from arrival for a fresh initial INVITE and 2 seconds otherwise. Set `SIPBRIDGE_INVITE_DECISION_TIMEOUT_MS` (1–30,000) and `SIPBRIDGE_DECISION_TIMEOUT_MS` (1–2,000). An expired decision produces `503`. |
| `remainingBudgetMs` | Up to 30,000 ms on a fresh initial INVITE presentation and on `requestDecision`. The stored procedure deadline governs each decision. Other ordinary requests are capped at 2,000 ms. |
| `remainingBudgetMs` for a `command` | 40,000 ms |
| `admission` block | 4 KiB |
| Error text in a stored command result | 4 KiB (memory state; longer text is truncated) |
| One `dialogEvent` delivery attempt | 2 seconds; retried with pauses growing from 1 to 10 seconds until its deadline |
| Forked answers to one outgoing INVITE | 16 dialogs |

## Public SIP

| Resource | Bound |
| --- | --- |
| SIP message | 64 KiB |
| Concurrent TCP/TLS connections (inbound and outbound) and tracked flows | 4,096 each by default, set with `SIPBRIDGE_FLOW_LIMIT` |
| UDP messages being handled or queued | 128 by default, set with `SIPBRIDGE_UDP_QUEUE_LIMIT`. Excess messages are dropped without blocking the reader |
| Concurrent control-directed SIP writes | 128 by default, set with `SIPBRIDGE_WRITE_LIMIT` |
| Unused outbound TCP/TLS connection | Closed 2 minutes after its operation's deadline |
| TLS versions | TLS 1.2 and later |

## State capacity

| Resource | Default | Setting |
| --- | --- | --- |
| Inbound and outbound contexts in Memory | 128 each | `SIPBRIDGE_MEMORY_MAX_GROUPS` (1 to 1,048,576) |
| Memory state plus room to finish accepted work | 1 GiB | `SIPBRIDGE_MEMORY_MAX_BYTES` (at least 8 MiB) |
| Controller processes with a lease in Memory | 1,024 | fixed |
| Pending REGISTER, SUBSCRIBE or fresh INVITE decisions per instance | 1,024 total and 128 per observed source address in each method's pool | `SIPBRIDGE_<METHOD>_PENDING_LIMIT` and `SIPBRIDGE_<METHOD>_SOURCE_LIMIT`, where `<METHOD>` is REGISTER, SUBSCRIBE, INVITE or OTHER |
| Waiting requests plus retained refusals from the controller path per instance | 2,048 for shared Redis calls, 4,096 in the resident domain | `SIPBRIDGE_REDIS_REFUSAL_LIMIT` and `SIPBRIDGE_RESIDENT_REFUSAL_LIMIT` |
| Retained refusals sipbridge generated before controller admission, per instance | 1,024 | `SIPBRIDGE_NATIVE_REFUSAL_LIMIT` in each domain |
| Memory records kept to recognize duplicate refused requests | 4,096 | `SIPBRIDGE_REFUSAL_RECEIPT_LIMIT` |
| Inbound and outbound call legs with Redis, per instance | 1,024 each | `SIPBRIDGE_REDIS_INBOUND_LIMIT` and `SIPBRIDGE_REDIS_OUTBOUND_LIMIT` |
| Outgoing requests outside a call with Redis, per instance | 512 | `SIPBRIDGE_REDIS_STANDALONE_LIMIT` |
| Redis records plus reserved room per context | 32 MiB | fixed |
| Local registrations in progress and subscriptions with Redis, per instance | 131,072 inbound contexts, 1 GiB | fixed |
| Controller processes admitted at once with Redis, per namespace | 1,024 | fixed |

Requests waiting for a decision count toward the inbound limit, so there is
room to keep them if the controller accepts. These limits govern new work.
Allow extra memory for the Go runtime, network buffers and Redis overhead.
See [State Backends](../guide/state-backends.md).

## Controller leases

| Timer | Value |
| --- | --- |
| Lease lifetime | 30 seconds |
| Lease renewal | By heartbeat, at most every 2 seconds per session |
| Lease end after a session closes or misses heartbeats | Immediate |
| Idle lease record (Redis, no calls) | Removed after 120 seconds |
| Local challenge policy lifetime | At most 60 seconds ahead |

## Shutdown

| Timer | Default | Setting |
| --- | --- | --- |
| Grace before listeners and idle streams close | 3 seconds | `--sip-withdrawal-grace` (0 to 60 s) |
| Total time until process exit | 65 seconds | `--sip-drain-timeout` (above the grace, at most 2 min) |
| Final completion reporting within the shutdown deadline | Up to 2 seconds | fixed |
| Drain tracking per connection / per process | 64 / 8,192 outstanding transactions | fixed |

## Credentials

| Item | Value |
| --- | --- |
| Certificate, key and token reload interval | 5 seconds |
| Bearer token length | 32 to 4,096 bytes |
