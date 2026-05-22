# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Repository Purpose

This is an architectural documentation repository for **AWX Messaging** — the asynchronous messaging standard for AZZAS 2154 microservices. It contains the canonical guideline and PR checklist that implementation teams must follow when integrating with the message broker platform.

- `guide-message-broker.md` — AWX Messaging Guideline v4 (21 sections, ~1,700 lines): the authoritative specification
- `PR.md` — 30-item checklist validating messaging PRs against this guideline

## Mandatory Tech Stack (defined in the guide)

| Concern | Technology |
|---|---|
| Runtime | .NET 10 (LTS) |
| Messaging library | MassTransit with RabbitMQ transport |
| Serialization | `System.Text.Json` — camelCase, UTC, ISO 8601 |
| Broker | RabbitMQ 3.13+ (`delayed_message_exchange`, `consistent_hash_exchange` plugins) |
| Database | PostgreSQL 16+ via EF Core 10 |
| ID generation | UUID v7 — `Guid.CreateVersion7()` |
| Resiliency | Polly v8 (`ResiliencePipeline`) |
| Observability | OpenTelemetry + Sentry |

## Architecture Overview

### Message Naming Convention
- **Events** (facts): `{domain}.{entity}.{past-participle}.{version}` — 4 parts, e.g. `checkout.order.created.v1`
- **Commands** (requests): `{domain}.{entity}.{action}.{past-participle}.{version}` — 5 parts, e.g. `invoice.invoice.issue.requested.v1`

### Core Layers

**Producer → MassTransit → RabbitMQ → Consumer**

1. **Producer**: calls `PublishAwx` / `SendAwx` with an `AwxMetadata` header record (tenant, brand, channel, correlation, user)
2. **MassTransit envelope**: adds UUID v7 `MessageId`, W3C Trace Context, `[MessageUrn]` routing
3. **RabbitMQ topology**: quorum queues for critical messages; classic queues for non-critical; DLX + parking-lot for undeliverables
4. **Consumer**: processes via `IConsumer<T>`; idempotency enforced by `InboxState` (30-min deduplication window); ACK only after DB commit
5. **Outbox/Inbox** (PostgreSQL): `OutboxMessage` + `OutboxState` for transactional publish; `InboxState` for duplicate suppression
6. **Shared package `Awx.Messaging`**: houses `AwxMetadata`, `AwxPublishExtensions`, `AwxHeadersValidationFilter`, `AwxResilientPublisher`, and Sentry filters (`SentryConsumeFilter`, `SentryPublishFilter`, `SentrySendFilter`, `FaultConsumeObserver`)

### Criticality Classification
- **Critical**: Outbox pattern (publish-after-commit atomicity) + quorum queues + DLQ + SAC or consistent-hash ordering
- **Non-critical**: Direct publish via `AwxResilientPublisher` (Polly) + classic queues; no ordering guarantee

### Ordering Strategies (when needed)
- **Single Active Consumer (SAC)**: one active instance per queue — simple, recommended default
- **Consistent Hash Exchange**: partition by entity-id across N parallel instances — for high-throughput ordered scenarios

### Observability Tags (standardized)
`messaging.awx.tenant`, `messaging.awx.brand`, `messaging.awx.channel`, `messaging.awx.correlation_id`, `messaging.awx.user_id`, plus standard OpenTelemetry semantic conventions for messaging.

## Working with This Repository

When updating the guide, ensure consistency across all 21 sections — naming rules (§4), topologies (§6), criticality (§7), publication strategy (§8–9), retry (§10), consumption (§11), idempotency (§12), ordering (§13), observability (§14–15), and configuration examples (§19–21).

When reviewing messaging PRs, cross-reference against `PR.md` — all 30 checklist items map directly to guide sections.
