# Changelog

## Unreleased

- Draft JSON Schema 2020-12 protocol for versioned form definitions, submission upload and receipts, scoped server commands and command receipts.
- Pure Dart JSON wire models with immutable payloads, strict receipt correlation, and correction revision identity checks.
- Shared positive and negative interoperability fixtures and automated protocol and Dart checks.

- Scoped submission outbox and transport contracts with atomic receipt application and a bounded Dart synchronization coordinator. Coalesces concurrent triggers and distinguishes invalid responses, transport failures, storage failures and scope changes. Pending operations survive partial responses and retryable failures in the in-memory adapter tests.

- Persistent submission outbox behavior over atomic scoped storage, versioned queue record serialization, durable attempt reservations, bounded exponential retry backoff with jitter, server retry hints and deliberate failed-record replacement. Disk-backed conformance tests exercise reopening and ambiguous receipt commits.

- Durable editable JSON submission drafts with secure SDK-generated UUIDs, optimistic editing, scoped pagination, explicit discard, atomic promotion and new operation IDs for deliberate correction and failed-record replacement. The prerelease persistence contract now includes draft storage operations.

The SDK remains in prerelease development. Production encrypted platform storage, lifecycle timers, command execution, full form schema runtime validation, and backend adapters are planned work.
