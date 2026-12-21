# Changelog

## Unreleased

- Draft JSON Schema 2020-12 protocol for versioned form definitions, submission upload and receipts, scoped server commands and command receipts.
- Pure Dart JSON wire models with immutable payloads, strict receipt correlation, and correction revision identity checks.
- Shared positive and negative interoperability fixtures and automated protocol and Dart checks.

- Scoped submission outbox and transport contracts with atomic receipt application and a bounded Dart synchronization coordinator. Coalesces concurrent triggers and distinguishes invalid responses, transport failures, storage failures and scope changes. Pending operations survive partial responses and retryable failures in the in-memory adapter tests.

The SDK remains in prerelease development. Persistent queues, command execution, platform storage, full form schema runtime validation, and backend adapters are planned work.
