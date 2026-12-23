# Changelog

## Unreleased

- Draft JSON Schema 2020-12 protocol for versioned form definitions, submission upload and receipts, scoped server commands and command receipts.
- Pure Dart JSON wire models with immutable payloads, strict receipt correlation, and correction revision identity checks.
- Shared positive and negative interoperability fixtures and automated protocol and Dart checks.

- Scoped submission outbox and transport contracts with atomic receipt application and a bounded Dart synchronization coordinator. Coalesces concurrent triggers and distinguishes invalid responses, transport failures, storage failures and scope changes. Pending operations survive partial responses and retryable failures in the in-memory adapter tests.

- Persistent submission outbox behavior over atomic scoped storage, versioned queue record serialization, durable attempt reservations, bounded exponential retry backoff with jitter, server retry hints and deliberate failed-record replacement. Disk-backed conformance tests exercise reopening and ambiguous receipt commits.

- Durable editable JSON submission drafts with secure SDK-generated UUIDs, optimistic editing, scoped pagination, explicit discard, atomic promotion and new operation IDs for deliberate correction and failed-record replacement. The prerelease persistence contract now includes draft storage operations.

- Scoped incremental form catalog with durable opaque cursors, immutable historical definitions and archive, deletion and revocation states. New upload operations validate against their pinned Draft 2020-12 response schema with synchronous local reference resolution. The persistent adapter contract now includes definition cache and catalog state.

- Scoped reference dataset manifests, resumable item pagination, stable IDs, immutable version retention, availability notices, offline search and membership validation for single and multiple selections against pinned dataset bindings. Queue eligibility also accounts for complete authorized dataset dependencies.

- Stream-based upload activity and durable scoped queue snapshots, including ready/retry/blocked counts, paginated operation failure details, last committed acceptance time, retry deadline refresh and value-free diagnostic projections. The persistence adapter contract now includes scoped commit notifications and aggregate status reads.

- Durable scoped server command coordinator, immutable command ledger, exact partial receipt acknowledgement echoes, local acknowledged JSON payload deletion and automatic pinned form retention. Return-to-draft supports review metadata, original-version snapshot recovery and correction resubmission. Purged operations retain minimal identity and receipt metadata.

- Scoped command history and live execution progress, aggregate open-review and pending-acknowledgement counts, and durable cancellation of unexecuted commands. The additive cancellation action preserves applied effects and supports earlier command ledger records.

- Native SQLCipher persistence with per-scope key provisioning, indexed catalogs and queues, atomic transactions, recoverable exclusive database ownership and a Flutter secure-storage wrapper. Native process termination and Flutter wrapper tests are included.

- Scoped encrypted attachment imports, bounded resumable chunks, immutable SHA-256 manifests and scanner-confirmed attachment dependencies. Includes never-attempted submission recovery, reference-aware local retention and transactional SQLite schema version 2 migration.

- Dependency-ordered synchronization passes, automatic foreground scheduling, connectivity and app lifecycle events, authentication refresh gates, server retry hints and a scope-checked bounded Flutter background-worker helper. Dataset downloads prioritize versions required by available forms and retained work.

- Native HTTP transport package with authenticated v1 routes, standard TLS validation, redirect refusal, bounded bodies, deadline cancellation, sanitized errors, retry hints and loopback transport tests.

- Independent loopback reference server with SQLite-backed scoped enrollment, immutable versions, scoped cursors, authoritative JSON Schema and reference selection validation, durable receipt replay and a real encrypted SDK offline/reconnect integration test. Return-to-draft and deletion commands now support durable receipt echoes, correction revision history and an additive reference-database upgrade. Withdrawal and scanned attachments remain follow-on work.

- GadaInfo-specific user-session enrollment adapter with durable client-generated identity, idempotent registration, scoped token refresh, capability negotiation, explicit revocation recovery, and Flutter secure installation credentials with exclusive ownership. The shared bounded HTTP transport preserves typed renewal failures.

- Explicit receipt-preserving local purge for current acknowledged responses. Protects pending work and open corrections, and shares atomic attachment cleanup with server-issued deletion commands.

- Independent Flutter field collection example with a fictional JSON Schema, reproducible screenshot captures and end-to-end widget coverage against the local reference API.

The SDK remains in prerelease development. Physical mobile-device storage and OS job execution verification, cross-device command lifecycle, cross-platform schema conformance, and backend adapters are planned work.
