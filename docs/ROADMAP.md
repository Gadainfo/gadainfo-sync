# GadaInfo Sync SDK roadmap

## Objective

Build a small, open-source, offline-first SDK for collecting JSON responses against versioned JSON form definitions. It should work with GadaInfo and independently operated backends. The existing GadaInfo Flutter app will be the first production consumer and a feedback kiosk will be the second. Future browser and Node.js SDKs should use the same language-independent protocol.

Open-source work is developed on feature branches, reviewed in pull requests, and released with documented compatibility guarantees. Keep an item open until its behavior is verified. The public project contains the protocol, SDKs, sample backend and fictional examples. GadaInfo's commercial backend and customer applications consume the published packages.

## Architecture

| Component | Purpose |
| --- | --- |
| `protocol` | Versioned JSON Schema 2020-12 contracts, interoperability fixtures and documentation |
| `gada_sync_core` | Pure Dart protocol and synchronization orchestration, with replaceable storage and transport interfaces |
| `gada_sync_sqlite` | Native SQLCipher persistence, indexed transactions and recoverable scoped database ownership |
| `gada_sync_flutter` | Device-bound key provider, attachment storage, connectivity and lifecycle integration |
| `gada_sync_http` | Native HTTP transport for the public synchronization protocol |
| `gada_sync_gadainfo` | GadaInfo authentication and installation enrollment adapter |
| Reference server | Independently runnable implementation of the protocol for developers and conformance tests |
| `@gadainfo/sync` | Later TypeScript implementation for browser and Node.js with environment-specific storage |

The protocol pulls definitions and reference datasets, uploads submissions, and delivers explicit commands. A correction can retrieve a single authorized submission and its required definition. Applications own UI design and may interpret an optional custom UI schema. JSON Schema defines response validation, with the JSON Schema dialect stated explicitly. Keep network and storage adapters replaceable. Offline collection must remain usable after process termination and prolonged loss of connectivity.

## Phase 1 — Protocol and repository foundation

- [x] Agree on unidirectional data submission, definition download and narrowly scoped server commands.
- [x] Select JSON Schema Draft 2020-12 for protocol and form response schemas.
- [x] Initialize a separate local repository and contribution process. Proposed licence is Apache-2.0.
- [x] Establish the public [GitHub organization](https://github.com/Gadainfo) and [repository](https://github.com/Gadainfo/gadainfo-sync), protected main branch, required PR checks, private vulnerability reporting and release policy. The initial maintainer model and path to independent review are documented in `GOVERNANCE.md`.
- [x] Create a canonical protocol schema for versioned form definitions, submission batches, per-record receipts, server commands and command receipts. See `protocol/v1/sync.schema.json`.
- [x] Add interoperable positive and negative JSON fixtures, schema validation and CI. The local `tools/check_protocol.py` check passed against six positive messages, five shared negative fixtures and additional invalid cases. CI workflow prepared for the first PR.
- [x] Add pure Dart models and verify acknowledgment correlation, partial results, replay and command parsing. Static analysis and 19 Dart tests passed locally.
- [x] Merge the [initial protocol PR #1](https://github.com/Gadainfo/gadainfo-sync/pull/1) after its required checks passed and the maintainer authorized merging.
- [ ] Verify interoperability of the draft protocol with the real GadaInfo backend and Flutter adapters during integration.

## Phase 2 — Reliable Dart engine

- [x] Define scoped submission storage and transport interfaces with explicit atomic receipt transactions and an exclusive upload-session contract. See `docs/SUBMISSION_SYNC.md`.
- [x] Persist immutable caller-provided client record and operation IDs before upload and reject changed payloads under the same ID. The persistent outbox tests verify idempotent enqueue and reopening from disk.
- [x] Create SDK-generated client/operation IDs at draft creation and deliberate resubmission. Random UUIDv4 identifiers are persisted at draft creation. Correction and replacement drafts preserve the client ID and reserve a fresh operation ID.
- [x] Persist queued revisions, current/history identity and verified receipt state through the core storage contract. Preserve failed operations and accepted revision history.
- [x] Implement durable draft creation and editing separately from queued operation snapshots. Atomic promotion, optimistic editing, restart recovery, scoped listing and discard are covered by disk-backed tests. See `docs/PERSISTENT_OUTBOX.md`.
- [x] Implement a bounded upload pass with explicit transport deadline and throttling/retry hints. The coordinator exposes a confirmed transaction outcome and handles missing, rejected and invalid responses.
- [x] Persist retry eligibility and attempt reservations before network I/O, with capped exponential backoff, jitter, server retry hints and explicit failed-record replacement. See `docs/PERSISTENT_OUTBOX.md`. All 52 Dart tests and independent protocol/schema checks passed locally, including 14 outbox tests.
- [x] Invoke the coordinator from Flutter lifecycle and connectivity scheduling, with coalescing, retry deadlines and credential refresh gates. See [synchronization lifecycle](SYNC_LIFECYCLE.md).
- [x] Implement bounded native HTTP requests, deadline cancellation, scoped credential callbacks, redirect refusal and retry hints. Verify request routing and lost-reply replay with loopback HTTP tests. See [HTTP transport](HTTP_TRANSPORT.md).
- [x] Handle partial batch acceptance, lost replies, malformed or mismatched acknowledgments and repeated passes. Tests simulate a restarted coordinator using retained outbox state and a lost local commit confirmation. Missing acknowledgement keeps the record pending.
- [x] Exercise real temporary disk-backed queue serialization and process-equivalent reopen tests with a reference test adapter.
- [x] Exercise actual child-process termination using encrypted native storage, including lock release, rollback of an incomplete transaction and recovery of a durably reserved upload attempt. Mobile process lifecycle verification remains open in Phase 4.
- [x] Download form definitions incrementally and cache historical versions while drafts or queued records need them. Scoped cursor commits, immutable versions, archive/deletion/revocation and stale-page recovery are verified using the disk-backed adapter. See `docs/FORM_CATALOG.md`.
- [x] Validate new queued JSON responses against pinned Draft 2020-12 schemas. Self-contained references resolve locally and unresolved references fail closed. Optional UI metadata remains application-owned.
- [ ] Run full supported JSON Schema conformance and adversarial schema tests across supported platforms, and implement authoritative server validation during API integration.
- [x] Support versioned reference datasets with stable IDs, bounded resumable downloads, version retention and dataset availability notices. Offline search and selected-ID validation are implemented against complete pinned versions; see `docs/REFERENCE_DATASETS.md`.
- [x] Expose stream-based sync state, pending counts, per-item failure details, durable last accepted time and value-free diagnostic projections. Committed changes and retry deadlines refresh the scoped status stream. See `docs/SYNC_STATUS.md`.
- [x] Add deterministic test transport/outbox adapters and verify coalescing within one coordinator and exclusive sessions across multiple coordinators sharing a store. Static analysis and all 38 Dart tests passed, including 19 coordinator tests. [Coordinator PR #5](https://github.com/Gadainfo/gadainfo-sync/pull/5) merged after both CI checks passed.
- [x] Run a real encrypted SQLite-to-HTTP offline/reconnect journey with the independent local reference server. Verify receipt-driven payload purge and durable replay.
- [x] Extend the native reference-server conformance journey through authorized snapshot recovery, correction resubmission and local deletion with durable server history.
- [ ] Expand fault-injection tests for withdrawal, scanner-confirmed attachments and GadaInfo server adapters.

## Phase 3 — Server commands and review lifecycle

- [x] Durable scoped command outcomes and acknowledgement outbox commit atomically with local effects. Duplicate delivery, lost acknowledgements, partial echoes and ambiguous commits are covered by disk-backed tests. See `docs/SERVER_COMMANDS.md`.
- [x] Bind SDK command transport and storage to the same scope, reject changed content under a command ID and validate known record identity and expected revision.
- [ ] Enforce authenticated server-derived organization, principal and installation authorization in the actual GadaInfo API and adapters.
- [x] Local-only deletion of a matching current acknowledged revision preserves its receipt and operation metadata and protects unsent edits. Authorized revocation and cross-device lifecycle policy remain follow-on work.
- [x] Apply pinned form retention to accepted JSON payloads inside the verified receipt transaction and preserve receipt identity.
- [x] Delete unreferenced local attachment content on explicit draft discard and verified record purge. Preserve verified media identities and referenced files in native encrypted storage. Physical flash erasure and authorized removal of inaccessible caches remain platform work.
- [x] Return-to-draft includes reason, affected JSON Pointer fields and due date, retaining the original form version. A narrowly scoped authorized snapshot can recover a purged or unavailable local payload. Server-side revision history remains part of API integration.
- [x] Resubmit corrections under the same record ID with a fresh operation ID, return command ID and expected base revision. Local stale commands and overlapping drafts are protected; accepted revisions are acknowledged individually.
- [x] Implement durable withdrawal of unexecuted commands, including pre-delivery cancellation, deferred targets, simultaneous target delivery, acknowledgement races and backward-compatible ledger reads. Protect applied effects and collector edits. See `docs/SERVER_COMMANDS.md`.
- [ ] Coordinate multiple devices, reassignments, cancellation of applied corrections and authoritative stale-revision enforcement in the server integration. Local overlap, replay, unexecuted withdrawal and stale-record protection are tested.
- [ ] Add authorized form archive and refresh, dataset refresh, approval/lock and access revocation commands only after their semantics are defined and tested.
- [x] Expose local command outcome history, scoped status streams, open review draft counts, pending acknowledgement counts and command coordinator phases for application review and status UI. The server-side administrator activity view remains part of Phase 5.

## Phase 4 — Flutter integration package

- [x] Implement encrypted native SQLCipher storage, scoped key provisioning, indexed atomic transactions and Flutter secure-key provider. The first versioned schema rejects unsupported upgrades. Native process-kill recovery and simulated disk-full classification verified. See `docs/ENCRYPTED_STORAGE.md`.
- [ ] Verify Android/iOS device credential behavior, backup exclusion, mobile storage exhaustion and future schema/key upgrades before production migration.
- [x] Implement attachment queue with stable IDs, encrypted chunk BLOBs, SHA-256 integrity, bounded resumable transfers, scan-state gating, retry scheduling, rejected-file recovery, and receipt-driven retention. Core and native storage tests verify resumed transfers against fictional transports. See `docs/ATTACHMENTS.md`.
- [x] Implement binary attachment HTTP chunk transfer with immutable manifest inspection and bounded request/response handling.
- [x] Implement GadaInfo backend staged media expiry, resumable chunk replay, quota-aware private storage, ClamAV verification and originally enrolled installation correction references. Verified locally against the real Core API and a real ClamAV daemon using fictional content.
- [ ] Support authorized attachment restoration on a newly assigned device; verify customer-owned storage and deployment behavior.
- [x] Integrate connectivity and app lifecycle events, automatic foreground sync and the scope-checked one-pass background worker helper. Distinguish connectivity hints from server reachability. Document Android and iOS constraints.
- [x] Prioritize resumable reference dataset downloads for available forms and pinned local work. Test reconnect, overlapping triggers, pause/resume, credential refresh and server retry hints, plus encrypted background-worker ownership.
- [ ] Register and verify OS-dispatched background jobs in the actual Android and iOS host apps.
- [ ] Add tests for crash/restart, overlapping triggers, switching organizations, logout, expired tokens, revoked credentials, partial uploads and offline drafts.
- [ ] Test on physical Android and iOS devices with intermittent networks, slow links, and several days offline. Measure transferred bytes, memory and battery use.

## Phase 5 — GadaInfo API and adapter

- [x] Implement the initial versioned sync API in `gadainfo-backend` with scoped form and dataset catalogs, pinned submission validation and replay, correction/deletion commands, durable acknowledgements and resumable private media. Verified in the development backend with isolated real services.
- [ ] Verify compatibility during rollout, including customer-owned storage and supported collection dependencies.
- [x] Implement user-session installation enrollment, renewal, revocation and scoped server-side tenant, form, permission and entitlement checks in the development backend.
- [ ] Define and verify scoped unattended kiosk enrollment.
- [x] Implement durable server operation deduplication, revision checks, scoped command dispatch, receipts and submission revision history for original-installation review in the development backend.
- [ ] Complete review withdrawal, reassignment and cross-device reconciliation, and verify storage routing during deployment.
- [x] Implement the reusable `gada_sync_http` native endpoint adapter with scoped token callbacks and configurable base URL, with no embedded keys.
- [x] Implement the GadaInfo-specific native authentication and enrollment adapter, durable idempotent registration and revocation, short-lived scoped token renewal, capability negotiation and Flutter secure installation storage. Local adapter tests and isolated development API verification cover the lifecycle.
- [ ] Integrate the host application's actual sign-in/refresh, logout and recovery UI with the adapter; verify deployed and mobile-device behavior.
- [ ] Add dashboard controls for returning submissions, review reasons, command delivery status, retention policies and device scope. Preserve submitted revisions and reflect review state in analytics appropriately.
- [x] Verify form closure revocation, original-installation corrections, local deletion command acknowledgement, attachment expiry and stable server response identity through the development Core API with fictional records.
- [ ] Verify full form deletion and retention lifecycle, customer-owned storage, Flutter migration and deployed API compatibility.

## Phase 6 — Replace existing Flutter synchronization

- [x] Audit the existing client storage and confirm the production migration strategy. The new GadaInfo mobile client starts with a fresh account/installation store because the new backend has no existing mobile users.
- [x] Use a fresh SDK store for the first new-backend mobile release. Historic application data is outside this initial deployment scope by maintainer decision. Subsequent SDK updates must retain encrypted drafts, receipts and attachment identities.
- [x] Switch the mobile client’s form catalog, draft saving, submission queue, synchronization status, media and retention to SDK entry points. The fictional local Flutter-to-development-API journey verifies durable offline reopening and same-record revision receipts. Physical-device and deployed verification remain open.
- [x] Expose returned responses in the mobile submission list, reviewer reason, due date, marked questions and resubmission using the original pinned form and client identity. Local journey verifies a correction after receipt-driven payload purge.
- [x] Run the Flutter host against isolated Core/Tenant APIs, with fictional offline draft and photo, durable reopen, receipt-driven purge, authorized correction and deletion. Refresh the user guide for these flows.
- [ ] Release to staging with migration rehearsal and monitor a staged rollout.

## Phase 7 — Independent adoption and release

- [x] Create an independent local reference server for scoped enrollment, versioned JSON form and dataset catalogs, schema and dataset validation, durable submission deduplication and receipts. See the [reference server quickstart](../reference_server/README.md).
- [x] Implement return-to-draft and deletion commands, durable exact command receipts, scoped correction revision checks and retained server history in the local reference server.
- [ ] Implement command withdrawal, applied-review closing, cross-device reassignment and scanner-confirmed attachments in the reference server.
- [ ] Provide a custom Flutter collection example with fictional JSON schemas and the independent backend.
- [ ] Publish protocol conformance fixtures, architecture, quickstart, troubleshooting, API docs and contribution templates. Include safe defaults and observable failure states.
- [ ] Review dependency licences, security model, supply chain, accessibility of sample UI and support expectations. Obtain maintainer review before a public package release.
- [ ] Release versioned packages to pub.dev under an organization-controlled verified publisher. Publish release notes and compatibility guidance.
- [ ] Document sector-neutral SDG relevance, deployment independence and demonstrated reliability for open-source grant and digital public good applications.
- [ ] Plan a TypeScript SDK covering browser IndexedDB and Node.js storage, sharing protocol conformance fixtures. Preserve platform-appropriate credentials, media and scheduling behavior.

## Phase 8 — GadaPulse

- [ ] Provision a fictional customer feedback project, form, branch/terminal configuration, NPS indicator, dashboard, alerts and agent through GadaInfo.
- [ ] Create an offline-first Flutter kiosk with neutral NPS ratings, attention animation, anonymous submission and QR collection flow. Use scoped device authorization and immediate local retention cleanup after verified acknowledgment.
- [ ] Verify end-to-end behavior across multiple simulated locations, network outages, repeated taps, re-enrollment and review permissions.

## Release gates

The SDK is ready for a public first stable release when the independently operated server and GadaInfo both pass protocol conformance and fault-injection tests, durable storage has been exercised on actual devices, the legacy Flutter migration preserves pending data, and documentation allows a developer to integrate a custom JSON form without relying on GadaInfo. Each future protocol change receives a compatibility assessment and a reviewed PR.
