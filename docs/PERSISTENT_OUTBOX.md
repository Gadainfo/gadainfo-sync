# Persistent submission outbox and retry scheduling

`PersistentSubmissionOutbox` implements the core queue behavior using a replaceable `SubmissionQueuePersistence` adapter. The core remains platform independent and uses a Dart JSON Schema validator for pinned response schemas. The native SQLCipher and Flutter storage packages provide encrypted SQLite, crash-recoverable store ownership and short data transactions. The disk-backed tests in this repository use temporary fictional data and verify the queue record format and restart behavior.

## Create, edit and submit drafts

The outbox can manage drafts directly after the [offline form catalog](FORM_CATALOG.md) has cached the definition. It generates random UUIDv4 client and operation IDs using Dart's secure random source. A new logical record gets both IDs at creation. Its client ID persists across corrections or deliberate replacements, while each new draft reserves a fresh operation ID. The form version and collection timestamp are pinned when the draft is created and remain available on reopening.

```dart
final outbox = PersistentSubmissionOutbox(persistence: persistence);
var draft = await outbox.createDraft(
  formId: 'demo-attendance',
  formVersion: 1,
);
draft = await outbox.saveDraft(draft, {'attendance': 'present'});
final queued = await outbox.submitDraft(draft);
```

`SubmissionDraft` is an immutable snapshot of editable local state, including JSON data, the pinned definition identity, edit version and update timestamp. Drafts may contain incomplete answers. `saveDraft`, `submitDraft` and `discardDraft` take the last saved snapshot so concurrent edits cannot overwrite newer work. Update the application's snapshot after each successful save. Call `findDraft(operationId)` or `listDrafts(formId: ..., limit: ..., afterOperationId: ...)` to restore the editor after reopening. Listing is ordered by operation ID and uses exclusive cursor pagination. `discardDraft` removes only the editable local draft.

Submission atomically removes the draft and writes the immutable operation. If it fails before commit the draft remains editable. If confirmation of commit is lost, look up its operation ID or retry the same submitted snapshot. If creating or editing a draft has an uncertain outcome, reload the saved drafts before repeating the action. An unfinished draft is never selected for upload. The core checks JSON, the pinned response schema and any [reference dataset selections](REFERENCE_DATASETS.md) before creating a new upload operation. Returned drafts expose their [review metadata](SERVER_COMMANDS.md). A failed response validation preserves the draft.

A locally accepted record can be edited using `createCorrectionDraft(clientId, correction: correction)` with its current accepted base revision and the return command ID. A permanently rejected current operation can be edited using `createReplacementDraft(operationId)`. Each starts from a copy of the previous data, preserves the logical client ID and form version, and reserves a distinct operation ID. A replacement also preserves any correction identity. The previous receipt remains intact. One editable draft may exist per client ID. Competing direct enqueue or replacement operations are rejected while that draft exists. The [server command coordinator](SERVER_COMMANDS.md) restores purged corrections from authorized snapshots. Direct correction creation requires retained local data. Server-side authorization is part of the API integration.

For a deliberate local deletion, call `purgeAccepted(operationId)` with the current acknowledged operation ID. The operation is atomic and repeatable, retains the receipt and record identity, and clears unused attachment bytes. It rejects pending work, stale revisions and records with open drafts. The server copy remains authoritative; later authorized return commands can recover the response snapshot.


## Queue operations

Applications integrating existing records may also supply a valid immutable `SubmissionUpload` with a stable `clientId` and a unique `operationId`, then call `enqueue`. The queue persists the operation before it can be sent. Re-enqueueing the identical operation is idempotent; reusing its ID with different data fails. A client record has one current operation. A correction advances a locally known accepted revision, while a correction restored on a new device is still authorized by the remote server. A permanently rejected record is preserved with its receipt and can be deliberately replaced with an operation carrying a new ID and the same logical record and correction identity. The previous operation remains history.

```dart
final outbox = PersistentSubmissionOutbox(persistence: persistence);
await outbox.enqueue(upload);
final coordinator = SubmissionSyncCoordinator(
  outbox: outbox,
  transport: transport,
);
final result = await coordinator.syncOnce();
final nextAttempt = await outbox.nextPendingAttemptAt();
```

`persistence` and `transport` represent the application's scoped storage and authenticated remote adapter. `nextAttempt` is the earliest absolute UTC eligibility time, or `null` when there is no pending work. Applications use it to schedule their next foreground or lifecycle-triggered pass. A new enqueue or connectivity restoration can prompt another eligibility check. This release persists retry schedules; the Flutter integration will invoke the coordinator on network, lifecycle and background scheduling events.

## Persisted state

| State | Behavior |
| --- | --- |
| Pending | Eligible after `nextAttemptAt`. Before upload, increase the attempt count and durably reserve a fallback retry time. |
| Accepted | Receipt is retained and the record is excluded from subsequent upload batches. The pinned retention policy or an authorized deletion command can remove the accepted JSON payload while retaining receipt identity. |
| Failed | Permanent rejection and payload are retained; an explicit replacement can be queued. |

Each `QueuedSubmission` has versioned `toJson`/`fromJson` storage serialization, immutable upload data, a current/history flag, receipt, attempt count, timestamps and unconfirmed attempt outcome. This local format is separate from the public wire protocol. Reopening the store reads stored operations and receipt outcomes. It does not reconstruct accepted state from a successful HTTP status or a missing reply.

## Retry scheduling

Reservations are persisted **before** transport starts. If the process terminates, the same operation becomes eligible at its reserved time. Retryable rejection, absent receipt, malformed reply and transport failure update the next eligible retry timestamp. A server retry-after hint is respected even when longer than the local maximum. The default exponential policy starts at five seconds, caps at five minutes and applies downward jitter of up to 20%. A configurable clock and seeded random generator support deterministic tests.

A receipt commit is atomic across the batch. If confirmation of that commit is lost, the next pass rereads persistent state. Accepted operations remain excluded when the receipt was committed; unconfirmed operations retain their identity and retry reservation. The server deduplicates the immutable operation on retry.

## Monitor synchronization

Applications can observe `watchStatus()` and read `readStatus()` to display current draft, ready, retry-scheduled, blocked, accepted and failed counts. The last accepted receipt time is persisted in the same atomic transaction as receipt application. Use paginated operation statuses for local failure details and `toDiagnostics()` for aggregate telemetry. See [synchronization status and diagnostics](SYNC_STATUS.md) for stream lifecycle, privacy and the expanded persistence contract.

## Persistence requirements

Implement `SubmissionQueuePersistence` for one `SyncScope`. Transactions provide `findOperation`, `findCurrent`, `readReady`, `nextPendingAttemptAt` and `put` for queued operations, together with `findDraft`, `findDraftForClient`, `readDrafts`, `putDraft` and `deleteDraft` for editable drafts. Draft and queue writes must share the same atomic transaction and scope. The adapter must enforce unique draft operation IDs, one draft per client ID, and exclusion of an operation ID from both draft and queue storage simultaneously. Store versioned `SubmissionDraft.toJson()` values and reconstruct them with `SubmissionDraft.fromJson`. Retained queue records use the original storage format. Purged accepted entries use a versioned metadata-only representation; index all entries using metadata getters. The [catalog persistence contract](FORM_CATALOG.md#persistence-contract) also requires definition and availability queries in the same transaction. The adapter must enforce atomic transactions, one current operation per client record, and deterministic ready queries ordered by due time, enqueue time and operation ID. `withUploadLock` must serialize sessions for the scope and reject stale writes after lease loss. Database transactions must remain short and take place outside network I/O. The queue validates scope and reserved attempt identity before applying any outcome. Device-time changes affect local retry eligibility; server authorization and deduplication remain authoritative.

Test adapters can serialize queue entries to a temporary file. For user records, implement the platform's encrypted persistent storage, secure key handling and scoped credential lifecycle. Do not hold a write transaction while sending HTTP requests.

See [server commands and local response retention](SERVER_COMMANDS.md) for the extended command ledger, receipt-driven retention and snapshot recovery contract.

## Native encrypted persistence

The `gada_sync_sqlite` adapter implements this contract using SQLCipher, including indexed definition and dataset caches, exclusive database ownership, and actual process-termination recovery. See [encrypted storage and Flutter integration](ENCRYPTED_STORAGE.md).

See [offline attachments](ATTACHMENTS.md) for file imports, explicit attachment IDs, upload eligibility and retention. A never-attempted pending operation can be reopened for attachment recovery using `reopenUnsent`, with a fresh reserved operation ID.
