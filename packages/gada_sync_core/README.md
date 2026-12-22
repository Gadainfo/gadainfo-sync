# gada_sync_core

Pure Dart protocol models, durable queue behavior over a transactional persistence adapter, receipt reconciliation and submission coordination for the draft [GadaInfo Sync protocol](../../docs/PROTOCOL.md). This package is in prerelease development. Native SQLCipher storage is available through `gada_sync_sqlite`; physical mobile verification, concrete HTTP transports, cross-device command lifecycle and full cross-platform schema conformance are upcoming work.

```dart
import 'package:gada_sync_core/gada_sync_core.dart';

final batch = SubmissionBatch.fromJson(requestJson);
final receipts = SubmissionReceipts.fromJson(responseJson);
final result = receipts.reconcile(batch);
// Persist verified receipts before marking accepted records synced.
// Keep result.unacknowledgedOperationIds queued.
```

## Download forms and collect offline

Supply a scoped `FormDefinitionTransport` and the same persistence adapter used for drafts and uploads. The SDK commits one ordered page of form changes and its cursor atomically. It retains pinned historical schemas and validates new upload operations offline.

```dart
final catalog = OfflineFormCatalog(persistence: persistence);
await catalog.syncOnce(definitionTransport);
final forms = await catalog.listAvailable();
```

See [the offline form catalog](../../docs/FORM_CATALOG.md) for incremental downloads, availability, JSON Schema validation, and adapter requirements.

## Download reference datasets

```dart
final datasets = OfflineReferenceDatasets(persistence: persistence);
await datasets.syncChangesOnce(datasetTransport);
final progress = await datasets.syncVersionOnce(datasetTransport, 'demo-roster', 1);
if (progress.complete) {
  final choices = await datasets.search('demo-roster', 1, query: 'example');
  // Store a selected choice's stable itemId in the response.
}
```

Download further pages until the catalog and required versions are complete. Forms can pin reference dataset versions using `datasetBindings`; the outbox checks membership before creating new upload operations. See [offline reference datasets](../../docs/REFERENCE_DATASETS.md) for the protocol and persistence contract.

## Collect and save drafts offline

```dart
// The catalog has already cached version 1 of demo-attendance.
final outbox = PersistentSubmissionOutbox(persistence: persistence);
var draft = await outbox.createDraft(formId: 'demo-attendance', formVersion: 1);
draft = await outbox.saveDraft(draft, {'attendance': 'present'});
await outbox.submitDraft(draft);
```

The SDK reserves stable identifiers, persists edits and promotes a draft to the queue atomically. Restore saved drafts by operation ID or list them by form. Each deliberate correction or failed-record replacement gets a new operation ID while retaining the logical client ID. See the [draft lifecycle and storage contract](../../docs/PERSISTENT_OUTBOX.md#create-edit-and-submit-drafts).

## Submit queued records through a coordinator

Supply a `SubmissionOutbox` and `SubmissionUploadTransport` bound to the same `SyncScope`. The core is independent of Flutter, storage engines and HTTP clients.

```dart
final coordinator = SubmissionSyncCoordinator(
  outbox: outbox,
  transport: transport,
  batchSize: 100,
);
final result = await coordinator.syncOnce();
if (result.status == SubmissionSyncStatus.completed) {
  // These receipt counts are confirmed by the store's atomic transaction.
  print('Accepted: ${result.acceptedCount}');
}
```

Each pass processes one bounded batch. Concurrent calls on the same coordinator share a future. Storage adapters must serialize upload sessions per scope, persist receipts atomically and hold no database write transaction during network I/O. Transport adapters must enforce the deadline and bind credentials to the selected scope. Queue selection and scheduling determine when remaining or retryable work becomes eligible for another pass.

For a durable queue with automatic retry eligibility, provide a `SubmissionQueuePersistence` adapter to `PersistentSubmissionOutbox`. It persists immutable operations and attempt reservations before network I/O, retains verified receipts, supports explicit failed-record replacement and exposes `nextPendingAttemptAt()` for the application scheduler. See [the persistent outbox guide](../../docs/PERSISTENT_OUTBOX.md) and [the storage and transport contract](../../docs/SUBMISSION_SYNC.md) for the detailed adapter requirements and failure handling. Run `dart pub get`, `dart analyze`, `dart test` from this directory.

## Observe queue status and upload activity

```dart
final queueSubscription = outbox.watchStatus().listen((status) {
  print('Pending: ${status.pendingCount}');
});
final activitySubscription = coordinator.watchActivity().listen((activity) {
  print('Phase: ${activity.phase.name}');
});
```

The queue snapshot reports scoped committed state, including blocked records, retries and the last verified acceptance time. Use `listOperationStatuses` for paginated failure details and the `toDiagnostics()` projections for value-free telemetry. Cancel subscriptions and close the coordinator when its scoped context is retired. See [synchronization status and diagnostics](../../docs/SYNC_STATUS.md).

## Apply server commands

```dart
final commands = ServerCommandCoordinator(outbox: outbox, transport: commandTransport);
final result = await commands.syncOnce();
```

The scoped coordinator durably applies returned drafts, acknowledged local deletion and withdrawal of unexecuted commands, and resends command receipts until their exact outcomes are confirmed. Use `outbox.watchCommandStatuses()` for durable scoped command history, `commands.watchActivity()` for progress and `commands.close()` when retiring a scoped coordinator. Returned drafts retain their review metadata. Form-level purge after acknowledgement removes JSON payloads within the receipt transaction and preserves operation identity. See [server commands and local response retention](../../docs/SERVER_COMMANDS.md).

## Collect and transfer attachments

Use `outbox.importAttachment(draft, stream, contentType: ...)` and save the file IDs with the JSON draft. `AttachmentSyncCoordinator` resumes uploads and verifies scanned acceptance before the submission is eligible. See [offline attachments and resumable transfers](../../docs/ATTACHMENTS.md).
