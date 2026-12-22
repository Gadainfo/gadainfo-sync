# Synchronization status and diagnostics

Use the durable outbox status to display saved work and the coordinator activity to display an ongoing upload. Both interfaces operate within the authenticated `SyncScope` used for collection. Queue counts come from the committed local store. The coordinator reports receipt outcomes after the storage transaction is confirmed.

## Observe pending work and sync activity

```dart
final outbox = PersistentSubmissionOutbox(persistence: persistence);
final coordinator = SubmissionSyncCoordinator(
  outbox: outbox,
  transport: transport,
);

final queueSubscription = outbox.watchStatus().listen((status) {
  // Render status.pendingCount, status.failedCount and status.lastAcceptedAt.
}, onError: (Object error) {
  // Display synchronization status as temporarily unavailable.
});
final activitySubscription = coordinator.watchActivity().listen((activity) {
  // Render activity.phase and activity.inProgressCount.
});
```

`readStatus()` provides a fresh aggregate snapshot on demand. `watchStatus()` emits an initial snapshot, refreshes after committed scoped storage changes, and refreshes when the earliest future retry becomes eligible. Concurrent refresh requests coalesce. The watch sleeps while paused, rereads state on resume and cancels its retry timer and storage subscription on cancellation. Each call creates an independent stream subscription. A storage read or watch error is reported as `SubmissionStatusUnavailable`; the app should show an unavailable state and refresh after recovery. A scope switch during the read prevents returning a snapshot from the changed scope.

`watchActivity()` supplies the current activity and subsequent transitions. `waitingForStorage`, `uploading`, `committingReceipts` and `recordingFailure` indicate an active pass. When the pass settles, `idle` carries a sanitized `lastPass` summary, including its status, attempted/accepted/rejected/unacknowledged counts, transport failure category and retry hint. Late subscribers receive the current activity. Separate coordinators serialize their upload sessions through the store and each exposes its own activity. The store supplies shared durable counts independently of any coordinator.

At logout or workspace change, cancel the subscriptions and close the coordinator before replacing the scoped adapters. Closing prevents new sync passes and waits for the current bounded request to settle, then closes the activity stream. Existing listeners receive queued activity and the completion event asynchronously. The adapter remains responsible for transport deadlines, credential fencing and storage lifecycle. The Flutter integration will wire foreground/background connectivity events to the existing `syncOnce` scheduler. A watch refresh by itself only updates local status.

```dart
await queueSubscription.cancel();
await activitySubscription.cancel();
await coordinator.close();
```

## Durable counts and delivery time

| Field | Meaning |
| --- | --- |
| `draftCount` | Editable local drafts, including open corrections or replacements |
| `reviewDraftCount` | Editable server-returned drafts with review metadata |
| `pendingCommandAcknowledgementCount` | Durable local command outcomes still awaiting confirmation from the server |
| `deferredCommandCount` | Command outcomes that remain deferred, irrespective of receipt delivery |
| `readyCount` | Current pending operations with available dependencies and an eligible retry time |
| `retryScheduledCount` | Current eligible operations with a future retry time, including reserved in-flight operations awaiting a receipt |
| `blockedCount` | Current pending operations withheld because a form, pinned reference dataset or accepted attachment is unavailable |
| `pendingCount` | Sum of ready, retry-scheduled and blocked operations |
| `acceptedCount` | Current operations with verified accepted or already-accepted receipts |
| `failedCount` | Current operations with a permanent server rejection |
| `nextAttemptAt` | Earliest eligible timestamp, which may already be due |
| `nextRetryAt` | Earliest eligible future timestamp, even when other operations are ready |
| `lastAcceptedAt` | Device UTC time recorded when at least one verified acceptance was committed |

Queue counts exclude historical operations. A correction draft can coexist with a previous accepted or failed operation, so draft counts and logical record counts should be displayed independently. An active upload reserves a fallback retry time before contacting the server; use coordinator activity to distinguish active network work from scheduled retry delay.

`lastAcceptedAt` is written atomically with accepted and already-accepted receipts and survives reopening, including lost local commit confirmation. Empty passes and rejection-only passes leave the previous successful timestamp intact. Older persisted stores may have accepted receipts but an unknown acceptance timestamp until another verified receipt commits. Device clock changes affect local retry deadlines and the displayed acceptance timestamp.

## Record-level status and diagnostics

`listOperationStatuses` returns bounded current-operation pages ordered by operation ID, with an optional state filter and exclusive `afterOperationId` cursor. `findOperationStatus` returns one current or historical operation's status for the bound account. These views expose attempt count, next attempt, last transport outcome, prior server rejection details, payload purge state and whether pending work is blocked by form, dataset or attachment availability. For a blocked item, display its `blockedBy` reason before retry timing. A prior retryable rejection can coexist with a later unconfirmed attempt. The UI can display the last rejection message after handling it as untrusted text and can use `lastOutcome` to show the more recent transport result.

```dart
final failures = await outbox.listOperationStatuses(
  state: QueuedSubmissionState.failed,
  limit: 50,
);
final snapshot = await outbox.readStatus();
final diagnostics = {
  'queue': snapshot.toDiagnostics(),
  'activity': coordinator.activity.toDiagnostics(),
};
// Forward diagnostics to the application's chosen logger if configured.
```

The explicit diagnostic projections contain counts, timestamps, fixed state/transport categories and retry hints. They exclude submission/operation IDs, tenant or principal identifiers, JSON answers, server rejection messages, credentials and raw exceptions. Record-level status is intended for the scoped local UI and may contain sensitive rejection text. The SDK provides these projections for application-managed logging.

Command status uses the same committed state observation mechanism. See [command progress and history](SERVER_COMMANDS.md#observe-commands-and-review-progress) for `watchCommandStatuses`, command-detail pagination and the command coordinator's transient activity stream.

## Persistence adapter requirements

The `SubmissionQueuePersistence.changes` broadcast stream must invalidate observers after each committed mutation affecting the scope, including form and dataset downloads and commits whose confirmation was lost. Do not emit events for rollback or read-only transactions. Bind observers to the backing store and scope so independent coordinators and writers share invalidations. Close or invalidate observers when the authenticated storage context changes. A platform adapter may use a database change mechanism or publish a refresh when it learns that another process has committed.

Implement `readQueueStatus(now)` using an atomic read with the same eligibility joins and due-time comparisons as `readReady` and `nextPendingAttemptAt`, including dataset and form availability. Use the supplied UTC time for `observedAt`. Compute counts and earliest retry times with indexed queries in a production store. Include open review drafts, deferred command receipts and pending command acknowledgement counts in the same snapshot. `readCurrentOperations` supports bounded status detail reads rather than loading every operation. Persist `writeLastAcceptedAt` in the same transaction as the receipt updates, scoped alongside the queue, and initialize the field to unknown for older stores. The disk-backed reference adapter demonstrates these contracts using fictional temporary files. Production mobile database notifications, process recovery and actual background scheduling remain Flutter integration work.

The [synchronization lifecycle guide](SYNC_LIFECYCLE.md) describes the foreground scheduler state and stage streams, retry deadlines and credential refresh gate.
