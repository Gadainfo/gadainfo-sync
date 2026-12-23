# Submission synchronization coordinator

The Dart core implements one bounded upload pass, independent of Flutter and the backend. It operates on already persisted immutable submission operations. The wire payload, IDs and receipts follow the [draft JSON protocol](PROTOCOL.md). The coordinator remains independent of the form schema validator and concrete platform adapters.

## Bind adapters to an authenticated scope

Both adapters expose the same `SyncScope`, composed of a stable backend deployment identifier, organization, principal and installation identifiers. The deployment identifier prevents a queue from being reused with a different backend that happens to use the same record or account identifiers. The adapter is responsible for configuring this identity consistently with its actual endpoint. For unattended collection, the principal can be a scoped installation identity. The backend must derive the authorized scope from credentials, and the transport must use those credentials for every request. The SDK compares scopes before reading, before upload and before/after applying receipts. Adapters must never change the authenticated identity underneath an active upload session.

## Storage adapter contract

A `SubmissionOutbox` owns persistent queued operations in one scope. Its `withUploadSession` method serializes upload sessions across coordinators using that same scope and backing store. Platform adapters must recover abandoned ownership after process termination and prevent obsolete or expired sessions from writing state. An exclusive upload session is independent of the short local database transactions, so network latency does not hold a long-running write transaction.

Within the upload session:

1. `readPending(limit: ...)` returns at most the requested number of ready, immutable queued operations in deterministic order. Exclude drafts, confirmed operations, permanent failures and items withheld by the retry policy. A queued operation's ID and payload cannot change on retry.
2. `applyReceipts(batch, result)` checks active session ownership and verifies that the same operation snapshots are still queued. Apply accepted and rejected receipts in one transaction. Store the full accepted receipt before marking the operation accepted. Store a rejected receipt while retaining the payload for recovery. A retryable rejection may be eligible later, while a permanent rejection must wait for explicit recovery. Missing operations remain pending. Do not change pending data merely because a request was sent.
3. Complete the storage operation only after the local commit is known to have succeeded. If commit confirmation is lost, throw and read durable state on the next pass. Release session ownership in all cases. Do not expose receipt details across account boundaries.

The in-memory test outbox demonstrates this contract. The [persistent outbox](PERSISTENT_OUTBOX.md) now implements durable reservation and retry state using a transactional persistence adapter, tested with a temporary disk-backed implementation. The [native encrypted persistence adapter](ENCRYPTED_STORAGE.md) verifies crash-recoverable ownership and receipt-driven JSON retention. Mobile device verification and attachment storage remain follow-on work.

## Transport adapter contract

`SubmissionUploadTransport.upload(batch, timeout: ...)` submits the exact batch and decodes its response using `SubmissionReceipts.fromJson`. The adapter enforces the timeout, settles or cancels its own request before completing, and translates known failures into `UploadTransportException`. The server may have committed operations when a network interruption prevents the response arriving. Retry with those same operation IDs and immutable payload; the server's verified replay receipts resolve this uncertainty.

Malformed replies throw `FormatException`. A transport can report `network`, `timeout`, `authentication`, `throttled`, `server` or `unknown` categories, with a nonnegative optional retry-after duration. These categories and durations can feed the application retry scheduler without logging request/response data. An application must avoid a tight retry loop after a failed or partially acknowledged pass.

## Coordinator behavior

A call to `syncOnce()` performs one pass. Multiple simultaneous calls on the same instance share the same future. The outbox provides serialization for separate instances. The coordinator checks the entire receipt response before the store is asked to commit any outcome. It returns a value-free pass status and verified receipt details only after successful local persistence.

| Status | Meaning and recovery |
| --- | --- |
| `idle` | No upload-ready operations. |
| `completed` | The receipt transaction was confirmed. The accepted set is eligible for acknowledgement-based retention, which is applied in the same receipt transaction when required by the pinned form policy. Inspect rejected and missing operations separately. |
| `invalidResponse` | The reply could not be validated/correlated. No receipt application occurred. Keep queued operations for recovery. |
| `transportFailed` | The request failed or its response was lost. Preserve the queue and consider the transport failure and retry-after hint. |
| `storageFailed` | Local state could not be confirmed. Re-read the store before deciding which operations to retry. |
| `scopeChanged` | An account or installation no longer matches the active scope. Use adapters for the correct context. |

`attemptedCount` counts the operations included in the attempted request. Accepted and rejected counts are confirmed receipt counts. A failure reports zero confirmed acceptances and rejections; `unacknowledgedCount` counts operations whose acknowledgement was not confirmed in that pass. If storage commit confirmation was lost, the next pass resolves durable state. A `completed` pass can still contain missing or rejected receipts, so the SDK UI should use the individual outcomes.

The coordinator does not initiate background work. Flutter lifecycle and connectivity integration will schedule additional passes, including after network restoration. The current tests cover concurrent triggers, isolated scopes, partial and malformed replies, lost server replies, retryable and permanent rejection handling, and failures before and after receipt commit in a simulated store.

## Observe activity

`SubmissionSyncCoordinator.watchActivity()` emits the current transient upload phase, progress count and latest sanitized pass summary. Pair it with `PersistentSubmissionOutbox.watchStatus()` for durable counts and retry deadlines. See [synchronization status and diagnostics](SYNC_STATUS.md).

The [synchronization lifecycle guide](SYNC_LIFECYCLE.md) explains how the scheduler invokes bounded upload passes on reconnect, committed local work and retry deadlines.

The [HTTP transport contract](HTTP_TRANSPORT.md) describes the corresponding authenticated native HTTP endpoints, deadlines and response handling.
