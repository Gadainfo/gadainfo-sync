# Server commands and local response retention

The command coordinator handles narrowly scoped server requests to delete local acknowledged response data, return one accepted record for editing, or withdraw an unexecuted command. It uses the same authenticated `SyncScope`, storage transaction and record identities as the submission outbox. The server authorizes every command for the installation and principal, including any correction snapshot it supplies.

## Receive and acknowledge commands

```dart
final commands = ServerCommandCoordinator(
  outbox: outbox,
  transport: commandTransport,
);
final result = await commands.syncOnce();
// Display result.pull.status and result.acknowledgements.status.
```

An application supplies a `ServerCommandTransport` that downloads a bounded `command_batch` and sends `command_receipts`. The server returns a `command_receipt_acknowledgements` message echoing the exact outcomes it has durably recorded. Each pass pulls one batch and flushes one bounded set of pending receipts. Receipt delivery is attempted independently when a command pull fails. An incomplete or lost acknowledgement leaves the unsent outcomes eligible for another pass. The server must deduplicate acknowledgement delivery and retain deferred commands for later redelivery. Adapters implement authentication, deadlines and response byte limits.

The local command ledger records an immutable command digest, record address, outcome, acknowledgement delivery flag and update time in the same transaction as an applied effect. All effects and ledger entries for a received bounded batch commit together. A repeated command ID with changed content invalidates the batch. The SDK retains the original pending receipt for replay; a terminal applied command redelivered after acknowledgement receives `already_applied` without creating another draft or removing new data. Deferred commands can be reevaluated on redelivery. Each command's digest is calculated from a deterministic sorted-key JSON representation using SHA-256. The ledger omits correction snapshot payloads. Keep the ledger inside scoped encrypted storage and omit its digests from logs.

Only exact echoed acknowledgements clear pending receipts, including when one coordinator is sending an older deferred outcome while another applies the same command. Partial echoes are allowed; any foreign or changed outcome invalidates the acknowledgement response. After an ambiguous local commit, reopen the durable ledger and resend pending receipts. `findCommandReceipt(commandId)` exposes the saved outcome without answer data.

## Local deletion and retention

A `delete_submission` command identifies the logical client record, stable server submission ID and expected accepted revision. The SDK applies deletion to the matching current accepted revision after verifying its receipt and ensuring there is no unresolved local draft. Pending submissions, permanent failures and active drafts are preserved. A mismatched server identity or an older expected revision is rejected. Missing receipts or a newer server revision unavailable locally produce a deferred outcome.

A successful local purge leaves the immutable operation identity, accepted receipt, current/history state and timing metadata. `QueuedSubmission.payloadPurged` and `QueuedOperationStatus.payloadPurged` indicate that the JSON payload has been removed. `QueuedSubmission.retainedUpload` then returns null. `upload` remains available for retained operations and throws for a purged record. To inspect previously accepted work, use the retained receipt and metadata. An attempt to enqueue an already purged operation ID fails closed because its original payload is unavailable for an exact replay comparison. The server's authoritative record and history remain intact.

The form's pinned `purge_after_ack` policy also strips the accepted JSON payload inside the verified receipt transaction, including after an `already_accepted` result. A failed transaction preserves pending data. The `retain` policy keeps the accepted payload until an applicable deletion command. Local purge addresses committed JSON records and unneeded encrypted attachment chunks in the same transaction. See [attachment retention](ATTACHMENTS.md#retention-and-corrections). Physical storage erasure has platform-specific limits. Previous versions of the queue's persisted state remain readable. Purged entries use a local storage format containing identity metadata without a `data` property.

## Return to draft

A `return_to_draft` command includes a nonempty reason, optional affected JSON Pointer paths and a due date. The SDK uses the matching accepted local payload when retained. A command carrying an explicitly authorized snapshot can restore a purged record or a record with no local receipt on a newly authorized installation. When a local receipt exists, the server record ID, expected revision and pinned form identity must agree. A supplied snapshot must agree with any locally retained accepted payload. The server validates and authorizes the correction on resubmission.

The SDK creates a persistent editable draft with the same logical client ID, a fresh operation ID, original form version and correction command/base revision. The draft exposes `review.reason`, `review.fields` and `review.dueAt` for the collector. Saving a draft preserves this metadata. Normal JSON Schema and reference dataset validation applies on final submission. The previous accepted local receipt becomes historical when its correction is queued. An accepted correction receipt advances the expected revision by one. The server keeps the authoritative prior revision. A replayed applied command never reinstates a draft that the collector has edited, queued or discarded.

```dart
final drafts = await outbox.listDrafts();
for (final draft in drafts) {
  final review = draft.review;
  if (review != null) {
    // Show review.reason, review.fields and review.dueAt in the form editor.
  }
}
```

If the original form version or a supported schema is unavailable, the command is deferred until its dependencies are cached. A correction whose local payload was purged requires the snapshot at command issuance. If a deferred command was issued without the required snapshot, the server can withdraw it and issue a new command ID with the snapshot to preserve immutable command identity. Requests that would compete with pending work or another draft are deferred. Reconciliation of newer revisions across devices, cancellation of already applied corrections and reassignment policies are follow-on server lifecycle work.

## Withdraw a command before it takes effect

The server can send an authorized `cancel_command` with its own new command UUID, the original `targetCommandId`, `targetAction` (`return_to_draft` or `delete_submission`), and the original record address and expected revision. A cancellation applies only to an unexecuted command. A deferred target or one that has not arrived yet receives a durable `rejected` receipt with code `command_cancelled`. The cancellation receives its own `applied` receipt. Both outcomes commit atomically and have independent acknowledgement delivery. When the original command later arrives, the withdrawal prevents execution and the SDK records its immutable digest on first delivery. Withdrawal takes priority over its target within the same batch. Replays never restore the cancelled command or purge its data.

The server must authorize withdrawal for the same installation and record address. A cancellation cannot target itself or another cancellation. A mismatched known target address is rejected with `target_identity_mismatch`. Conflicting commands in the same batch invalidate the batch. A target that has already been applied or otherwise resolved yields `target_already_resolved`. If a collector already has a related correction draft or current correction operation, the SDK preserves that work and rejects withdrawal. Local correction creation and queue promotion also reject commands known to have been cancelled. The server remains responsible for authoritative revision and correction authorization, including uploads attempted from another installation. A cancelled command must never be reassigned under the same UUID.

Version 1 local ledger entries did not store the record address. If such a deferred entry is the target, the cancellation is deferred with `target_identity_unavailable`. The server must hold further delivery of that target and redeliver the exact original command together with the cancellation. The SDK verifies the old digest and records the address before evaluating withdrawal. A server should deliver `cancel_command` only to clients supporting this additive draft protocol action. Older clients reject unsupported actions.

Withdrawal cannot reverse an applied purge or remove an editable correction containing user work. Closing an applied correction across devices requires authoritative server enforcement and a dedicated review workflow. The server must stop issuing cancelled commands, retain cancellation outcomes, accept the target receipt even if the original command never reached that installation, and reconcile any late prior deferred receipts without regressing a terminal outcome. A successful local cancellation confirms the outcome for that installation. Each authorized device has its own scoped state.

## Observe commands and review progress

```dart
final commandSubscription = outbox.watchCommandStatuses(limit: 50).listen((page) {
  // Each entry contains receipt, address, cancelled, updatedAt, and
  // pendingAcknowledgement. Display receipt.code for a deferred result.
});
final activitySubscription = commands.watchActivity().listen((activity) {
  // Show activity.phase while the bounded pass is in progress.
});
```

Use `listCommandStatuses` for paginated history with an optional receipt-status filter and exclusive `afterCommandId` cursor. `findCommandStatus` reads a single entry. Legacy entries may have no address until redelivery. The watch emits an initial snapshot and refreshes after committed scoped mutations. It coalesces pending refreshes, rereads on resume and unsubscribes when cancelled. The command coordinator also exposes the current phase and aggregate last-pass counts; it distinguishes download, local application, reading pending receipts, sending acknowledgements and committing their confirmation. `activity.toDiagnostics()` and queue diagnostics omit record IDs, response data and review text.

The queue snapshot includes the number of open review drafts, deferred commands and pending command acknowledgements. A successfully applied return-to-draft means the local review draft was created, and the application's draft and upload status determine whether the corrected response has been resubmitted. A pending acknowledgement does not mean the effect has failed. At scope retirement, cancel subscriptions and call `await commands.close()` to prevent new passes and wait for the existing bounded pass to settle.

## Persistence adapter requirements

Implement `CommandTransaction` inside `SubmissionQueueTransaction`. Enforce a unique command ID within the authenticated scope, retain ledger data until the server's documented retention policy allows removal, and commit ledger updates with draft or purge effects. `readPendingCommandReceipts` returns a bounded page ordered by command ID, and `readCommands` supports ordered, filtered, bounded history reads. Version 2 command ledger entries include the record address and support a cancellation recorded before first delivery, with a null digest until that delivery. Version 1 entries remain readable. Store a withdrawn target and its cancellation receipt in the same transaction. All command, queue and catalogue reads share scope fencing and atomic rollback. Receipt commits and local retention must use the same transaction. Do not use `QueuedSubmission.upload` to index stored history; use its metadata getters, which work for purged records. Do not reconstruct an upload from a purged stored identity. Production storage must remove the persisted payload and manage secure storage lifecycle; the fictional disk adapter verifies serialized state and fault recovery.

The SDK tests use fictional transport responses, disk reopen, rollback, lost local confirmation, partial acknowledgement echo, duplicate delivery and concurrent acknowledgement scenarios. The [native SQLCipher adapter](ENCRYPTED_STORAGE.md) also verifies command persistence and acknowledgement recovery. The [independent reference server](../reference_server/README.md#return-a-record-for-correction-or-request-local-deletion) implements scoped return-to-draft and deletion issuance, durable receipt echoes and authoritative correction revision checks. The native SDK test exercises the full HTTP review journey. The GadaInfo development backend also implements authenticated return-to-draft and local deletion commands, scoped receipt acknowledgements, stale revision checks and same-installation correction history, including retained attachment references. Reference-server and GadaInfo withdrawal, cross-device lifecycle authorization, mobile-device verification and application rollout remain integration milestones.

The [HTTP transport contract](HTTP_TRANSPORT.md) describes the corresponding authenticated native HTTP endpoints, deadlines and response handling.
