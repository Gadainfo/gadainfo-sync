# Offline attachments and resumable transfers

The SDK supports encrypted local content, explicit submission attachment IDs and bounded resumable uploads through a replaceable scoped transport. A file becomes eligible for transfer after the collector submits the draft locally. Its associated response remains queued until the server has durably accepted all declared files, including the required malware scan. The application owns the form UI, file chooser and JSON response schema.

## Collect offline

Use the same scope and persistence adapter for the form catalog, drafts, attachments and submission outbox.

```dart
final draft = await outbox.createDraft(formId: 'site-visit', formVersion: 1);
final attachment = await outbox.importAttachment(
  draft,
  selectedFile.openRead(), // A stream of bytes from an app-selected local file.
  contentType: 'image/jpeg',
);
final edited = await outbox.saveDraft(
  draft,
  {'sitePhoto': attachment.attachmentId},
  attachmentIds: [attachment.attachmentId],
);
await outbox.submitDraft(edited);
```

An attachment has a stable SDK-generated UUID, logical client record ID, form ID, content type, byte length and SHA-256 digest. A form may represent its file selection however its JSON Schema permits, such as a UUID string or array of UUIDs. Declare every associated file in `attachmentIds`; the SDK validates ownership and the server must validate that the declared attachments match the form's requirements. This also supports record-level files independent of a particular question. The SDK limits a submission to 100 distinct file IDs and an individual file to 100 MiB. A zero-length file is invalid. The file is split into 256 KiB chunks, with a shorter final chunk. MIME values are normalized to lowercase when importing; the server must check actual file contents. Use the MIME type without parameters or `application/octet-stream` if unknown.

Import hashes and stores chunks in one local transaction, so an interrupted read or write leaves no partial attachment. Supply local streams to this bounded import; it holds a local transaction during the file read. A file can be imported before the data and attachment IDs are saved to the draft. If the app stops between those operations, `listAttachments(clientId)` discovers recoverable imported files. `saveDraft` preserves existing IDs unless a new `attachmentIds` list is provided. To remove a file, save the updated JSON and list, then call `discardUnlinkedAttachment(id)` if the file is no longer referenced. `readAttachmentContent(id)` streams the local bytes without creating a plaintext copy. Treat unscanned content as untrusted and use safe platform preview mechanisms. `watchAttachments(clientId)` refreshes a bounded page of local records on committed changes. Avoid logging file names, contents, digests or server identifiers.

## Transfer and scan

```dart
final files = AttachmentSyncCoordinator(outbox: outbox, transport: attachmentTransport);
final result = await files.syncOnce();
// Display the file's verified receivedBytes and progress.state.
// Schedule the next bounded pass using nextAttachmentAttemptAt().
await submissions.syncOnce(); // Existing submission coordinator.
```

Each file pass selects one due attachment and sends at most eight chunks by default. Configure the pass limit and deadlines to suit the app's lifecycle. `nextAttachmentAttemptAt()` includes only files referenced by current pending submissions with available pinned dependencies. Attachment and submission passes serialize through the same scoped upload-session contract; they release the database transaction during network I/O. A transfer attempt is reserved durably before registration/inspection and retries have bounded backoff. A transport failure or invalid progress leaves the file pending. A scanning response schedules another inspection after the configured scan polling interval. A file with a permanent rejected response is retained locally for review and blocks the associated submission. No file data is sent for an editable-only draft, and an unavailable form or pinned dataset withholds transfer.

An app can reopen a never-attempted pending operation with `reopenUnsent(operationId)`, edit the JSON and replace rejected or unneeded attachment IDs, then submit a fresh operation ID under the same logical client ID. Existing accepted or failed history is preserved. Only a pending operation with zero upload attempts is eligible for reopening; operations that might have reached the server require their receipt or authorized correction/replacement workflow. `QueueBlockReason.attachmentUnavailable` identifies pending submission operations waiting for files. The SDK does not synthesize a submission receipt for an attachment failure.

## Server and transport contract

The JSON control messages `attachment_manifest` and `attachment_progress` are in the draft [protocol schema](../protocol/v1/sync.schema.json). Every authenticated registration, chunk write, progress query and submission must authorize the tenant, principal, installation, logical record, form and uploaded file. A stable attachment UUID identifies one immutable manifest in that scope. Reject changed content or identity under the same ID. The transport's `inspect` registers or retrieves durable progress. Its `uploadChunk` sends the bounded binary body, manifest identity, byte offset and chunk SHA-256. JSON handles control messages and response data; binary chunk bodies avoid base64 expansion on the network. Concrete HTTP paths, headers and authentication are part of the GadaInfo adapter.

The server commits each contiguous complete chunk atomically and echoes the whole manifest plus its `receivedBytes`. Repeated chunk requests must be idempotent and verify content. A lost reply is recovered by inspecting the durable offset. The SDK checks the echoed manifest, offset bounds, chunk alignment, monotonic progress and expected end offset. Receiving progress can only describe a partially uploaded file. After all bytes arrive, the server verifies the complete digest and size, validates media policy and sends the content through its malware scanner before reporting `accepted`. Scanner outages remain `scanning` or produce a retryable transport failure; do not report acceptance while scanning is incomplete. `accepted` requires an immutable server media ID, while `rejected` requires a machine-readable permanent rejection code. The GadaInfo development backend now implements this contract with its private object storage and ClamAV scanning services. Integration tests verified a resumed transfer after service restart, scanner and storage failures, a clean file and the standard EICAR test signature against a real local ClamAV daemon. Deployment and physical-device verification remain release milestones.

The authoritative backend resolves declared attachment IDs when accepting a submission, rechecks ownership, entitlement, current revision and accepted scan state, and atomically links the media to the new submission revision. It must deduplicate by immutable operation ID and attachment ID. Unlinked staged files need a server expiry policy that protects active resumable transfers, and expired or corrupt transfer state needs an explicit recovery contract. Older clients or servers must negotiate attachment support before sending the additive protocol messages. Never discard an unverified file simply because a request completed.

The GadaInfo development implementation advertises `attachments` and enforces its existing 10 MiB server file limit. The generic SDK still supports up to 100 MiB for compatible independent backends. GadaInfo associates declared attachment UUIDs with form media fields, validates MIME and size limits, and links them atomically to the response revision. Incomplete transfers expire after seven days of inactivity. Accepted media that has yet to be linked to a submission expires after 30 days. An expired or unavailable attachment results in a permanent `attachment_unavailable` submission error. Use `createReplacementDraft(operationId)` and import the retained file under a fresh attachment ID before submitting the replacement. A previously linked file remains available for the original installation's authorized correction snapshot. Cross-device attachment restoration remains planned.

## Retention and corrections

On verified submission acceptance, a `purge_after_ack` form deletes unneeded file chunks in the same receipt transaction as JSON payload removal. A matching `delete_submission` command performs the same cleanup. The attachment ledger keeps the manifest and verified acceptance, so a later correction can continue to reference already accepted media without possessing or retransmitting its local bytes. A file referenced by another retained operation or current draft is protected. Unlinked imported files are removed when the collector explicitly discards the draft or the record is purged. The adapter does not remove authoritative server media. Physical storage erasure and backup policies have the same limits as the [encrypted storage guide](ENCRYPTED_STORAGE.md).

A correction snapshot can include `attachmentIds`. A retained local record must agree with those identities when a snapshot is supplied. A known accepted attachment can be carried forward even if its local content has been purged. A snapshot with an attachment ID unavailable on this installation is deferred with `attachment_unavailable`. Importing authoritative accepted receipts and optionally retrieving specific attachment previews on a newly assigned device require the authenticated server correction flow. This preserves the SDK's narrow synchronization scope.

On logout or scope change stop and close the attachment, submission and command coordinators, cancel status subscriptions and close the scoped store. The `AttachmentSyncCoordinator.close()` prevents new passes and waits for the current bounded pass. Concrete adapters enforce request deadlines and credential fencing.

## Tests and storage migration

The native SQLCipher adapter stores versioned JSON manifests and bounded binary chunk BLOBs, with indexed draft and operation reference tables. Schema version 2 upgrades the prior version 1 store in a single SQLite transaction. Existing submissions, cursors and queued edits remain available. Attachment bytes are encrypted with the same scoped database key. Tests verify migration, native encrypted payload storage, lost chunk replies, resumed transfer, scan gating, scope fencing, file rejection recovery, imported-file rollback, receipt-driven deletion and a returned correction referencing previously purged content. Physical Android/iOS performance and production API conformance remain release gates.

The [synchronization lifecycle guide](SYNC_LIFECYCLE.md) describes how attachment retry deadlines, acceptance polling and eligible submissions drive automatic sync.

The [HTTP transport contract](HTTP_TRANSPORT.md) describes the corresponding authenticated native HTTP endpoints, deadlines and response handling.
