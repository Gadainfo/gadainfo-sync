# Offline form catalog and response validation

GadaInfo Sync downloads JSON form definitions and writes user-collected responses upstream. A client can use the same SDK with a GadaInfo server or an independent server implementing the protocol. Form data schemas follow JSON Schema Draft 2020-12 and UI metadata remains application-owned.

## Download and collect

Bind the transport and persistence adapter to the same `SyncScope`. Implement `FormDefinitionTransport.downloadChanges` using authenticated requests with an enforced deadline and bounded response size. The SDK accepts one page at a time and commits its contents and continuation cursor atomically.

```dart
final catalog = OfflineFormCatalog(persistence: persistence);
final page = await catalog.syncOnce(definitionTransport, limit: 100);
// Schedule another pass when page.hasMore is true.
final forms = await catalog.listAvailable();
final form = forms.first;

final outbox = PersistentSubmissionOutbox(persistence: persistence);
var draft = await outbox.createDraft(
  formId: form.formId,
  formVersion: form.version,
);
draft = await outbox.saveDraft(draft, {'attendance': 'present'});
await outbox.submitDraft(draft);
```

The example assumes the fictional form defines the `attendance` field. Apps can list active definitions and restore an exact version with `findVersion(formId, version)` without a network call. Existing drafts stay pinned to their original schema and any [reference dataset versions](REFERENCE_DATASETS.md) declared by the form. New drafts use the latest available version. The SDK keeps version history, including definitions referenced by completed records that may later require correction. The retention milestone will implement authorized cleanup.

`FormChangePage` contains ordered availability changes and an opaque cursor pair. Starting from `null`, the server returns the authorized initial catalog in bounded pages. Subsequent polls return changes since the committed cursor. A server must supply revocation and deletion notices for forms previously visible to that authenticated installation. A missing item on a page is not a revocation. Cursor progression and authentication are server responsibilities. When transport fails or a local commit cannot be confirmed, reread the stored cursor before retrying. A stale concurrent response cannot overwrite changes already committed from a newer cursor.

## Availability

| Server state | New collection | Existing draft and queued upload |
| --- | --- | --- |
| Available | Latest version | Pinned version |
| Archived | Hidden from available list | May finish against pinned version |
| Deleted or revoked | Hidden, new draft creation blocked | Editing, promotion and new upload reservations withheld |
| Missing local definition | Blocked | Withheld until the required definition is present |

Deletion and revocation preserve unsent records and receipts inside the scoped store. Existing drafts and queue entries remain accessible locally for resolution by the bound account, while the form catalog withholds their definitions. A later authorized available change can restore access to the same immutable version or publish a newer version. An already reserved upload may race a new availability notice, so the backend must enforce authorization when receiving every operation. Remote deletion of local payloads, policy-based purge and handling revoked credentials are part of the server-command and encrypted-storage milestones.

## Validate user responses

An incomplete draft can be saved offline as valid JSON. Before `submitDraft`, direct `enqueue` or `replaceFailed` creates a new queue operation, the core loads the exact pinned local definition and validates the response. Invalid responses raise `InvalidFormResponse` with instance and schema locations. The operation is rolled back, so the draft or rejected operation remains available. Applications can provide earlier feedback using `FormResponseValidator`:

```dart
final definition = await catalog.findVersion(draft.formId, draft.formVersion);
if (definition != null) {
  final issues = FormResponseValidator(definition).validate(draft.data);
  // Show field-level validation using issue.instancePath and issue.schemaPath.
}
```

The core uses the synchronous [Workiva JSON Schema validator](https://pub.dev/packages/json_schema/versions/5.2.2), with Draft 2020-12 semantics and recognized format checks enabled. The library is distributed under the [Boost Software License](https://pub.dev/packages/json_schema/versions/5.2.2/license). Self-contained references such as `$defs`, including embedded schema resources, resolve locally. No file or HTTP reference provider is available. An unresolved reference or unsupported schema raises `UnsupportedFormSchema`; a newer unsupported schema can remain cached while existing historical drafts continue to work. The validator returns error locations and omits raw library messages containing potentially sensitive answers. Avoid logging response data or user-defined property names.

This integration has tested shared fictional examples, required fields, conditional requirements, local references, enum restrictions, tuple items and format checks. Full independent conformance across all optional JSON Schema vocabularies and cross-platform adversarial schema evaluation are release-gate work. The authoritative server must validate new submissions and compare replays to their immutable accepted operations.

## Persistence contract

Extend `SubmissionQueueTransaction` with scoped definition storage, availability, cursor and paged listing. The same transaction must support form reads, draft changes and outbox writes. Store every immutable `(formId, version)` definition, an availability value per form ID, and the last committed cursor for the authenticated scope. `readAvailableForms` returns the latest version of each available form, ordered by form ID with an exclusive cursor. Retain inaccessible definition content internally until the retention policy authorizes removal.

`readReady` and `nextPendingAttemptAt` must include only queued entries whose form is available or archived and whose pinned version and complete authorized dataset dependencies exist locally. A revocation must affect subsequent eligibility checks atomically with the cursor. The SDK independently checks form access and version at reservation. Previously persisted immutable network operations retain their original data and identity; when restoring old state, obtain the pinned definition and allow the server to validate or replay the original operation. A complete migration for the production app will be verified before rollout.

The production Flutter adapter must implement encryption, cross-process transaction isolation and account lifecycle handling. The reference disk adapter uses temporary fictional data only. No concrete GadaInfo endpoints are available from the SDK until the backend integration milestone.

The [HTTP transport contract](HTTP_TRANSPORT.md) describes the corresponding authenticated native HTTP endpoints, deadlines and response handling.
