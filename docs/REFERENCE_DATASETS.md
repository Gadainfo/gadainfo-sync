# Offline reference datasets

A form may need a reference list of staff, facilities, assets, locations or any other predefined records. Reference datasets provide stable selectable IDs, human-readable labels and optional JSON attributes. They are downloaded as authorized reference material for collection. The submission stream continues to send user-collected JSON upstream.

## Bind a dataset to a form

The optional `datasetBindings` property on a form definition links a response location to an immutable dataset version. The response's shape, required values and other constraints remain ordinary Draft 2020-12 JSON Schema. A fictional attendance form can use the following binding alongside a string property named `employeeId`.

```json
{
  "datasetBindings": [
    {
      "path": "/employeeId",
      "datasetId": "demo-roster",
      "version": 1,
      "selection": "single"
    }
  ]
}
```

Paths are nonempty RFC 6901 JSON Pointers addressing response values, with `~0` and `~1` escaping. Array indices are literal indices. Use `multiple` for an array of distinct item IDs. A null or absent value is handled by the response schema. Dynamic paths in repeating rows will require a future protocol extension. Use a new form version to change dataset bindings, including when publishing a newer roster. The SDK stores IDs in the response, while labels and other attributes stay in the reference catalog.

## Download and resume offline

Supply a `ReferenceDatasetTransport` with credentials bound to the same `SyncScope` as the form and outbox store. The adapter enforces request deadlines and response byte limits. `syncChangesOnce` downloads a bounded page of immutable dataset manifests and availability notices, committing the page and cursor together. `syncVersionOnce` downloads a bounded page of items for one exact version.

```dart
final datasets = OfflineReferenceDatasets(persistence: persistence);
final changes = await datasets.syncChangesOnce(datasetTransport);
// Schedule more catalog pages while changes.hasMore is true.
final progress = await datasets.syncVersionOnce(
  datasetTransport,
  'demo-roster',
  1,
  limit: 100,
);
// Schedule another page until progress.complete becomes true.
if (progress.complete) {
  final choices = await datasets.search('demo-roster', 1, query: 'example');
  // Use each choice.itemId as its value and choice.label in the UI.
}
```

Progress is stored durably with the newly inserted items, so reopening after network loss or an uncertain local commit resumes at the last committed cursor. Search, item lookup and membership validation are available after the complete snapshot has been verified against its manifest's item count. A zero-item manifest is immediately complete. A terminal page with too few or too many items, repeated IDs, an invalid cursor or a changed manifest under an existing version fails without committing the page. A stale response cannot overwrite concurrent progress.

Search is a paginated, case-insensitive substring match on item IDs and labels. Use `limit` and `afterItemId` for the next page. Optional item attributes can be read for application-specific presentation. The platform storage adapter will implement indexed search appropriate to the device.

## Versions, removal and validation

Dataset changes carry `available`, `archived`, `deleted` or `revoked` status. An available change carries a complete manifest for one version. A server may announce multiple historical versions needed by authorized forms, including on a newly enrolled installation. A new complete snapshot can omit a removed item. The earlier snapshot remains immutable for a previously pinned form. A server that must prohibit access to the whole dataset issues a deletion or revocation notice. An archive retains access for pinned forms. A later authorized available change can restore existing cached data or introduce another immutable version. Downloading reference data is distinct from authorization to submit; the server checks both.

Drafts can be saved before reference downloads finish. New queue operations require complete, authorized snapshots for every dataset version declared by the pinned form, even when a field is optional. This makes readiness predictable and lets the adapter withhold pending records affected by deletion or revocation. The SDK checks ordinary JSON Schema validation and membership of single or multiple selected IDs within the same transaction as queue promotion. Duplicate IDs in a multiple-choice field are rejected. `DatasetNotReady` identifies the required version and `InvalidDatasetSelection` identifies the response path. The saved draft or failed operation remains available for correction. Apps can also use `validateSelections(form, data)` for membership feedback before submission.

When deleted or revoked, dataset search, item lookup and fresh download reservations are withheld. Existing response data and pending operations are preserved, and pending upload eligibility changes in the same scope. An in-flight page cannot commit while the dataset is unavailable. An already reserved upload may race a later revocation notice, so the authoritative server must also enforce current access and validate selections against the pinned version. The encrypted storage adapter protects cached reference content at rest. Authorized local removal of inaccessible reference content remains retention lifecycle work.

## Persistence adapter

Implement `DatasetTransaction` within the same `SubmissionQueueTransaction` used for definitions, drafts and queued operations. Store catalog cursor and availability per scope, immutable manifests and `CachedDatasetVersion` progress keyed by `(datasetId, version)`, and items uniquely keyed by `(datasetId, version, itemId)`. The adapter must keep item counts and progress consistent across crashes. Manifest updates, availability notices and item page commits must be atomic. The adapter returns at most the requested limit from a search, ordered by item ID with an exclusive cursor using Dart `String.compareTo` ordering.

Extend queue readiness and next-attempt queries to join the pinned form's dataset bindings to complete, available or archived versions. Exclude missing, partial, deleted and revoked versions. The outbox independently checks readiness during reservation. Preserve raw immutable queued data and receipts through changes in availability. Older forms without `datasetBindings` have no reference dependencies.

The core uses fictional disk-backed tests for recovery, membership, versioning and transactional behavior. The native SQLCipher adapter provides encrypted persistence, and the GadaInfo development backend implements authenticated registry dataset catalogs, immutable versions, authorized item pagination and pinned selection validation. Physical-device verification and rollout remain integration work.

The [synchronization lifecycle guide](SYNC_LIFECYCLE.md) describes how automatic passes select incomplete versions required by available forms and pinned local work.

The [HTTP transport contract](HTTP_TRANSPORT.md) describes the corresponding authenticated native HTTP endpoints, deadlines and response handling.
