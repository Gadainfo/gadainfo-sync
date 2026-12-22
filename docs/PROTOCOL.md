# Synchronization protocol v1 (draft)

The normative message shapes are in [sync.schema.json](../protocol/v1/sync.schema.json). All messages are JSON objects. UUIDs use canonical lowercase text, and timestamps use the UTC RFC 3339 representation ending in `Z`. Implementations validate schema formats explicitly. Version `1.0` is a draft until the initial protocol PR is reviewed. The backend authenticates a caller and derives its organization, principal, installation identity and authorized forms from that authentication. Identifiers in a message never grant access.

## Traffic

| Message | Direction |
| --- | --- |
| `form_definition` | Server to SDK |
| `form_changes` | Server to SDK |
| `dataset_changes` | Server to SDK |
| `dataset_items` | Server to SDK |
| `attachment_manifest` | SDK to server |
| `attachment_progress` | Server to SDK |
| `submission_batch` | SDK to server |
| `submission_receipts` | Server to SDK |
| `command_batch` | Server to SDK |
| `command_receipts` | SDK to server |
| `command_receipt_acknowledgements` | Server to SDK |

Form definitions carry a stable form ID, immutable positive integer version, JSON Schema 2020-12 response schema and optional UI schema. The UI schema is application-owned JSON and never executed by the SDK. The response schema describes the collected JSON object. Any references needed for offline validation must be available locally. The [offline catalog](FORM_CATALOG.md) implements scoped incremental definition downloads. Reference dataset manifests and item pages support [offline lookup and validation](REFERENCE_DATASETS.md). The [HTTP transport contract](HTTP_TRANSPORT.md) specifies concrete v1 endpoints for native Dart clients and compatible servers. The [attachment protocol and coordinator](ATTACHMENTS.md) support explicit file IDs and bounded binary transfers with JSON control messages.

### Incremental definition changes

A `form_changes` page includes `fromCursor` (nullable for initial collection), `nextCursor`, `hasMore`, and an ordered `changes` array of up to 500 items. An `available` change carries `formId` and a matching full definition. An `archived`, `deleted` or `revoked` change carries the form ID and availability. The server returns a page bounded by the requested limit and provides the continuation token for the authenticated scope. An unchanged cursor is valid only for an empty terminal page. Clients compare the echoed cursor with their request, enforce the limit, reject version rollback or changed content under an existing version, and atomically commit the page and cursor. The JSON Schema checks message shape; correlation, cursor progression and immutable version contents are additionally checked by the SDK. Existing pinned versions are retained locally.

### Reference datasets

A `dataset_changes` page carries scoped opaque catalog cursors and ordered changes. An available change includes a manifest containing a dataset ID, immutable integer version, title and nonnegative item count. Archived, deleted and revoked changes carry the dataset ID and status. Servers must supply every historical version needed by authorized pinned forms. Dataset availability notices are explicit. Row removal is represented by a newer immutable snapshot omitting an item.

`dataset_items` carries a dataset ID and version, the echoed opaque input cursor, a nullable next cursor and up to 500 unique items. Each item has a stable string ID, label and optional JSON attributes. A null next cursor marks completion and total unique items must match the manifest count. The SDK commits rows and progress together, rejects duplicate IDs across pages and exposes a version for lookup only when complete.

A form may include `datasetBindings`, a list of distinct nonempty JSON Pointers, dataset IDs, pinned versions and `single` or `multiple` selection. Respondents submit stable item IDs as JSON string values or arrays. JSON Schema governs required and nullable values; the SDK validates membership against complete authorized snapshots before new queue operations. See the [dataset-bound form example](../protocol/v1/examples/dataset-bound-form.json).

### Submission identity and receipts

A `clientId` identifies a logical record for its entire lifetime. `operationId` is a new UUID for each deliberately queued submission revision. Retrying the same operation sends the same immutable data and identifiers. Clients generate and persist IDs before transmission. Servers must deduplicate operations within the authenticated scope, compare immutable payloads, and return the original accepted receipt for a verified replay. Retrying with a modified payload under the same operation is rejected. Each result identifies both operation and client ID. A batch contains at most 500 operations, with each operation ID and client ID appearing once in that batch.

An accepted or already accepted receipt binds the local operation to a stable server submission ID and accepted revision. A rejected receipt has an actionable code, message and retryable flag. Missing receipts leave records pending. Duplicate, foreign, and malformed receipts invalidate the response before any local write is made. Batch receipts can be out of order. Persist accepted receipts before deleting data, releasing attachments or marking an operation synced.

A submission may include up to 100 distinct `attachmentIds`. Each ID must resolve to an accepted, scanned attachment belonging to the same authorized logical record and form. A new record omits `correction`. A correction upload contains a `commandId` and `baseRevision` received from the server. The revision must match the currently authorized correction request. The server atomically saves a new revision of the same logical record and keeps history. The initial accepted revision is 1, and a successful correction advances its base revision by exactly one. A rejected stale edit stays available locally for authorized recovery.

### Server commands

Commands are durable, authenticated and scoped to an installation/authorized principal. Each has a stable command UUID, target logical and server record IDs, expected server revision and issue timestamp. A `delete_submission` requests local deletion of an acknowledged revision. A `return_to_draft` contains a nonempty reason, optional JSON Pointer field paths and due date. Return-to-draft may also include a snapshot of that one previously accepted record, including the original form version, for recovery after local purge. Server authorization applies to issuing the command and providing the snapshot. No general response dataset is downloaded. A `cancel_command` addresses an unexecuted command using `targetCommandId` and `targetAction` with the same record IDs and expected revision. The cancellation uses its own UUID. It cannot reference itself or another cancellation.

The SDK must atomically persist a command outcome with the associated local state change. Repeated delivery is idempotent, and losing a receipt must not cause deletion or reopen effects to repeat. A mismatched or outdated revision must not overwrite a newer edit. An acknowledged deletion never deletes the authoritative server record. Retention and permission revocation policies require explicit scope and must account for unsent work. Commands use a fixed allowlist. Unknown versions/actions are rejected by this release's protocol validator.

The receipt reports `applied`, `already_applied`, `deferred`, or `rejected` and has a stable command ID. A `command_receipt_acknowledgements` response echoes the exact receipt outcomes the server has durably recorded, allowing a partial result. The SDK reconciles the echo before clearing pending receipt delivery. A deferred command can be redelivered with identical content. Deferred and rejected outcomes include a machine-readable code and optional user-facing explanation. A command may be deferred when its dependencies are missing or unacknowledged local work needs resolution. A command receipt is distinct from a submission receipt. Withdrawal produces an applied cancellation receipt and a terminal rejected target receipt with code `command_cancelled`, even if the target has never been delivered. A previously applied target cannot be undone by withdrawal. The server must support both outcomes, stop future execution authorization and reconcile late receipt delivery across installations. See [the withdrawal contract](SERVER_COMMANDS.md#withdraw-a-command-before-it-takes-effect).

### Current implementation status

The protocol and Dart-side decoding and receipt correlation are implemented. The Dart [submission coordinator](SUBMISSION_SYNC.md) now implements one bounded upload pass through replaceable scoped storage and transport contracts. A [persistent queue state machine](PERSISTENT_OUTBOX.md) now implements durable operation reservations and retry scheduling over a storage adapter. The offline catalog now implements paged definition downloads, pinned response validation, versioned reference dataset downloads and membership validation through scoped adapters. The [server command coordinator](SERVER_COMMANDS.md) applies and acknowledges scoped return-to-draft and deletion commands, and the outbox implements receipt-driven JSON payload retention. The [native SQLCipher adapter](ENCRYPTED_STORAGE.md) now verifies encrypted persistence and process recovery; the Flutter wrapper provides scoped secure key provisioning. The [attachment coordinator](ATTACHMENTS.md) imports encrypted chunks and gates submission upload on verified scan acceptance. The [native HTTP transport](HTTP_TRANSPORT.md) implements all five scoped transport interfaces with deadline enforcement, bounded response parsing and typed failures. Mobile device verification, cross-device command lifecycle, server-side scan processing, authentication/enrollment and GadaInfo server routes remain integration milestones. The initial positive and negative fixtures are fictional and language independent. The Python checker also validates example answer payloads against their form schema. Dart checks the protocol envelope, identity and receipt invariants and validates new responses against locally cached form schemas. The [independent reference server](../reference_server/README.md) implements authoritative response-schema and dataset-selection validation, single-installation review commands and correction revision history for fictional local data. GadaInfo server-side validation and full cross-platform conformance remain release requirements.
