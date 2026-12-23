# HTTP transport and endpoint contract

The public v1 wire models define JSON message shape and identity semantics. The native Dart `gada_sync_http` package implements this HTTP mapping for all existing synchronization transports. The prefix is relative to a caller-provided API root. An independent backend can implement the same contract. The GadaInfo development backend now implements the form, dataset, submission, command and attachment routes with user-session installation enrollment and authoritative authorization. The [GadaInfo-specific client adapter](../packages/gada_sync_gadainfo/README.md) connects the user session to these scoped routes. Deployed API compatibility and mobile-device verification remain integration milestones.

## Authentication

Every request sends `Authorization: Bearer <scope-specific-access-token>` and accepts JSON. The server derives organization, principal, installation, form access and entitlements from authenticated credentials and its own authorization state. It must check them on each request, including immutable operation replays, historical dataset versions, attachment chunks and command receipts. A caller-provided scope or record ID never establishes permission.

For GadaInfo, use the [enrollment adapter](../packages/gada_sync_gadainfo/README.md). Independent backend hosts supply a callback that resolves the current scoped bearer token and an immediate check of whether this scope is still the active session. The adapter checks both before transmission and checks the active scope while receiving a response. Use a separate transport instance for each authenticated scope. Retire the old lifecycle, transport and database owner when the active account or installation changes. After successful refresh for the same scope, use the scheduler's `credentialsRefreshed()` method.

HTTPS is required with the platform's usual certificate and hostname validation. Explicit loopback HTTP for development accepts only literal `127.0.0.1` or `::1`. The adapter rejects base URLs with embedded credentials, queries or fragments, disables redirects, and uses direct connections. Hosts requiring a custom proxy or certificate trust integration need an appropriate transport implementation.

## Endpoints

For a base URI of `https://your-backend.example/api/`, the prefix is `/api/sync/v1`.

| Method and relative path | Request | Successful response |
|---|---|---|
| GET `/forms` | `limit`, optional opaque `cursor` | `form_changes` |
| GET `/datasets` | `limit`, optional opaque `cursor` | `dataset_changes` |
| GET `/datasets/items` | `datasetId`, `version`, `limit`, optional opaque `cursor` | `dataset_items` |
| POST `/submissions` | `submission_batch` | `submission_receipts` |
| GET `/commands` | `limit` | `command_batch` |
| POST `/commands/receipts` | `command_receipts` | `command_receipt_acknowledgements` |
| PUT `/attachments/{attachmentId}` | `attachment_manifest` | `attachment_progress` |
| PUT `/attachments/{attachmentId}/chunks` | `offset` query parameter, binary body and `X-Chunk-SHA256` header | `attachment_progress` |

Every successful response carries `Content-Type: application/json` and one valid protocol message. JSON requests also use `application/json`. The initial page omits `cursor`; the echoed input cursor is JSON null. Opaque cursors and dataset IDs are URI-encoded query parameters. No access tokens are included in query strings.

The [wire protocol](PROTOCOL.md) specifies the limits, immutable payload identity and cursor/receipt correlation. The HTTP adapter parses wire models; core coordinators verify response correlation and atomically commit local results. A server must return per-operation rejection details in a successful submission receipts envelope when it can classify an individual operation. Missing receipts leave affected records pending.

### Attachment transfers

A manifest PUT is an idempotent registration or inspection for the supplied attachment ID. The server validates the same immutable manifest and returns durable progress. Subsequent chunk PUTs use an exact zero-based byte offset, `Content-Type: application/octet-stream` and the lowercase hexadecimal SHA-256 digest in `X-Chunk-SHA256`. Each nonfinal chunk has exactly 256 KiB. A replay with the same bytes and offset must recover the same durable progress without appending data twice. A conflicting replay is rejected. Server-side authorization resolves the registered manifest, verifies chunks, total SHA-256, media policies and malware scan status. The attachment becomes eligible for reference in a submission only after the server durably returns verified accepted progress.

## Deadline and failure behavior

Each request has a wall-clock deadline across asynchronous credential resolution, connection establishment, upload and full response consumption. Timeout force-closes the request's HTTP client to stop local network I/O. Credential callbacks must manage their own cancellation if needed; a late credential response cannot trigger a new network request after timeout. A server may have committed an operation before its reply was lost. The outbox retries the same persisted operation ID and payload, following the [idempotency contract](PROTOCOL.md#submission-identity-and-receipts).

Default request and decoded response limits are 16 MiB each, configurable per instance. Oversized requests or invalid, oversized, malformed or wrong-content-type responses produce a sanitized format error. Streamed and compressed responses are counted by bytes received after decompression. Batch sizes should be chosen according to the server's response limits and form sizes. The adapter creates one HTTP client per request to isolate force-close behavior. It performs no implicit request retry; durable core coordinators control retry scheduling.

| HTTP outcome | SDK failure kind |
|---|---|
| 401, 403 | authentication |
| 408 | timeout |
| 429 | throttled |
| 5xx | server |
| Other non-2xx, including 3xx | unknown |
| TLS, socket or HTTP connection failure | network |

A valid Retry-After (delay-seconds or HTTP-date) is carried as a retry hint. Raw non-success response bodies are not read into error messages. Malformed JSON errors omit the source content. Response body values, source records and tokens are never logged by the transport. The host may show the scheduler's value-free diagnostics.

## Using the transport

```dart
final transport = SyncHttpTransport(
  baseUri: Uri.parse('https://your-backend.example/api/'),
  scope: authenticatedScope,
  authorization: () async {
    final session = await loadSession();
    if (session == null) return null;
    return SyncHttpAuthorization(
      scope: session.scope,
      accessToken: session.accessToken,
    );
  },
  isScopeCurrent: () => currentScope == authenticatedScope,
);
final pass = SyncPassCoordinator(
  persistence: store,
  submissionTransport: transport.submissions,
  formTransport: transport.forms,
  datasetTransport: transport.datasets,
  commandTransport: transport.commands,
  attachmentTransport: transport.attachments,
);
```

Enable only the capabilities your backend implements. To run continuous foreground synchronization, use the [Flutter lifecycle guide](SYNC_LIFECYCLE.md). After closing the lifecycle or coordinator, close the HTTP transport and encrypted database. The transport can also be closed earlier to abort active requests during logout.

## Verification

Local loopback HTTP tests exercise the wire routes using fictional protocol fixtures, credential validation, URI encoding, redirect refusal, typed rate limits, response and request bounds, decoded compression limits, authentication timeout and a stalled response-body deadline. A disk-backed outbox test demonstrates replay after a lost HTTP response using the identical operation ID. The [independent reference server](../reference_server/README.md) implements scoped enrollment, paginated form and dataset catalogs, authoritative response validation, durable submission receipt replay, return-to-draft and deletion commands, command receipt echoes and correction revisions. A native integration test verifies offline encrypted capture, restart, real HTTP upload, review snapshot recovery, correction resubmission and explicit local deletion. GadaInfo server integration tests use isolated services and fictional records to verify the documented routes, including resumable attachments with real local ClamAV verification. Independent reference-server attachment endpoints and withdrawal commands, unattended device enrollment, deployed API compatibility and Android/iOS verification remain roadmap work.
