# Independent reference server

Run the GadaInfo Sync protocol locally with your own JSON form definitions and fictional response data. This development reference server uses Python and SQLite, with JSON Schema 2020-12 validation. It implements scoped authentication, paginated form and reference-dataset catalogs, response validation, immutable operation deduplication, durable submission receipts and single-installation review commands.

Try the [Flutter field collection example](../examples/field_collection/README.md) for an interactive walkthrough of the same local API.

## Run locally

From the repository root, in a Python 3.10+ environment:

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r tools/requirements.txt
```

Create a disposable database and enroll a fictional collector. The command returns the local numeric scope ID and a generated bearer token. Retain the token for the client session.

```sh
DEMO_DIR="$(mktemp -d)"
python -m reference_server --database "$DEMO_DIR/server.sqlite" enroll \
  --organization fictional-org --principal collector --installation demo-device
```

For a newly created database, the first scope ID is 1. Publish the example form, or provide your own `form_definition` envelope with a JSON Schema 2020-12 object schema.

```sh
python -m reference_server --database "$DEMO_DIR/server.sqlite" publish-form \
  --scope 1 protocol/v1/examples/form-definition.json
python -m reference_server --database "$DEMO_DIR/server.sqlite" serve --port 8108
```

The service listens on `http://127.0.0.1:8108`. Use that API root with `gada_sync_http` and enable explicit loopback HTTP for this local demonstration. Supply the generated token through the SDK's scoped authorization callback. See [HTTP transport](../docs/HTTP_TRANSPORT.md) and [lifecycle integration](../docs/SYNC_LIFECYCLE.md).

From another terminal, the local administrator can review the accepted JSON records:

```sh
python -m reference_server --database "$DEMO_DIR/server.sqlite" submissions --scope 1
```

Use the same disposable database path in both terminals.

## Reference datasets

The `publish-dataset` command takes a dataset manifest JSON object and a JSON array of items. To use the included fictional roster, extract those from the shared fixtures and publish before the form that binds to them.

```sh
python -c 'import json; print(json.dumps(json.load(open("protocol/v1/examples/dataset-changes.json"))["changes"][0]["manifest"]))' > "$DEMO_DIR/manifest.json"
python -c 'import json; print(json.dumps(json.load(open("protocol/v1/examples/dataset-items.json"))["items"]))' > "$DEMO_DIR/items.json"
python -m reference_server --database "$DEMO_DIR/server.sqlite" publish-dataset \
  --scope 1 "$DEMO_DIR/manifest.json" "$DEMO_DIR/items.json"
python -m reference_server --database "$DEMO_DIR/server.sqlite" publish-form \
  --scope 1 protocol/v1/examples/dataset-bound-form.json
```

To publish a new version, increment its version number and retain any historical definitions/datasets referenced by pending local records. Republishing unchanged content is idempotent, and replacing existing version content is rejected. Scoped availability changes are explicit:

```sh
python -m reference_server --database "$DEMO_DIR/server.sqlite" availability \
  --scope 1 forms attendance-demo revoked
python -m reference_server --database "$DEMO_DIR/server.sqlite" revoke --scope 1
```

The availability command changes access to that resource. The revoke command invalidates every credential for the specified installation scope. Enrollment with the same organization, principal and installation issues a new token for that scope. Tokens expire after 24 hours by default. Catalog and submission data are isolated per installation in this local reference implementation. The CLI is the trusted provisioning boundary and is available to the database owner.

## Return a record for correction or request local deletion

First inspect accepted records with the `submissions` command. Use the record's `clientId` from the accepted JSON. With the corresponding scope and ID, the local administrator can issue a review:

```sh
python -m reference_server --database "$DEMO_DIR/server.sqlite" issue-command \
  --scope 1 return_to_draft --client-id "$CLIENT_ID" \
  --reason "Confirm the fictional attendance status" --field /attendance
```

An optional `--due-at` accepts an RFC 3339 UTC timestamp such as `2027-01-01T12:00:00Z`. The due date is advisory metadata for the collector. The returned command includes the record's original accepted response snapshot, enabling recovery after local purge. Enable `commandTransport: transport.commands` in the SDK synchronization pass to receive it. The SDK exposes the review reason, affected fields and due date in the editable draft. When the corrected response is uploaded using a new operation ID, the server checks ownership, command delivery, pinned form version and expected current revision before advancing the same submission ID. Earlier accepted revisions remain visible through the local administrator's submission history.

To request deletion of a current acknowledged local record:

```sh
python -m reference_server --database "$DEMO_DIR/server.sqlite" issue-command \
  --scope 1 delete_submission --client-id "$CLIENT_ID"
python -m reference_server --database "$DEMO_DIR/server.sqlite" commands --scope 1
```

Command outcomes are persisted and acknowledged with exact receipt echoes. Deferred outcomes are eligible for redelivery; late deferred receipts cannot regress a terminal outcome. Corrections can be accepted after the authorized command was durably marked delivered even when the acknowledgement reply was lost. Review command issuance is serialized for a record revision to prevent overlapping work. A deletion command purges the matching client-side accepted payload; the administrator can still inspect the authoritative server record. The local reference database upgrades version 1 to version 2 transactionally and retains previous accepted operations.

## Current scope and limitations

- Durable scoped form and dataset publications and availability events; opaque cursor tokens cannot be used across scopes or feeds.
- Server-authoritative validation of the exact pinned response schema and dataset selections. External schema retrieval is disabled.
- Atomic accepted records and receipts in SQLite; duplicate uploads recover the stable receipt and changed payloads under existing operation IDs are rejected. Rejected attempts retain a fingerprint and error outcome.
- No general submission download endpoint. Accepted records can be inspected through the local administrative CLI.
- Return-to-draft and deletion commands, exact acknowledgement echoes, correction authorization and retained revision history operate within one enrolled installation. Withdrawal commands, closing an applied review without a correction, cross-device reassignment and scanner-verified attachments remain follow-on reference-server work. Unimplemented attachment endpoints and attachment references fail explicitly.
- The server is bound to IPv4 loopback and uses an unencrypted local SQLite database. Use it only with fictional records for development and interoperability tests. A deployment intended for real data requires appropriate durable storage, authorization, encryption and media scanning.

## Verification

```sh
python -m unittest reference_server.test_server -v
cd packages/gada_sync_sqlite
dart pub get
dart test test/reference_server_test.dart
```

The native Dart test automatically creates a disposable Python server database, enrolls a fictional collector, publishes form and roster definitions, and runs the real encrypted SQLite client and HTTP transport through offline capture, failed network attempt, restart, reconnect, verified upload, receipt-driven payload purge, return-to-draft snapshot recovery, correction resubmission and explicit local deletion. All server and device state is created in temporary directories.
