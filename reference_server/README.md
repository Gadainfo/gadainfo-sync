# Independent reference server

Run the GadaInfo Sync protocol locally with your own JSON form definitions and fictional response data. This development reference server uses Python and SQLite, with JSON Schema 2020-12 validation. It implements scoped authentication, paginated form and reference-dataset catalogs, response validation, immutable operation deduplication and durable submission receipts.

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

## Current scope and limitations

- Durable scoped form and dataset publications and availability events; opaque cursor tokens cannot be used across scopes or feeds.
- Server-authoritative validation of the exact pinned response schema and dataset selections. External schema retrieval is disabled.
- Atomic accepted records and receipts in SQLite; duplicate uploads recover the stable receipt and changed payloads under existing operation IDs are rejected. Rejected attempts retain a fingerprint and error outcome.
- No general submission download endpoint. Accepted records can be inspected through the local administrative CLI.
- Review commands, corrections and scanner-verified attachments are future reference-server milestones. Calls to unsupported endpoint families fail explicitly, and submissions referencing unimplemented capabilities receive a per-record rejection.
- The server is bound to IPv4 loopback and uses an unencrypted local SQLite database. Use it only with fictional records for development and interoperability tests. GadaInfo production storage routing, enrollment, access controls, media scanning and deployment are separate integrations.

## Verification

```sh
python -m unittest reference_server.test_server -v
cd packages/gada_sync_sqlite
dart pub get
dart test test/reference_server_test.dart
```

The native Dart test automatically creates a disposable Python server database, enrolls a fictional collector, publishes form and roster definitions, and runs the real encrypted SQLite client and HTTP transport through an offline capture, failed network attempt, restart, reconnect, verified upload and receipt-driven payload purge. All server and device state is created in temporary directories.
