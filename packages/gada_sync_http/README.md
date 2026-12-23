# gada_sync_http

A native Dart HTTP transport for the public GadaInfo synchronization protocol. Use it from Flutter mobile/desktop or a Dart command-line client with `gada_sync_core` and the persistence adapter of your choice. The [HTTP contract](../../docs/HTTP_TRANSPORT.md) specifies the endpoints, authentication, deadlines and response bounds.

```dart
final http = SyncHttpTransport(
  baseUri: Uri.parse('https://your-backend.example/api/'),
  scope: authenticatedScope,
  authorization: loadCurrentScopeAuthorization,
  isScopeCurrent: () => currentScope == authenticatedScope,
);
final pass = SyncPassCoordinator(
  persistence: store,
  submissionTransport: http.submissions,
  formTransport: http.forms,
  datasetTransport: http.datasets,
  commandTransport: http.commands,
  attachmentTransport: http.attachments,
);
await pass.runOnce();
await pass.close();
http.close();
```

The host implements authentication and credential refresh, uses a scope-specific bearer token, and retires the transport on logout or scope change. The adapter uses standard TLS validation and disables redirects. For GadaInfo enrollment, token renewal and revocation, use [gada_sync_gadainfo](../gada_sync_gadainfo/README.md), which reuses the same bounded HTTP connection.
