# Synchronization lifecycle

The SDK provides a bounded synchronization pass, an automatic foreground scheduler and a Flutter lifecycle wrapper. Each instance operates on one authenticated scope and one persistence owner.

## Foreground setup

Use the same store for form editing, draft submission and synchronization. The transport instances are created by the host app and must be bound to the active scope. For GadaInfo authentication, the [GadaInfo enrollment and connection guide](../packages/gada_sync_gadainfo/README.md) supplies the scope, capability-gated transports and secure installation store.

```dart
final store = await openFlutterSyncStore(scope: authenticatedScope);
final pass = SyncPassCoordinator(
  persistence: store,
  submissionTransport: submissionTransport,
  formTransport: formTransport,
  datasetTransport: datasetTransport,
  commandTransport: commandTransport,
  attachmentTransport: attachmentTransport,
);
final scheduler = SyncScheduler(coordinator: pass);
final lifecycle = FlutterSyncLifecycle(scheduler: scheduler);

final draft = await pass.outbox.createDraft(
  formId: formId,
  formVersion: formVersion,
  data: response,
);
await pass.outbox.submitDraft(draft);

// On logout, scope changes or disposal:
await lifecycle.close();
await store.close();
```

The app can listen to `scheduler.watchState()`, `pass.watchStage()` and `pass.outbox.watchStatus()` to show synchronization progress, saved local work and confirmed receipts. Use `scheduler.requestSync()` for manual refresh. When the authentication provider has successfully refreshed credentials for the same scope, call `scheduler.credentialsRefreshed()`.

The host must retire the lifecycle before changing accounts or organizations, and fence each transport against its current authenticated session. The SDK checks the scope reported by all enabled transports and persistence. A scope change retires the scheduler. Close the old owner before opening a background worker or a replacement foreground store.

## Scheduling and dependency order

A remote pass refreshes the form catalog, dataset manifests, required dataset pages, and commands and their receipts. It then progresses attachments and uploads eligible queued responses. A local pass handles due transfers and pending command receipts without polling the catalogs or command feed again.

Dataset downloads are restricted to incomplete available or archived versions required by the latest available form or a retained draft/current pending or failed operation. Historical versions remain pinned to those records. Unrelated dataset manifests can be cached without downloading their contents. Each pass downloads at most one page per selected version, with a configurable limit on the number of versions.

The scheduler responds to:
- App resume and connectivity availability changes.
- Committed queue and cache changes.
- The earliest durable submission or attachment retry deadline.
- A bounded remote polling interval (one minute by default).
- Explicit user refresh.

Concurrent triggers coalesce. By default passes start at least 500 milliseconds after the previous pass finishes. A temporary failure applies a capped exponential retry delay with jitter; a positive server Retry-After can extend the delay. Connectivity changes and manual refresh preserve that delay. Authentication failure pauses work until the host explicitly refreshes credentials. Unknown connectivity permits an actual bounded request. Reported network availability is a hint and cannot establish internet reachability, server health or authorization.

Suspending the app or losing connectivity prevents additional stages from starting. An already-started bounded stage can finish. The host provides adapters that enforce request deadlines and response size limits, including actual cancellation of network I/O. The scheduler itself uses a soft lifecycle boundary; it cannot interrupt arbitrary adapter code.

## OS-dispatched background jobs

Use `runFlutterBackgroundSync` from a host-owned Android or iOS worker. Register the worker with the OS through an integration such as [Workmanager](https://pub.dev/packages/workmanager). The job payload should contain the opaque storage ID, obtained with `syncStorageId(scope)`. Resolve credentials separately through host-managed secure session storage.

```dart
final result = await runFlutterBackgroundSync(
  expectedStorageId: storageIdFromJob,
  resolveAuthenticatedScope: currentAuthenticatedScope,
  createCoordinator: (store) => SyncPassCoordinator(
    persistence: store,
    submissionTransport: createSubmissionTransport(store.scope),
    formTransport: createFormTransport(store.scope),
    datasetTransport: createDatasetTransport(store.scope),
    requestTimeout: const Duration(seconds: 5),
    maxDatasetPagesPerPass: 1,
    maxAttachmentChunksPerPass: 1,
    batchSize: 20,
  ),
  budget: const Duration(seconds: 25),
);
```

Configure all transports for the authorized worker scope and short enforced deadlines. The helper opens the encrypted store, rechecks authorization, runs one pass, and closes its coordinator and store. If foreground ownership is already held, the worker returns retry. A worker receiving a job for a different authenticated scope skips it.

Map the result to the platform's job completion/retry policy:

| Disposition | Meaning |
|---|---|
| completed | The pass finished with no remaining known local work or remote page backlog. |
| retry | Ownership conflict, recoverable failure, elapsed budget, or more work remains. Honor platform backoff and known retry hints. |
| skipped | The authenticated scope is unavailable or different, or credentials require refresh. |
| failed | Storage encryption/schema or coordinator configuration must be resolved. |

The elapsed budget is checked before starting subsequent stages. It does not impose a hard wall-clock timeout on an adapter already executing. Android and iOS determine when and whether background jobs run, and iOS may suspend or terminate background execution. Local work remains durable even when no job is granted. Reconnection while foreground supports normal automatic sync independently of platform job scheduling.

## Verification and remaining work

Automated tests cover dependency-aware downloads, coalesced reconnect triggers, committed local work, suspension during a request, credential refresh, server throttling, stale Flutter connectivity checks and exclusive foreground/background database ownership. Native SQLCipher tests verify historical draft dataset selection. Actual Android/iOS job registration, background execution, battery/network measurements and deployed API compatibility remain release milestones. See the [roadmap](ROADMAP.md) for current status.

Flutter lifecycle APIs and connectivity behavior are described in the [AppLifecycleListener documentation](https://api.flutter.dev/flutter/widgets/AppLifecycleListener-class.html) and [connectivity_plus package documentation](https://pub.dev/packages/connectivity_plus).

The [HTTP transport contract](HTTP_TRANSPORT.md) describes the corresponding authenticated native HTTP endpoints, deadlines and response handling.
