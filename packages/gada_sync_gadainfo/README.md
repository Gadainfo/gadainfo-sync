# gada_sync_gadainfo

Native Dart adapter for connecting GadaInfo Sync to a GadaInfo Core API. It works alongside the platform-neutral `gada_sync_core`, `gada_sync_http` and the persistence adapter of your choice. The host owns the ordinary GadaInfo user login, refresh, SSO, MFA and logout. The adapter enrolls one device installation and automatically obtains short-lived installation-scoped bearer tokens.

## Integrate from Flutter

Add the prerelease packages through the repository's path dependencies. The Flutter package supplies a device-only secure installation store and the encrypted SQLite response store. Use a GadaInfo Core API that supports client-generated idempotent enrollment and revocation tombstones.

```dart
final account = GadaInfoAccount(
  coreUri: Uri.parse('https://api.example.org/core/'),
  organizationId: signedInUser.organizationId,
  userId: signedInUser.id,
);
final knownLogin = GadaInfoSession.fromAccessToken(
  account: account,
  accessToken: retainedUserAccessToken,
);
final enrollment = GadaInfoEnrollmentClient(
  identity: knownLogin.identity,
  store: const FlutterGadaInfoInstallationStore(),
  session: () async {
    // Host-owned access-token refresh for this exact login.
    final token = await appAuth.currentUserAccessToken();
    return token == null
        ? null
        : GadaInfoSession.fromAccessToken(account: account, accessToken: token);
  },
  isSessionCurrent: () => appAuth.activeIdentity == knownLogin.identity,
);
final connection = await enrollment.open();
final store = await openFlutterSyncStore(scope: connection.scope);
final pass = SyncPassCoordinator(
  persistence: store,
  submissionTransport: connection.submissions,
  formTransport: connection.forms,
  datasetTransport: connection.datasets,
  commandTransport: connection.commands,
  attachmentTransport: connection.attachments,
);
final scheduler = SyncScheduler(coordinator: pass);
final lifecycle = FlutterSyncLifecycle(scheduler: scheduler);
```

The example assumes the app imports `gada_sync_gadainfo` and `gada_sync_flutter`, and implements its own `appAuth` and signed-in user model. Keep the active identity available when offline, even if its most recent user token is expired. The first enrollment requires connectivity. Subsequent `open()` calls for a confirmed installation recover the same scope without a network request, allowing access to the cached forms and local drafts. HTTP requests will renew the installation token as needed.

On a confirmed authentication failure, refresh the normal login token for the same session, await `connection.refreshCredentials()`, then call `scheduler.credentialsRefreshed()`. A newly established login session requires a new enrollment client. When the active account or session changes, fence the old identity and close the adapter, lifecycle and store. Closing the adapter cancels active request I/O and retains installation credentials and offline work.

```dart
enrollment.close();
await lifecycle.close();
await store.close();
```

To revoke a device deliberately, close its sync lifecycle and store, then call `await enrollment.revoke()` while the owning normal login is still valid. A revoked or pending-revocation installation cannot reopen. When a revoke response is lost, retry `revoke()` using the same stored account. `openNewInstallation()` explicitly creates a new scope after confirmed revocation. Previous encrypted data remains in its old installation scope. The host is responsible for any recovery of that local work.

## Identity, storage and recovery

- The canonical Core API root, organization and user identify the secure installation record. The installation ID is added to the response-store scope. Trailing slashes do not change the identity. Deployment, path, organization and user changes cannot reuse another account's record.
- The first enrollment persists a cryptographically random installation UUID and 256-bit secret in a pending secure record before requesting registration. An interrupted response or local commit retries the exact same identity and secret. The server stores the secret hash and checks the live user session, organization, permissions and installation identity.
- The adapter checks the returned JWT's issuer, audience, organization, user, session, installation ID and expiry for correlation. Server signature verification and live authorization remain authoritative. Normal user tokens never travel to synchronization data routes. The adapter holds access tokens in memory only.
- Confirmed capabilities determine which optional transport getters are available. A removed capability retires the connection; reopen the same installation and rebuild the coordinator with the new capability set. An added capability becomes available when opening the next connection.
- Native hosts implement `GadaInfoInstallationStore` with an account-scoped exclusive lock across isolates/processes, and a `GadaInfoInstallationSlot` with atomic, durable reads/writes in secure credential storage. The opaque record contains the enrollment secret. Never log it or store it in plaintext. A storage error must throw; `null` means genuinely unprovisioned. The Flutter implementation uses native secure storage plus a SQLite ownership file containing a nonsecret provisioning marker. If that secure record disappears, the marker prevents silent re-enrollment.
- Explicit loopback HTTP requires `allowInsecureLoopback: true`. Normal operation uses HTTPS and the shared bounded HTTP connection, which refuses redirects and sanitizes failures. Keep the requested enrollment timeout within your synchronization and background execution budget.

## Endpoint contract

The following GadaInfo-specific operations are relative to the configured Core API root. They use a normal authenticated user token. Data synchronization uses the generic [v1 transport contract](../../docs/HTTP_TRANSPORT.md) with the resulting scoped token.

| Method and route | Body | Response |
| --- | --- | --- |
| POST `/sync/v1/installations` | `installationId`, `installationSecret`, `register: true` | Installation ID, scoped token, `expiresIn`, capability list |
| POST `/sync/v1/installations` | `installationId`, `installationSecret` | Renewed scoped token and capabilities |
| DELETE `/sync/v1/installations/:id` | `installationSecret` | `revoked: true` |

Initial registration is idempotent and cannot reactivate a revoked identity. For ambiguous pending enrollment, revocation creates a revoked identity even when the original registration has yet to arrive. Legacy server-generated enrollment remains supported by the backend for existing callers. The adapter requires the durable registration extension.

## Verification

Loopback tests exercise lost replies, interrupted credential writes, expiry, refresh coalescing, scope changes, malformed responses, capability downgrade, revocation races and recovery. The Flutter store tests verify cross-owner exclusion and failure when a provisioned secure credential is missing. The optional `tool/local_backend_smoke.dart` receives a fictional fixture from the GadaInfo backend integration harness on stdin. It accepts only literal loopback HTTP and verifies real enrollment, form download, JSON submission, receipt replay, offline reopen, renewal and revocation. No application credentials are printed. Deployed API rollout, unattended installation enrollment, physical device validation and legacy Flutter app migration remain release milestones.
