# Encrypted native storage and Flutter integration

`gada_sync_sqlite` implements the complete core persistence interface using SQLCipher. `gada_sync_flutter` provides a Flutter key provider and an application support directory entry point. The native package can also be consumed by Dart programs with their own secure credential provider. The SDK remains in prerelease development. The storage is designed for a single owned instance per authenticated collection scope.

## Configure the consuming application

The application must select the SQLCipher native build in its own `pubspec.yaml`. Dart's [SQLite3 native hook options](https://pub.dev/documentation/sqlite3/latest/topics/hook-topic.html) describe the available sources. The SDK has a Dart 3.10 minimum for this package. The wrapper was verified on Flutter 3.47.7 with Dart 3.13.5. The following configuration applies to a checkout of the public repository during development.

```yaml
dependencies:
  gada_sync_flutter:
    path: ../gadainfo-sync/packages/gada_sync_flutter
hooks:
  user_defines:
    sqlite3:
      source: sqlcipher
```

Call after the user's authenticated scope has been established. Persist the same installation ID across legitimate app restarts, and preserve the stable storage directory for that app installation.

```dart
import 'package:gada_sync_flutter/gada_sync_flutter.dart';

final store = await openFlutterSyncStore(scope: authenticatedScope);
final outbox = PersistentSubmissionOutbox(persistence: store);
final catalog = OfflineFormCatalog(persistence: store);
final datasets = OfflineReferenceDatasets(persistence: store);
// Connect the scoped transports before starting synchronization.
```

To retire a scope, stop upload and command coordinators and cancel observers, then await `store.close()`. Closing prevents new work, drains the active upload and local transactions, releases the database connections and closes the invalidation stream. This intentionally preserves pending work and the device-bound key for the next authenticated session. Only expose an old scope again after the host has authenticated and authorized it. Cross-device reassignment, key deletion and verified account retirement are later integration workflows. The host must never delete a key or storage file while unsent data is still needed.

## Storage and key lifecycle

A hash of the four scope identifiers names the database and its associated key record. The encrypted metadata also binds the file to the complete scope, so a copied file cannot be reopened as another scope merely by renaming it. Each scope's storage key is generated independently with a cryptographically secure random source. The key provider persists a pending provisioning record before creating the database, then marks the record ready after the encrypted schema commits and the file header is checked. An interrupted initial open can resume using the pending key. A missing key with a database present, a missing database with a ready key, a wrong key, plaintext storage or an unrecognized schema fails closed. No recovery path silently resets a user's data.

The Flutter provider uses an isolated secure-storage namespace, AES-GCM with RSA-OAEP wrapping on Android through `flutter_secure_storage`, and device-bound first-unlock Keychain availability on Apple platforms. Automatic reset on Android recovery errors is disabled. Background work after reboot requires the user to have unlocked the device. Platform-specific configuration and permission requirements are described in the [Flutter secure storage package documentation](https://pub.dev/packages/flutter_secure_storage).

Use the application-private storage directory. Before shipping, configure Android backup/data-extraction rules and iOS backup exclusion for both SDK storage files and credentials. The database is encrypted, but device-bound keys are intentionally not portable for automatic device restoration. An organization requiring export/recovery must implement an explicitly authorized, tested recovery policy. The wrapper's secure-storage dependency is newer than the legacy GadaInfo Flutter app's dependency. Rehearse credential compatibility and migration when integrating the existing app. The SDK never copies or overwrites legacy credentials.

On startup the adapter checks `PRAGMA cipher_version`, verifies the key against the schema, and checks that the file has no plaintext SQLite header. SQLCipher encrypts database pages and journal contents. The SDK uses full SQLite commit synchronization, rollback journaling, memory-backed temporary storage, memory-security and secure-delete settings. This provides encrypted at-rest persistence and logical payload removal. Device storage snapshots, flash wear-leveling, app memory and external backups require additional platform controls; physical erasure is not guaranteed. See [SQLCipher's public API documentation](https://www.zetetic.net/sqlcipher/sqlcipher-api/).

## Transactions, ownership and limits

Each authenticated scope owns a separate data connection. A second, empty SQLite ownership file holds an exclusive transaction for the life of the store. The file contains no responses or credential data and serializes key provisioning and access across isolates/processes. Do not delete the ownership file while a store may be open. Concurrent open attempts report `ownershipUnavailable`; operating-system process termination releases the SQLite lock. The data connection itself has no long-lived transaction during upload network I/O. The adapter serializes transactions and upload sessions separately, supports concurrent application edits while an upload waits, and fences expired transaction and upload handles. Use one open instance for all coordinators of a scope. Running more than one scope in the same app is supported by distinct files and keys.

The native database contains indexed tables for immutable form versions, form availability, pinned dataset bindings, dataset metadata and items, drafts, operations, command outcomes and cursor metadata. Query the queue and command status through core APIs. Ready-operation selection and aggregate counts share the same eligibility predicate. Dataset searches preserve the core's UTF-16 cursor ordering and case-insensitive matching. JSON payloads stay in the versioned core storage representations. Atomic transactions commit effects and receipts together, and emit invalidation only after successful committed mutations or an ambiguous commit boundary where a reread is necessary. Uncommitted changes roll back on error or process termination.

SQLite schema version 2 adds encrypted attachment chunks and indexed record references. A version 1 database upgrades in a single transaction, preserving prior queues and cursors. Initialization is transactional. Any future version requires an explicit forward migration before the version is changed. An unsupported schema remains untouched. `SqliteStoreException` exposes fixed failure categories without native exception text, SQL, keys or filenames. An SQLite disk-full error is reported as `insufficientStorage`; retain queued work and retry after storage is available. A connection whose rollback cannot be confirmed must be closed and reopened. A physical low-storage stress test on mobile remains a release gate.

SQL runs synchronously in the Dart isolate. Queries use indexed, bounded pages and SQL aggregate counts. For heavy import or large installations, own the SDK in a dedicated worker isolate and pass application-level messages to the UI. The [attachment import and transfer engine](ATTACHMENTS.md) uses bounded encrypted chunks. Concrete HTTP adapters, foreground scheduling, device background task integration and actual mobile performance measurements are upcoming work. This wrapper does not render forms or change the existing Flutter app's collection flow.

## Verification

Run `dart pub get`, `dart analyze --fatal-infos` and `dart test` in `packages/gada_sync_sqlite`. Run `flutter pub get`, `flutter analyze --fatal-infos` and `flutter test` in `packages/gada_sync_flutter`. Native test fixtures cover encrypted file bytes, unkeyed reads, wrong/missing keys, scope isolation, ownership conflict, reopen, transaction rollback, commit notifications, dataset pagination and blocked dependencies, command receipts, retention and actual child-process termination while a write transaction is open. The child exits with a reserved upload attempt; the reopened database retains the attempt and rolls back the incomplete write. Flutter's test uses a mocked secure platform key provider with a real encrypted database. Android/iOS hardware security behavior, OS background scheduling, backup configuration and physical device tests remain to be verified.

The [synchronization lifecycle guide](SYNC_LIFECYCLE.md) describes foreground ownership and the background worker helper, which retries if another isolate owns the store.
