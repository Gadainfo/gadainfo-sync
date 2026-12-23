/// Flutter integration for GadaInfo's offline synchronization SDK.
library;

import 'dart:io';

import 'package:flutter/widgets.dart';
import 'package:flutter_secure_storage/flutter_secure_storage.dart';
import 'package:gada_sync_core/gada_sync_core.dart';
import 'package:gada_sync_sqlite/gada_sync_sqlite.dart';
import 'package:path/path.dart' as p;
import 'package:path_provider/path_provider.dart';

export 'package:gada_sync_core/gada_sync_core.dart';
export 'src/lifecycle.dart';
export 'src/gadainfo_installation_store.dart';
export 'package:gada_sync_sqlite/gada_sync_sqlite.dart';

/// Device credential storage for the SDK's per-scope database keys. A separate
/// namespace isolates these records from app session tokens and other secrets.
/// Recovery errors never reset the key store or discard pending data.
final class FlutterSyncDatabaseKeys implements SyncDatabaseKeyStore {
  static const _storage = FlutterSecureStorage(
    aOptions: AndroidOptions(
      storageNamespace: 'gada_sync_database',
      resetOnError: false,
    ),
    iOptions: IOSOptions(
      accountName: 'gada_sync_database',
      accessibility: KeychainAccessibility.first_unlock_this_device,
      synchronizable: false,
    ),
    mOptions: MacOsOptions(
      accountName: 'gada_sync_database',
      accessibility: KeychainAccessibility.first_unlock_this_device,
      synchronizable: false,
    ),
  );

  const FlutterSyncDatabaseKeys();

  @override
  Future<String?> read(String keyId) => _storage.read(key: keyId);

  @override
  Future<void> write(String keyId, String key) =>
      _storage.write(key: keyId, value: key);
}

/// Open the authenticated scope's durable store in the application support
/// directory. The host supplies the authenticated IDs and stops its sync
/// coordinators before closing/replacing the returned store.
Future<EncryptedSqliteStore> openFlutterSyncStore({
  required SyncScope scope,
  Directory? directory,
  SyncDatabaseKeyStore keys = const FlutterSyncDatabaseKeys(),
}) async {
  WidgetsFlutterBinding.ensureInitialized();
  final location =
      directory ??
      Directory(
        p.join((await getApplicationSupportDirectory()).path, 'gada_sync'),
      );
  return EncryptedSqliteStore.open(
    directory: location,
    scope: scope,
    keys: keys,
  );
}

/// A host background worker decides whether its OS job should be retried.
enum BackgroundSyncDisposition { completed, retry, skipped, failed }

final class BackgroundSyncResult {
  final BackgroundSyncDisposition disposition;
  final SyncPassResult? pass;
  const BackgroundSyncResult(this.disposition, {this.pass});
}

/// Execute one bounded pass from an OS-dispatched background isolate. The host
/// resolves the currently authorized scope from its own secure session storage;
/// the OS job payload contains only the expected opaque storage ID. The host
/// creates scope-fenced transports with short request deadlines. A foreground
/// owner causes a retry rather than simultaneous writes from two isolates.
Future<BackgroundSyncResult> runFlutterBackgroundSync({
  required String expectedStorageId,
  required Future<SyncScope?> Function() resolveAuthenticatedScope,
  required SyncPassCoordinator Function(EncryptedSqliteStore) createCoordinator,
  Directory? directory,
  SyncDatabaseKeyStore keys = const FlutterSyncDatabaseKeys(),
  Duration budget = const Duration(seconds: 25),
}) async {
  if (budget <= Duration.zero) {
    throw ArgumentError('Background budget must be positive');
  }
  WidgetsFlutterBinding.ensureInitialized();
  final elapsed = Stopwatch()..start();
  EncryptedSqliteStore? store;
  SyncPassCoordinator? coordinator;
  Future<BackgroundSyncResult> execute() async {
    try {
      final scope = await resolveAuthenticatedScope();
      if (scope == null || syncStorageId(scope) != expectedStorageId) {
        return const BackgroundSyncResult(BackgroundSyncDisposition.skipped);
      }
      if (elapsed.elapsed >= budget) {
        return const BackgroundSyncResult(BackgroundSyncDisposition.retry);
      }
      final opened = await openFlutterSyncStore(
        scope: scope,
        directory: directory,
        keys: keys,
      );
      store = opened;
      if (await resolveAuthenticatedScope() != scope) {
        return const BackgroundSyncResult(BackgroundSyncDisposition.skipped);
      }
      final worker = createCoordinator(opened);
      if (worker.scope != scope || worker.persistence != opened) {
        return const BackgroundSyncResult(BackgroundSyncDisposition.failed);
      }
      coordinator = worker;
      final pass = await worker.runOnce(
        canContinue: () => elapsed.elapsed < budget,
      );
      if (pass.scopeChanged || pass.authenticationRequired) {
        return BackgroundSyncResult(
          BackgroundSyncDisposition.skipped,
          pass: pass,
        );
      }
      final more =
          pass.interrupted ||
          pass.hasFailures ||
          pass.remoteBacklog ||
          await worker.nextLocalWorkAt() != null;
      return BackgroundSyncResult(
        more
            ? BackgroundSyncDisposition.retry
            : BackgroundSyncDisposition.completed,
        pass: pass,
      );
    } on SqliteStoreException catch (error) {
      return BackgroundSyncResult(switch (error.failure) {
        SqliteStoreFailure.encryptionUnavailable ||
        SqliteStoreFailure.invalidDatabase ||
        SqliteStoreFailure.unsupportedSchema =>
          BackgroundSyncDisposition.failed,
        _ => BackgroundSyncDisposition.retry,
      });
    } catch (_) {
      return const BackgroundSyncResult(BackgroundSyncDisposition.retry);
    }
  }

  try {
    final result = await execute();
    try {
      await coordinator?.close();
    } finally {
      await store?.close();
    }
    return result;
  } catch (_) {
    return const BackgroundSyncResult(BackgroundSyncDisposition.retry);
  }
}
