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
