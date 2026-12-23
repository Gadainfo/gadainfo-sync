import 'dart:io';

import 'package:flutter/widgets.dart';
import 'package:flutter_secure_storage/flutter_secure_storage.dart';
import 'package:gada_sync_gadainfo/gada_sync_gadainfo.dart';
import 'package:path/path.dart' as p;
import 'package:path_provider/path_provider.dart';
import 'package:sqlite3/sqlite3.dart';

/// Stores GadaInfo installation credentials in a separate device-only secure
/// storage namespace. A SQLite ownership lock serializes provisioning and
/// revocation across isolates/processes. The lock database contains no secrets.
final class FlutterGadaInfoInstallationStore
    implements GadaInfoInstallationStore {
  static const _storage = FlutterSecureStorage(
    aOptions: AndroidOptions(
      storageNamespace: 'gada_sync_installations',
      resetOnError: false,
    ),
    iOptions: IOSOptions(
      accountName: 'gada_sync_installations',
      accessibility: KeychainAccessibility.first_unlock_this_device,
      synchronizable: false,
    ),
    mOptions: MacOsOptions(
      accountName: 'gada_sync_installations',
      accessibility: KeychainAccessibility.first_unlock_this_device,
      synchronizable: false,
    ),
  );
  final Directory? directory;
  const FlutterGadaInfoInstallationStore({this.directory});

  @override
  Future<T> exclusive<T>(
    String accountKey,
    Future<T> Function(GadaInfoInstallationSlot slot) action,
  ) async {
    if (!RegExp(r'^[0-9a-f]{64}$').hasMatch(accountKey)) {
      throw ArgumentError('Invalid installation storage key');
    }
    WidgetsFlutterBinding.ensureInitialized();
    Database? owner;
    try {
      final location =
          directory ??
          Directory(
            p.join(
              (await getApplicationSupportDirectory()).path,
              'gada_sync_installations',
            ),
          );
      await location.create(recursive: true);
      final root = await location.resolveSymbolicLinks();
      owner = sqlite3.open(p.join(root, '$accountKey.owner'));
      owner.execute('PRAGMA busy_timeout=0');
      owner.execute('BEGIN EXCLUSIVE');
      owner.execute(
        'CREATE TABLE IF NOT EXISTS installation_marker (id INTEGER PRIMARY KEY CHECK(id=1))',
      );
    } catch (_) {
      owner?.close();
      throw const GadaInfoInstallationException(
        GadaInfoInstallationFailure.storageUnavailable,
      );
    }
    final slot = _SecureInstallationSlot(
      'gada-sync-installation-$accountKey',
      owner,
    );
    try {
      return await action(slot);
    } finally {
      slot.active = false;
      try {
        // Keep the nonsecret marker even when the network step after a secure
        // write failed. Missing credentials on future opens must fail closed.
        owner.execute('COMMIT');
      } catch (_) {
        throw const GadaInfoInstallationException(
          GadaInfoInstallationFailure.storageUnavailable,
        );
      } finally {
        owner.close();
      }
    }
  }
}

final class _SecureInstallationSlot implements GadaInfoInstallationSlot {
  final String key;
  final Database owner;
  bool active = true;
  _SecureInstallationSlot(this.key, this.owner);
  void _mark() =>
      owner.execute('INSERT OR IGNORE INTO installation_marker(id) VALUES(1)');
  void _check() {
    if (!active) {
      throw const GadaInfoInstallationException(
        GadaInfoInstallationFailure.storageUnavailable,
      );
    }
  }

  @override
  Future<String?> read() async {
    _check();
    try {
      final value = await FlutterGadaInfoInstallationStore._storage.read(
        key: key,
      );
      _check();
      if (value == null &&
          owner
              .select('SELECT id FROM installation_marker WHERE id=1')
              .isNotEmpty) {
        throw const GadaInfoInstallationException(
          GadaInfoInstallationFailure.storageUnavailable,
        );
      }
      if (value != null) {
        _mark();
      }
      return value;
    } catch (_) {
      throw const GadaInfoInstallationException(
        GadaInfoInstallationFailure.storageUnavailable,
      );
    }
  }

  @override
  Future<void> write(String value) async {
    _check();
    try {
      await FlutterGadaInfoInstallationStore._storage.write(
        key: key,
        value: value,
      );
      _check();
      _mark();
    } catch (_) {
      throw const GadaInfoInstallationException(
        GadaInfoInstallationFailure.storageUnavailable,
      );
    }
  }
}
