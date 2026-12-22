import 'package:gada_sync_sqlite/gada_sync_sqlite.dart';

/// In-memory credential provider for fictional native storage fixtures only.
final class Keys implements SyncDatabaseKeyStore {
  final values = <String, String>{};
  @override
  Future<String?> read(String keyId) async => values[keyId];
  @override
  Future<void> write(String keyId, String key) async => values[keyId] = key;
}
