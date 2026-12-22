import 'dart:io';

import 'package:flutter_secure_storage/flutter_secure_storage.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:gada_sync_flutter/gada_sync_flutter.dart';

void main() {
  TestWidgetsFlutterBinding.ensureInitialized();

  test(
    'Flutter wrapper provisions and reuses a scoped encrypted store',
    () async {
      FlutterSecureStorage.setMockInitialValues({});
      final directory = await Directory.systemTemp.createTemp(
        'gada-flutter-storage-',
      );
      final scope = SyncScope(
        backendId: 'fictional-server',
        organizationId: 'demo',
        principalId: 'collector',
        installationId: 'device',
      );
      const keys = FlutterSyncDatabaseKeys();
      final keyId = 'gada_sync_v1_${syncStorageId(scope)}';
      var store = await openFlutterSyncStore(
        scope: scope,
        directory: directory,
      );
      try {
        final provisioned = await keys.read(keyId);
        expect(provisioned, matches(r'^v1:ready:[a-f0-9]{64}$'));
        await store.transaction((tx) => tx.writeFormCursor('fictional-cursor'));
        await store.close();
        store = await openFlutterSyncStore(scope: scope, directory: directory);
        expect(await keys.read(keyId), provisioned);
        expect(
          await store.transaction((tx) => tx.readFormCursor()),
          'fictional-cursor',
        );
      } finally {
        await store.close();
        await directory.delete(recursive: true);
      }
    },
  );
}
