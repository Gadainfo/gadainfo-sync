import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:flutter_secure_storage/flutter_secure_storage.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:gada_sync_flutter/gada_sync_flutter.dart';
import 'package:gada_sync_gadainfo/gada_sync_gadainfo.dart';

void main() {
  TestWidgetsFlutterBinding.ensureInitialized();
  test(
    'installation credential slots are durable, isolated and exclusively owned',
    () async {
      FlutterSecureStorage.setMockInitialValues({});
      final directory = await Directory.systemTemp.createTemp(
        'gada-installation-lock-',
      );
      final first = FlutterGadaInfoInstallationStore(directory: directory);
      final second = FlutterGadaInfoInstallationStore(directory: directory);
      final key = 'a' * 64, otherKey = 'b' * 64;
      const fictional = 'fictional opaque credential';
      final held = Completer<void>(), release = Completer<void>();
      GadaInfoInstallationSlot? escaped;
      final operation = first.exclusive(key, (slot) async {
        escaped = slot;
        expect(await slot.read(), isNull);
        await slot.write(fictional);
        held.complete();
        await release.future;
        expect(await slot.read(), fictional);
      });
      try {
        await held.future;
        await expectLater(
          second.exclusive(key, (slot) async => slot.read()),
          throwsA(
            isA<GadaInfoInstallationException>().having(
              (e) => e.failure,
              'failure',
              GadaInfoInstallationFailure.storageUnavailable,
            ),
          ),
        );
        expect(
          await second.exclusive(otherKey, (slot) async => slot.read()),
          isNull,
        );
        release.complete();
        await operation;
        expect(
          await second.exclusive(key, (slot) async => slot.read()),
          fictional,
        );
        await expectLater(
          escaped!.read(),
          throwsA(isA<GadaInfoInstallationException>()),
        );
        for (final file in directory.listSync().whereType<File>()) {
          expect(
            latin1.decode(await file.readAsBytes()),
            isNot(contains(fictional)),
          );
        }
        await expectLater(
          first.exclusive<void>(key, (slot) async {
            throw StateError('fictional failure');
          }),
          throwsStateError,
        );
        expect(
          await second.exclusive(key, (slot) async => slot.read()),
          fictional,
        );
        FlutterSecureStorage.setMockInitialValues({});
        await expectLater(
          second.exclusive(key, (slot) async => slot.read()),
          throwsA(isA<GadaInfoInstallationException>()),
        );
        expect(
          await second.exclusive(otherKey, (slot) async => slot.read()),
          isNull,
        );
      } finally {
        if (!release.isCompleted) {
          release.complete();
          await operation;
        }
        await directory.delete(recursive: true);
      }
    },
  );
}
