import 'dart:async';
import 'dart:io';

import 'package:flutter/widgets.dart';
import 'package:flutter_secure_storage/flutter_secure_storage.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:gada_sync_flutter/gada_sync_flutter.dart';

import '../../gada_sync_core/test/support/disk_store.dart' as demo;

final class TestConnectivity implements FlutterConnectivitySource {
  final initial = Completer<SyncNetworkHint>();
  final events = StreamController<SyncNetworkHint>.broadcast();
  @override
  Future<SyncNetworkHint> current() => initial.future;
  @override
  Stream<SyncNetworkHint> get changes => events.stream;
}

void main() {
  final binding = TestWidgetsFlutterBinding.ensureInitialized();

  test(
    'foreground connectivity events supersede stale initial checks',
    () async {
      final directory = await Directory.systemTemp.createTemp(
        'gada-flutter-lifecycle-',
      );
      final store = demo.DiskTestStore(
        demo.scope,
        File('${directory.path}/store.json'),
      );
      final coordinator = SyncPassCoordinator(
        persistence: store,
        submissionTransport: demo.Transport(
          demo.scope,
          (_) => throw StateError('No pending work'),
        ),
      );
      final scheduler = SyncScheduler(coordinator: coordinator);
      final connectivity = TestConnectivity();
      binding.handleAppLifecycleStateChanged(AppLifecycleState.resumed);
      final lifecycle = FlutterSyncLifecycle(
        scheduler: scheduler,
        connectivity: connectivity,
        binding: binding,
      );
      try {
        final ready = scheduler.watchState().firstWhere(
          (state) =>
              state.phase == SyncSchedulerPhase.waiting &&
              state.networkHint == SyncNetworkHint.available,
        );
        connectivity.events.add(SyncNetworkHint.available);
        await ready.timeout(const Duration(seconds: 5));
        connectivity.initial.complete(SyncNetworkHint.unavailable);
        await Future<void>.delayed(Duration.zero);
        expect(scheduler.state.networkHint, SyncNetworkHint.available);
        final paused = scheduler.watchState().firstWhere(
          (state) => state.phase == SyncSchedulerPhase.paused,
        );
        binding.handleAppLifecycleStateChanged(AppLifecycleState.inactive);
        await paused.timeout(const Duration(seconds: 5));
        expect(scheduler.state.foreground, isFalse);
      } finally {
        await lifecycle.close();
        await connectivity.events.close();
        await directory.delete(recursive: true);
      }
      expect(scheduler.state.phase, SyncSchedulerPhase.closed);
    },
  );

  test(
    'background worker checks scope, retries owner conflict and releases store',
    () async {
      FlutterSecureStorage.setMockInitialValues({});
      final directory = await Directory.systemTemp.createTemp(
        'gada-flutter-background-',
      );
      final transport = demo.Transport(
        demo.scope,
        (batch) => demo.reply(batch.submissions.map(demo.accept)),
      );
      final expected = syncStorageId(demo.scope);
      Future<BackgroundSyncResult> run(String id) => runFlutterBackgroundSync(
        expectedStorageId: id,
        resolveAuthenticatedScope: () async => demo.scope,
        directory: directory,
        createCoordinator: (store) => SyncPassCoordinator(
          persistence: store,
          submissionTransport: transport,
        ),
      );

      try {
        expect(
          (await run('wrong-installation')).disposition,
          BackgroundSyncDisposition.skipped,
        );
        final store = await openFlutterSyncStore(
          scope: demo.scope,
          directory: directory,
        );
        try {
          await OfflineFormCatalog(persistence: store).syncOnce(
            demo.DefinitionTransport(
              demo.scope,
              (cursor) => demo.formPage(cursor, 'initial', [
                demo.publishDefinition(demo.demoDefinition('demo-attendance')),
              ]),
            ),
          );
          await PersistentSubmissionOutbox(
            persistence: store,
          ).enqueue(demo.upload(1));
          expect(
            (await run(expected)).disposition,
            BackgroundSyncDisposition.retry,
          );
          expect(transport.calls, 0);
        } finally {
          await store.close();
        }
        expect(
          (await run(expected)).disposition,
          BackgroundSyncDisposition.completed,
        );
        expect(transport.calls, 1);
        final reopened = await openFlutterSyncStore(
          scope: demo.scope,
          directory: directory,
        );
        try {
          expect(
            (await PersistentSubmissionOutbox(
              persistence: reopened,
            ).readStatus()).acceptedCount,
            1,
          );
        } finally {
          await reopened.close();
        }
      } finally {
        await directory.delete(recursive: true);
      }
    },
  );
}
