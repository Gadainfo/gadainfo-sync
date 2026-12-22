import 'dart:async';
import 'dart:io';

import 'package:gada_sync_core/gada_sync_core.dart';
import 'package:test/test.dart';

import 'reference_datasets_test.dart' as dataset;
import 'server_commands_test.dart' as command;
import 'support/disk_store.dart';

void main() {
  late Directory directory;
  late DiskTestStore store;
  final retryPolicy = SubmissionRetryPolicy(
    jitter: 0,
    baseDelay: const Duration(milliseconds: 20),
    maximumDelay: const Duration(milliseconds: 50),
  );

  setUp(() async {
    directory = await Directory.systemTemp.createTemp('gada-lifecycle-');
    store = DiskTestStore(scope, File('${directory.path}/store.json'));
    await OfflineFormCatalog(persistence: store).syncOnce(DefinitionTransport(
        scope,
        (cursor) => formPage(cursor, 'initial',
            [publishDefinition(demoDefinition('demo-attendance'))])));
  });
  tearDown(() => directory.delete(recursive: true));

  SyncScheduler scheduler(SyncPassCoordinator pass) {
    final result = SyncScheduler(
      coordinator: pass,
      remotePollInterval: const Duration(minutes: 10),
      minimumPassInterval: const Duration(milliseconds: 10),
      retryPolicy: retryPolicy,
    );
    addTearDown(result.close);
    return result;
  }

  Future<SyncSchedulerState> phase(
          SyncScheduler scheduler, SyncSchedulerPhase phase) =>
      scheduler
          .watchState()
          .firstWhere((state) => state.phase == phase)
          .timeout(const Duration(seconds: 5));

  Future<void> accepted(SyncPassCoordinator pass, int count) async {
    await pass.outbox
        .watchStatus()
        .firstWhere((status) => status.acceptedCount == count)
        .timeout(const Duration(seconds: 5));
  }

  test('required dataset pages resume without downloading unrelated datasets',
      () async {
    final bound = demoDefinition('bound', bindings: [
      {
        'path': '/employee',
        'datasetId': dataset.roster,
        'version': 1,
        'selection': 'single'
      }
    ], schema: {
      'properties': {
        'employee': {'type': 'string'}
      }
    });
    final unrelated = {
      'datasetId': 'unused',
      'availability': 'available',
      'manifest': {
        'datasetId': 'unused',
        'version': 1,
        'title': 'Unused roster',
        'itemCount': 1
      }
    };
    final downloads = <String?>[];
    final transport = dataset.DatasetTransport(scope,
        metadata: (cursor) => dataset
            .feed(cursor, 'datasets-1', [dataset.publish(1, 2), unrelated]),
        download: (version, cursor) {
          downloads.add(cursor);
          return dataset.rows(version, cursor, cursor == null ? 'next' : null,
              [dataset.item(cursor == null ? 'a' : 'b', 'Fictional employee')]);
        });
    final pass = SyncPassCoordinator(
      persistence: store,
      formTransport: DefinitionTransport(scope,
          (cursor) => formPage(cursor, 'forms-2', [publishDefinition(bound)])),
      datasetTransport: transport,
      submissionTransport:
          Transport(scope, (_) => throw StateError('Unexpected upload')),
    );
    addTearDown(pass.close);
    await pass.runOnce();
    expect(downloads, [null]);
    expect(await pass.nextLocalWorkAt(), isNotNull);
    await pass.runOnce(refreshRemote: false);
    expect(downloads, [null, 'next']);
    expect(transport.calls, 3);
    expect(await pass.nextLocalWorkAt(), isNull);
  });

  test('reconnect and committed local work trigger uploads before remote poll',
      () async {
    final transport =
        Transport(scope, (batch) => reply(batch.submissions.map(accept)));
    final pass =
        SyncPassCoordinator(persistence: store, submissionTransport: transport);
    final sync = scheduler(pass);
    sync.setNetworkHint(SyncNetworkHint.unavailable);
    sync.setForeground(true);
    await phase(sync, SyncSchedulerPhase.waitingForNetwork);
    await pass.outbox.enqueue(upload(1));
    expect(transport.calls, 0);
    sync.setNetworkHint(SyncNetworkHint.available);
    await accepted(pass, 1);
    await phase(sync, SyncSchedulerPhase.waiting);
    await pass.outbox.enqueue(upload(2, client: 2));
    await accepted(pass, 2);
    expect(transport.calls, 2);
  });

  test('suspending during a remote request prevents later upload stages',
      () async {
    final started = Completer<void>();
    final release = Completer<FormChangePage>();
    var formCalls = 0;
    final transport =
        Transport(scope, (batch) => reply(batch.submissions.map(accept)));
    final pass = SyncPassCoordinator(
      persistence: store,
      submissionTransport: transport,
      formTransport: DefinitionTransport(scope, (cursor) {
        formCalls++;
        if (formCalls == 1) {
          started.complete();
          return release.future;
        }
        return formPage(cursor, cursor!, []);
      }),
    );
    final sync = scheduler(pass);
    await pass.outbox.enqueue(upload(1));
    sync.setForeground(true);
    await started.future.timeout(const Duration(seconds: 5));
    sync.setForeground(false);
    sync.requestSync();
    sync.requestSync();
    release.complete(formPage('initial', 'forms-2', []));
    await phase(sync, SyncSchedulerPhase.paused);
    expect(transport.calls, 0);
    sync.setForeground(true);
    await accepted(pass, 1);
    expect(transport.calls, 1);
    expect(formCalls, 2);
  });

  test('authentication requires explicit credential refresh', () async {
    var attempts = 0;
    final transport = Transport(scope, (batch) {
      if (++attempts == 1) {
        throw UploadTransportException(UploadFailureKind.authentication);
      }
      return reply(batch.submissions.map(accept));
    });
    final pass = SyncPassCoordinator(
        persistence: store,
        submissionTransport: transport,
        retryPolicy: retryPolicy);
    final sync = scheduler(pass);
    await pass.outbox.enqueue(upload(1));
    sync.setForeground(true);
    await phase(sync, SyncSchedulerPhase.authenticationRequired);
    sync.setNetworkHint(SyncNetworkHint.unavailable);
    sync.setNetworkHint(SyncNetworkHint.available);
    sync.requestSync();
    await Future<void>.delayed(const Duration(milliseconds: 100));
    expect(attempts, 1);
    sync.credentialsRefreshed();
    await accepted(pass, 1);
    expect(attempts, 2);
  });

  test('a local pass flushes receipts without pulling commands again',
      () async {
    final item = upload(1);
    var pulls = 0;
    var acknowledgements = 0;
    final commandTransport = command.CommandsTransport(scope, () {
      pulls++;
      return command.commands([command.command(item, 70)]);
    }, (receipts) {
      if (++acknowledgements == 1) {
        throw UploadTransportException(UploadFailureKind.network);
      }
      return command.confirm(receipts.results);
    });
    final pass = SyncPassCoordinator(
      persistence: store,
      submissionTransport:
          Transport(scope, (batch) => reply(batch.submissions.map(accept))),
      commandTransport: commandTransport,
    );
    addTearDown(pass.close);
    await pass.outbox.enqueue(item);
    await pass.runOnce(refreshRemote: false);
    final first = await pass.runOnce();
    expect(first.hasFailures, isTrue);
    expect(await pass.nextLocalWorkAt(), isNotNull);
    await pass.runOnce(refreshRemote: false);
    expect(pulls, 1);
    expect(acknowledgements, 2);
    expect(await pass.nextLocalWorkAt(), isNull);
  });

  test('server retry-after survives reconnect and manual triggers', () async {
    final times = <DateTime>[];
    const delay = Duration(milliseconds: 180);
    final transport = Transport(scope, (batch) {
      times.add(DateTime.now());
      if (times.length == 1) {
        throw UploadTransportException(UploadFailureKind.throttled,
            retryAfter: delay);
      }
      return reply(batch.submissions.map(accept));
    });
    final pass = SyncPassCoordinator(
        persistence: store,
        submissionTransport: transport,
        retryPolicy: retryPolicy);
    final sync = scheduler(pass);
    await pass.outbox.enqueue(upload(1));
    sync.setForeground(true);
    await phase(sync, SyncSchedulerPhase.retryScheduled);
    sync.requestSync();
    sync.setNetworkHint(SyncNetworkHint.unavailable);
    sync.setNetworkHint(SyncNetworkHint.available);
    await accepted(pass, 1);
    expect(times, hasLength(2));
    expect(times.last.difference(times.first), greaterThanOrEqualTo(delay));
  });
}
