import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:gada_sync_core/gada_sync_core.dart';
import 'package:test/test.dart';

import 'support/disk_store.dart';

final class ScopeSwitchingStore implements SubmissionQueuePersistence {
  final DiskTestStore backing;
  @override
  SyncScope scope;
  final started = Completer<void>();
  final resume = Completer<void>();

  ScopeSwitchingStore(this.backing) : scope = backing.scope;
  @override
  Stream<void> get changes => backing.changes;
  @override
  Future<T> transaction<T>(
          Future<T> Function(SubmissionQueueTransaction) action) =>
      backing.transaction((tx) async {
        final result = await action(tx);
        started.complete();
        await resume.future;
        return result;
      });
  @override
  Future<T> withUploadLock<T>(
          Future<T> Function(SubmissionQueuePersistence) action) =>
      backing.withUploadLock(action);
}

void main() {
  late Directory dir;
  late DiskTestStore store;
  late PersistentSubmissionOutbox outbox;
  late TestClock clock;
  final policy =
      SubmissionRetryPolicy(jitter: 0, baseDelay: const Duration(seconds: 5));

  void reopen() {
    store = DiskTestStore(scope, File('${dir.path}/store.json'));
    outbox = PersistentSubmissionOutbox(
        persistence: store, clock: () => clock.now, retryPolicy: policy);
  }

  setUp(() async {
    dir = await Directory.systemTemp.createTemp('gada-sync-status-');
    clock = TestClock();
    reopen();
    await OfflineFormCatalog(persistence: store).syncOnce(DefinitionTransport(
        scope,
        (cursor) => formPage(cursor, 'forms-1',
            [publishDefinition(demoDefinition('demo-attendance'))])));
  });
  tearDown(() async => dir.delete(recursive: true));

  test('durable counts, timestamps, failure details and value-free diagnostics',
      () async {
    await outbox.createDraft(formId: 'demo-attendance', formVersion: 1);
    final items = [for (var i = 1; i <= 4; i++) upload(i, client: i)];
    for (final item in items) {
      await outbox.enqueue(item);
    }
    final initial = await outbox.readStatus();
    expect(initial.draftCount, 1);
    expect(initial.pendingCount, 4);
    expect(initial.readyCount, 4);
    expect(initial.lastAcceptedAt, isNull);
    final coordinator = SubmissionSyncCoordinator(
        outbox: outbox,
        transport: Transport(
            scope,
            (batch) => reply([
                  accept(batch.submissions[0]),
                  reject(batch.submissions[1], retryable: true),
                  reject(batch.submissions[2], retryable: false)
                ])));
    final result = await coordinator.syncOnce();
    expect(result.acceptedCount, 1);
    expect(result.unacknowledgedCount, 1);
    reopen();
    final status = await outbox.readStatus();
    expect(status.draftCount, 1);
    expect(status.acceptedCount, 1);
    expect(status.failedCount, 1);
    expect(status.pendingCount, 2);
    expect(status.retryScheduledCount, 2);
    expect(status.readyCount, 0);
    expect(status.nextAttemptAt, clock.now.add(const Duration(seconds: 5)));
    expect(status.nextRetryAt, status.nextAttemptAt);
    expect(status.lastAcceptedAt, clock.now);
    final failed = (await outbox.listOperationStatuses(
            state: QueuedSubmissionState.failed))
        .single;
    expect(failed.lastRejection?.retryable, isFalse);
    expect(failed.lastRejection?.code, 'fictional_error');
    final retry = (await outbox.findOperationStatus(items[1].operationId))!;
    expect(retry.lastRejection?.retryable, isTrue);
    expect(retry.attempts, 1);
    expect(
        (await outbox.findOperationStatus(items[3].operationId))?.lastOutcome,
        QueueAttemptOutcome.missingReceipt);
    final firstPage = await outbox.listOperationStatuses(limit: 2);
    expect(firstPage, hasLength(2));
    expect(
        await outbox.listOperationStatuses(
            afterOperationId: firstPage.last.operationId),
        hasLength(2));
    final diagnostics = jsonEncode({
      'queue': status.toDiagnostics(),
      'activity': coordinator.activity.toDiagnostics()
    });
    for (final sensitive in [
      'DEMO-1',
      'fictional_error',
      'Fictional response requires attention',
      scope.principalId,
      items[0].operationId
    ]) {
      expect(diagnostics, isNot(contains(sensitive)));
    }
    // A new correction leaves the old accepted receipt as history. The latest
    // acceptance timestamp survives even though no current record is accepted.
    final correction = await outbox.createCorrectionDraft(items[0].clientId,
        correction:
            Correction.fromJson({'commandId': uuid(99), 'baseRevision': 1}));
    await outbox.submitDraft(correction);
    final after = await outbox.readStatus();
    expect(after.acceptedCount, 0);
    expect(after.pendingCount, 3);
    expect(after.lastAcceptedAt, clock.now);
    expect((await outbox.findOperationStatus(items[0].operationId))?.isCurrent,
        isFalse);
    expect(await outbox.listOperationStatuses(), hasLength(4));
    await coordinator.close();
  });

  test('watch reports cross-instance commits and form availability changes',
      () async {
    final observed = StreamController<SubmissionQueueStatus>.broadcast();
    final subscription =
        outbox.watchStatus().listen(observed.add, onError: observed.addError);
    addTearDown(() async {
      await subscription.cancel();
      await observed.close();
    });
    final initial =
        await observed.stream.first.timeout(const Duration(seconds: 5));
    expect(initial.pendingCount, 0);
    final secondStore = DiskTestStore(scope, store.file, store.locks);
    final other = PersistentSubmissionOutbox(
        persistence: secondStore, clock: () => clock.now);
    final drafted = observed.stream
        .firstWhere((status) => status.draftCount == 1)
        .timeout(const Duration(seconds: 5));
    final draft =
        await other.createDraft(formId: 'demo-attendance', formVersion: 1);
    expect((await drafted).pendingCount, 0);
    final queued = observed.stream
        .firstWhere((status) => status.readyCount == 1)
        .timeout(const Duration(seconds: 5));
    await other.submitDraft(draft);
    expect((await queued).draftCount, 0);
    final catalog = OfflineFormCatalog(persistence: secondStore);
    final blocked = observed.stream
        .firstWhere((status) => status.blockedCount == 1)
        .timeout(const Duration(seconds: 5));
    await catalog.syncOnce(DefinitionTransport(
        scope,
        (cursor) => formPage(cursor, 'forms-2', [
              {'formId': 'demo-attendance', 'availability': 'revoked'}
            ])));
    final blockedStatus = await blocked;
    expect(blockedStatus.pendingCount, 1);
    expect(blockedStatus.nextAttemptAt, isNull);
    expect((await outbox.findOperationStatus(draft.operationId))?.blockedBy,
        QueueBlockReason.formUnavailable);
    final restored = observed.stream
        .firstWhere((status) => status.readyCount == 1)
        .timeout(const Duration(seconds: 5));
    await catalog.syncOnce(DefinitionTransport(
        scope,
        (cursor) => formPage(cursor, 'forms-3',
            [publishDefinition(demoDefinition('demo-attendance'))])));
    expect((await restored).blockedCount, 0);
    await subscription.cancel();
    expect(store.locks.changes.hasListener, isFalse);
  });

  test(
      'watch refreshes retry eligibility when time elapses without another write',
      () async {
    final realTime = PersistentSubmissionOutbox(
        persistence: store,
        retryPolicy: SubmissionRetryPolicy(
            baseDelay: const Duration(seconds: 1), jitter: 0));
    await realTime.enqueue(upload(1));
    final sync = SubmissionSyncCoordinator(
        outbox: realTime,
        transport: Transport(scope,
            (_) => throw UploadTransportException(UploadFailureKind.network)));
    await sync.syncOnce();
    await realTime.enqueue(upload(2, client: 2));
    final observed = await realTime
        .watchStatus()
        .take(2)
        .toList()
        .timeout(const Duration(seconds: 5));
    expect(observed.first.retryScheduledCount, 1);
    expect(observed.first.readyCount, 1);
    expect(observed.first.nextRetryAt, isNotNull);
    expect(observed.last.retryScheduledCount, 0);
    expect(observed.last.readyCount, 2);
    expect(observed.last.pendingCount, 2);
    expect(
        (await realTime.findOperationStatus(upload(1).operationId))
            ?.transportFailure,
        UploadFailureKind.network);
    await sync.close();
  });

  test(
      'accepted time commits with receipts and survives ambiguous confirmation',
      () async {
    final item = upload(1);
    await outbox.enqueue(item);
    final failed = SubmissionSyncCoordinator(
        outbox: outbox,
        transport: Transport(scope, (batch) {
          store.failBeforeCommit = true;
          return reply(batch.submissions.map(accept));
        }));
    expect(
        (await failed.syncOnce()).status, SubmissionSyncStatus.storageFailed);
    reopen();
    expect((await outbox.readStatus()).lastAcceptedAt, isNull);
    expect((await outbox.readStatus()).acceptedCount, 0);
    clock.advance(const Duration(seconds: 5));
    final ambiguous = SubmissionSyncCoordinator(
        outbox: outbox,
        transport: Transport(scope, (batch) {
          store.loseCommitConfirmation = true;
          return reply(
              batch.submissions.map((item) => accept(item, replay: true)));
        }));
    expect((await ambiguous.syncOnce()).status,
        SubmissionSyncStatus.storageFailed);
    expect(ambiguous.activity.lastPass?.acceptedCount, 0);
    reopen();
    expect((await outbox.readStatus()).lastAcceptedAt, clock.now);
    expect((await outbox.readStatus()).acceptedCount, 1);
    expect((await outbox.readStatus()).pendingCount, 0);
    await failed.close();
    await ambiguous.close();
  });

  test(
      'live activity joins active pass, shows confirmed completion, closes cleanly',
      () async {
    await outbox.enqueue(upload(1));
    final started = Completer<void>();
    final response = Completer<SubmissionReceipts>();
    final sync = SubmissionSyncCoordinator(
        outbox: outbox,
        transport: Transport(scope, (batch) {
          started.complete();
          return response.future;
        }));
    final phases = <SubmissionSyncPhase>[];
    final finished = Completer<void>();
    final seen = sync.watchActivity().listen(
        (activity) => phases.add(activity.phase),
        onDone: finished.complete);
    final pass = sync.syncOnce();
    expect(sync.syncOnce(), same(pass));
    await started.future;
    final late =
        await sync.watchActivity().first.timeout(const Duration(seconds: 5));
    expect(late.phase, SubmissionSyncPhase.uploading);
    expect(late.inProgressCount, 1);
    response.complete(reply([accept(upload(1))]));
    expect((await pass).acceptedCount, 1);
    expect(sync.activity.phase, SubmissionSyncPhase.idle);
    expect(sync.activity.lastPass?.acceptedCount, 1);
    await sync.close();
    await finished.future.timeout(const Duration(seconds: 5));
    await seen.cancel();
    expect(phases, [
      SubmissionSyncPhase.idle,
      SubmissionSyncPhase.waitingForStorage,
      SubmissionSyncPhase.uploading,
      SubmissionSyncPhase.committingReceipts,
      SubmissionSyncPhase.idle
    ]);
    await expectLater(sync.syncOnce(), throwsStateError);
  });

  test('failure activity reports retry persistence without raw errors',
      () async {
    await outbox.enqueue(upload(1));
    final sync = SubmissionSyncCoordinator(
        outbox: outbox,
        transport: Transport(
            scope,
            (_) => throw UploadTransportException(UploadFailureKind.throttled,
                retryAfter: const Duration(seconds: 30))));
    final activities = sync.watchActivity().toList();
    final result = await sync.syncOnce();
    expect(result.status, SubmissionSyncStatus.transportFailed);
    await sync.close();
    final events = await activities.timeout(const Duration(seconds: 5));
    expect(events.map((event) => event.phase), [
      SubmissionSyncPhase.idle,
      SubmissionSyncPhase.waitingForStorage,
      SubmissionSyncPhase.uploading,
      SubmissionSyncPhase.recordingFailure,
      SubmissionSyncPhase.idle
    ]);
    expect(events.last.lastPass?.transportFailure, UploadFailureKind.throttled);
    expect(events.last.lastPass?.retryAfter, const Duration(seconds: 30));
    expect(events.last.lastPass?.unacknowledgedCount, 1);
    expect((await outbox.readStatus()).nextRetryAt,
        clock.now.add(const Duration(seconds: 30)));
  });

  test('a scope switch during status read never emits another scope snapshot',
      () async {
    final changing = ScopeSwitchingStore(store);
    final scoped = PersistentSubmissionOutbox(persistence: changing);
    final first = scoped.watchStatus().first;
    final rejected =
        expectLater(first, throwsA(isA<SubmissionStatusUnavailable>()));
    await changing.started.future;
    changing.scope = SyncScope(
        backendId: 'other-backend',
        organizationId: scope.organizationId,
        principalId: scope.principalId,
        installationId: scope.installationId);
    changing.resume.complete();
    await rejected;
    expect(store.locks.changes.hasListener, isFalse);
  });
}
