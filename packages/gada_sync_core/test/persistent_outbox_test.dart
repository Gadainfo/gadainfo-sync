import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:math';

import 'package:gada_sync_core/gada_sync_core.dart';
import 'package:test/test.dart';

final scope = SyncScope(
    backendId: 'demo-backend',
    organizationId: 'demo-org',
    principalId: 'demo-collector',
    installationId: 'demo-device');

String uuid(int number) =>
    '${number.toString().padLeft(8, '0')}-1111-4111-8111-${number.toString().padLeft(12, '0')}';

SubmissionUpload upload(int operation,
        {int client = 1,
        String attendance = 'present',
        JsonObject? correction}) =>
    SubmissionUpload.fromJson({
      'clientId': uuid(client),
      'operationId': uuid(operation + 100),
      'formId': 'demo-attendance',
      'formVersion': 1,
      'collectedAt': '2026-12-21T09:00:00Z',
      'data': {'employeeId': 'DEMO-$client', 'attendance': attendance},
      if (correction != null) 'correction': correction
    });

JsonObject accept(SubmissionUpload item, {bool replay = false}) => {
      'clientId': item.clientId,
      'operationId': item.operationId,
      'status': replay ? 'already_accepted' : 'accepted',
      'submissionId': 'record-${item.clientId}',
      'revision': (item.correction?.baseRevision ?? 0) + 1,
    };
JsonObject reject(SubmissionUpload item, {required bool retryable}) => {
      'clientId': item.clientId,
      'operationId': item.operationId,
      'status': 'rejected',
      'error': {
        'code': 'fictional_error',
        'message': 'Fictional response requires attention.',
        'retryable': retryable
      },
    };
SubmissionReceipts reply(Iterable<JsonObject> results) =>
    SubmissionReceipts.fromJson({
      'type': 'submission_receipts',
      'protocolVersion': protocolVersion,
      'results': results.toList(),
    });

final class TestClock {
  DateTime now = DateTime.utc(2026, 12, 21, 9);
  void advance(Duration duration) => now = now.add(duration);
}

final class TestMutex {
  Future<void> _tail = Future.value();
  Future<T> run<T>(Future<T> Function() action) async {
    final previous = _tail;
    final release = Completer<void>();
    _tail = release.future;
    await previous;
    try {
      return await action();
    } finally {
      release.complete();
    }
  }
}

final class DiskLocks {
  final transaction = TestMutex();
  final upload = TestMutex();
}

/// Disk-backed conformance test adapter, restricted to disposable fictional
/// fixtures. It reloads the file for every transaction and replaces it only
/// on successful writes. This is not the encrypted Flutter storage adapter.
final class DiskTestStore implements SubmissionQueuePersistence {
  @override
  final SyncScope scope;
  final File file;
  final DiskLocks locks;
  bool failBeforeCommit = false;
  bool loseCommitConfirmation = false;

  DiskTestStore(this.scope, this.file, [DiskLocks? locks])
      : locks = locks ?? DiskLocks();

  JsonObject get _scopeJson => {
        'backendId': scope.backendId,
        'organizationId': scope.organizationId,
        'principalId': scope.principalId,
        'installationId': scope.installationId
      };

  @override
  Future<T> transaction<T>(
          Future<T> Function(SubmissionQueueTransaction) action) =>
      locks.transaction.run(() async {
        final data = <String, QueuedSubmission>{};
        if (await file.exists()) {
          final json = jsonDecode(await file.readAsString()) as JsonObject;
          if (jsonEncode(json['scope']) != jsonEncode(_scopeJson)) {
            throw StateError('Wrong scope');
          }
          for (final raw in json['entries'] as List<Object?>) {
            final entry = QueuedSubmission.fromJson(raw as JsonObject);
            data[entry.upload.operationId] = entry;
          }
        }
        final tx = DiskTransaction(data);
        final result = await action(tx);
        if (tx.dirty) {
          final temp = File('${file.path}.tmp');
          await temp.writeAsString(
              jsonEncode({
                'scope': _scopeJson,
                'entries': data.values.map((entry) => entry.toJson()).toList()
              }),
              flush: true);
          if (failBeforeCommit) {
            failBeforeCommit = false;
            await temp.delete();
            throw const FileSystemException('Simulated transaction rollback');
          }
          await temp.rename(file.path);
          if (loseCommitConfirmation) {
            loseCommitConfirmation = false;
            throw const FileSystemException(
                'Simulated lost commit confirmation');
          }
        }
        return result;
      });

  @override
  Future<T> withUploadLock<T>(
          Future<T> Function(SubmissionQueuePersistence) action) =>
      locks.upload.run(() => action(this));
}

final class DiskTransaction implements SubmissionQueueTransaction {
  final Map<String, QueuedSubmission> entries;
  bool dirty = false;
  DiskTransaction(this.entries);

  @override
  Future<QueuedSubmission?> findOperation(String operationId) async =>
      entries[operationId];

  @override
  Future<QueuedSubmission?> findCurrent(String clientId) async {
    final current = entries.values
        .where((entry) => entry.isCurrent && entry.upload.clientId == clientId)
        .toList();
    if (current.length > 1) throw StateError('Duplicate current operation');
    return current.isEmpty ? null : current.single;
  }

  @override
  Future<List<QueuedSubmission>> readReady(DateTime now, int limit) async {
    final ready = entries.values.where((entry) => entry.isReady(now)).toList();
    ready.sort((a, b) {
      final due = a.nextAttemptAt!.compareTo(b.nextAttemptAt!);
      if (due != 0) return due;
      final time = a.enqueuedAt.compareTo(b.enqueuedAt);
      return time != 0
          ? time
          : a.upload.operationId.compareTo(b.upload.operationId);
    });
    return ready.take(limit).toList();
  }

  @override
  Future<DateTime?> nextPendingAttemptAt() async {
    final dates = entries.values
        .where((entry) =>
            entry.isCurrent && entry.state == QueuedSubmissionState.pending)
        .map((entry) => entry.nextAttemptAt!)
        .toList()
      ..sort();
    return dates.isEmpty ? null : dates.first;
  }

  @override
  Future<void> put(QueuedSubmission entry) async {
    if (entry.isCurrent) {
      final current = await findCurrent(entry.upload.clientId);
      if (current != null &&
          current.upload.operationId != entry.upload.operationId) {
        throw StateError('A current record already exists');
      }
    }
    entries[entry.upload.operationId] = entry;
    dirty = true;
  }
}

final class Transport implements SubmissionUploadTransport {
  @override
  final SyncScope scope;
  final FutureOr<SubmissionReceipts> Function(SubmissionBatch) respond;
  int calls = 0;
  Transport(this.scope, this.respond);
  @override
  Future<SubmissionReceipts> upload(SubmissionBatch batch,
      {required Duration timeout}) async {
    calls++;
    return await respond(batch);
  }
}

void main() {
  late Directory directory;
  late File file;
  late DiskTestStore store;
  late TestClock clock;
  late PersistentSubmissionOutbox outbox;
  final policy = SubmissionRetryPolicy(
      jitter: 0,
      baseDelay: const Duration(seconds: 5),
      maximumDelay: const Duration(seconds: 20));

  PersistentSubmissionOutbox reopen() {
    store = DiskTestStore(scope, file);
    return PersistentSubmissionOutbox(
        persistence: store, retryPolicy: policy, clock: () => clock.now);
  }

  setUp(() async {
    directory = await Directory.systemTemp.createTemp('gada-sync-test-');
    file = File('${directory.path}/queue.json');
    clock = TestClock();
    outbox = reopen();
  });
  tearDown(() => directory.delete(recursive: true));

  Future<SubmissionSyncResult> sync(Transport transport) =>
      SubmissionSyncCoordinator(outbox: outbox, transport: transport)
          .syncOnce();

  test('retry delay doubles, caps, honors server hint and bounds jitter', () {
    expect(policy.delayForAttempt(1).inSeconds, 5);
    expect(policy.delayForAttempt(2).inSeconds, 10);
    expect(policy.delayForAttempt(3).inSeconds, 20);
    expect(policy.delayForAttempt(100000).inSeconds, 20);
    expect(
        policy
            .delayForAttempt(1, retryAfter: const Duration(seconds: 60))
            .inSeconds,
        60);
    final jitter = SubmissionRetryPolicy(random: Random(7), jitter: 0.2);
    for (var i = 0; i < 10; i++) {
      final delay = jitter.delayForAttempt(1).inMilliseconds;
      expect(delay, inInclusiveRange(4000, 5000));
    }
    expect(() => SubmissionRetryPolicy(baseDelay: Duration.zero),
        throwsArgumentError);
    expect(() => policy.delayForAttempt(0), throwsArgumentError);
  });

  test(
      'enqueue is durable and idempotent, rejects changed payload or second current operation',
      () async {
    final item = upload(1);
    await outbox.enqueue(item);
    outbox = reopen();
    expect((await outbox.findOperation(item.operationId))?.upload.toJson(),
        item.toJson());
    expect((await outbox.enqueue(item)).attempts, 0);
    expect(await outbox.nextPendingAttemptAt(), clock.now);
    await expectLater(
        outbox.enqueue(upload(1, attendance: 'absent')), throwsStateError);
    await expectLater(outbox.enqueue(upload(2)), throwsStateError);
  });

  test(
      'persisted reservation prevents immediate replay after an interrupted process',
      () async {
    final item = upload(1);
    await outbox.enqueue(item);
    // Simulate interruption after a committed reservation and before reply.
    await outbox.withUploadSession((session) async {
      expect(
          (await session.readPending(limit: 1)).single.toJson(), item.toJson());
    });
    outbox = reopen();
    final reserved = (await outbox.findOperation(item.operationId))!;
    expect(reserved.attempts, 1);
    expect(reserved.lastOutcome, QueueAttemptOutcome.awaitingReceipt);
    expect(reserved.nextAttemptAt, clock.now.add(const Duration(seconds: 5)));
    final transport = Transport(scope,
        (batch) => reply([accept(batch.submissions.single, replay: true)]));
    expect((await sync(transport)).status, SubmissionSyncStatus.idle);
    expect(transport.calls, 0);
    clock.advance(const Duration(seconds: 5));
    expect((await sync(transport)).acceptedCount, 1);
    outbox = reopen();
    final accepted = (await outbox.findOperation(item.operationId))!;
    expect(accepted.attempts, 2);
    expect(accepted.state, QueuedSubmissionState.accepted);
    expect(accepted.receipt?.submissionId, 'record-${item.clientId}');
    expect(await outbox.nextPendingAttemptAt(), isNull);
  });

  test(
      'partial receipts, missing records and retryable rejections survive disk reopen',
      () async {
    final items = [upload(1), upload(2, client: 2), upload(3, client: 3)];
    for (final item in items) {
      await outbox.enqueue(item);
    }
    final transport = Transport(
        scope,
        (batch) => reply([
              accept(batch.submissions.first),
              reject(batch.submissions[1], retryable: true)
            ]));
    final result = await sync(transport);
    expect(result.acceptedCount, 1);
    expect(result.rejectedCount, 1);
    expect(result.unacknowledgedCount, 1);
    outbox = reopen();
    expect((await outbox.findOperation(items[0].operationId))?.state,
        QueuedSubmissionState.accepted);
    expect(
        (await outbox.findOperation(items[1].operationId))
            ?.receipt
            ?.error
            ?.retryable,
        isTrue);
    expect((await outbox.findOperation(items[2].operationId))?.lastOutcome,
        QueueAttemptOutcome.missingReceipt);
    expect(await outbox.nextPendingAttemptAt(),
        clock.now.add(const Duration(seconds: 5)));
    final retry = Transport(scope, (batch) {
      expect(batch.submissions.map((item) => item.operationId),
          items.skip(1).map((item) => item.operationId));
      return reply(batch.submissions.map(accept));
    });
    expect((await sync(retry)).status, SubmissionSyncStatus.idle);
    clock.advance(const Duration(seconds: 5));
    expect((await sync(retry)).acceptedCount, 2);
    expect(await outbox.nextPendingAttemptAt(), isNull);
  });

  test('throttling hints survive reopening and a retry increases the backoff',
      () async {
    final item = upload(1);
    await outbox.enqueue(item);
    final throttled = Transport(
        scope,
        (_) => throw UploadTransportException(UploadFailureKind.throttled,
            retryAfter: const Duration(seconds: 60)));
    expect(
        (await sync(throttled)).transportFailure, UploadFailureKind.throttled);
    outbox = reopen();
    expect(await outbox.nextPendingAttemptAt(),
        clock.now.add(const Duration(seconds: 60)));
    expect((await outbox.findOperation(item.operationId))?.transportFailure,
        UploadFailureKind.throttled);
    clock.advance(const Duration(seconds: 59));
    expect((await sync(throttled)).status, SubmissionSyncStatus.idle);
    clock.advance(const Duration(seconds: 1));
    final lost = Transport(
        scope, (_) => throw TimeoutException('Fictional lost response'));
    expect((await sync(lost)).transportFailure, UploadFailureKind.timeout);
    expect((await outbox.findOperation(item.operationId))?.attempts, 2);
    expect(await outbox.nextPendingAttemptAt(),
        clock.now.add(const Duration(seconds: 10)));
  });

  test(
      'permanently rejected record is retained and deliberately replaced under a new operation ID',
      () async {
    final item = upload(1);
    await outbox.enqueue(item);
    expect(
        (await sync(Transport(
                scope,
                (batch) => reply(
                    [reject(batch.submissions.single, retryable: false)]))))
            .rejectedCount,
        1);
    outbox = reopen();
    expect(await outbox.nextPendingAttemptAt(), isNull);
    final failed = (await outbox.findOperation(item.operationId))!;
    expect(failed.state, QueuedSubmissionState.failed);
    expect(failed.upload.data, item.data);
    final replacement = upload(2, attendance: 'absent');
    expect((await outbox.replaceFailed(item.operationId, replacement)).state,
        QueuedSubmissionState.pending);
    expect(
        (await outbox.replaceFailed(item.operationId, replacement))
            .upload
            .operationId,
        replacement.operationId);
    expect((await outbox.findOperation(item.operationId))?.isCurrent, isFalse);
    expect(
        (await outbox.findOperation(item.operationId))
            ?.receipt
            ?.error
            ?.retryable,
        isFalse);
    expect(
        (await sync(Transport(
                scope, (batch) => reply(batch.submissions.map(accept)))))
            .acceptedCount,
        1);
  });

  test(
      'accepted record only advances via a correction to its verified base revision',
      () async {
    final item = upload(1);
    await outbox.enqueue(item);
    await sync(
        Transport(scope, (batch) => reply(batch.submissions.map(accept))));
    await expectLater(outbox.enqueue(upload(2)), throwsStateError);
    await expectLater(
        outbox.enqueue(
            upload(2, correction: {'commandId': uuid(99), 'baseRevision': 2})),
        throwsStateError);
    final correction = upload(2,
        attendance: 'absent',
        correction: {'commandId': uuid(99), 'baseRevision': 1});
    await outbox.enqueue(correction);
    expect((await outbox.findOperation(item.operationId))?.isCurrent, isFalse);
    final result = await sync(
        Transport(scope, (batch) => reply(batch.submissions.map(accept))));
    expect(result.receipts?.accepted.values.single.revision, 2);
    expect(
        (await outbox.findOperation(item.operationId))?.receipt?.revision, 1);
  });

  test(
      'failed receipt transaction leaves a reserved operation safely replayable',
      () async {
    final item = upload(1);
    await outbox.enqueue(item);
    final transport = Transport(scope, (batch) {
      store.failBeforeCommit = true;
      return reply(batch.submissions.map(accept));
    });
    expect((await sync(transport)).status, SubmissionSyncStatus.storageFailed);
    outbox = reopen();
    expect((await outbox.findOperation(item.operationId))?.receipt, isNull);
    expect((await outbox.findOperation(item.operationId))?.attempts, 1);
    clock.advance(const Duration(seconds: 5));
    final recovered = await sync(Transport(scope,
        (batch) => reply([accept(batch.submissions.single, replay: true)])));
    expect(recovered.acceptedCount, 1);
  });

  test('lost local commit confirmation is recovered from accepted disk state',
      () async {
    final item = upload(1);
    await outbox.enqueue(item);
    final transport = Transport(scope, (batch) {
      store.loseCommitConfirmation = true;
      return reply(batch.submissions.map(accept));
    });
    expect((await sync(transport)).status, SubmissionSyncStatus.storageFailed);
    outbox = reopen();
    expect((await outbox.findOperation(item.operationId))?.state,
        QueuedSubmissionState.accepted);
    expect((await sync(transport)).status, SubmissionSyncStatus.idle);
    expect(transport.calls, 1);
  });

  test('a foreign scope cannot open existing persisted queue state', () async {
    await outbox.enqueue(upload(1));
    final foreign = SyncScope(
        backendId: 'other-backend',
        organizationId: scope.organizationId,
        principalId: scope.principalId,
        installationId: scope.installationId);
    final wrong = PersistentSubmissionOutbox(
        persistence: DiskTestStore(foreign, file), clock: () => clock.now);
    await expectLater(
        wrong.findOperation(upload(1).operationId), throwsStateError);
    expect((await outbox.findOperation(upload(1).operationId))?.state,
        QueuedSubmissionState.pending);
  });

  test('malformed persisted accepted state fails closed', () {
    final entry = QueuedSubmission.pending(upload(1), clock.now).toJson();
    entry['state'] = 'accepted';
    entry['nextAttemptAt'] = null;
    expect(() => QueuedSubmission.fromJson(entry), throwsFormatException);
  });

  test('the same upload session cannot reserve batches concurrently', () async {
    await outbox.enqueue(upload(1));
    await outbox.enqueue(upload(2, client: 2));
    await outbox.withUploadSession((session) async {
      final first = session.readPending(limit: 1);
      await expectLater(session.readPending(limit: 1), throwsStateError);
      final batch = SubmissionBatch.fromSubmissions(await first);
      final response = reply(batch.submissions.map(accept)).reconcile(batch);
      await session.applyReceipts(batch, response);
      await expectLater(
          session.applyReceipts(batch, response), throwsStateError);
    });
    expect((await outbox.findOperation(upload(1).operationId))?.state,
        QueuedSubmissionState.accepted);
    expect(
        (await outbox.findOperation(upload(2, client: 2).operationId))
            ?.attempts,
        0);
  });

  test('invalid reply is persisted as unconfirmed with a scheduled retry',
      () async {
    final item = upload(1);
    await outbox.enqueue(item);
    final result = await sync(Transport(scope,
        (_) => throw const FormatException('Invalid fictional receipt')));
    expect(result.status, SubmissionSyncStatus.invalidResponse);
    outbox = reopen();
    final entry = (await outbox.findOperation(item.operationId))!;
    expect(entry.state, QueuedSubmissionState.pending);
    expect(entry.receipt, isNull);
    expect(entry.lastOutcome, QueueAttemptOutcome.invalidResponse);
    expect(entry.nextAttemptAt, clock.now.add(const Duration(seconds: 5)));
  });

  test('a session cannot reserve work after its exclusive callback finishes',
      () async {
    await outbox.enqueue(upload(1));
    late SubmissionUploadSession closed;
    await outbox.withUploadSession((session) async {
      closed = session;
    });
    await expectLater(closed.readPending(limit: 1), throwsStateError);
  });
}
