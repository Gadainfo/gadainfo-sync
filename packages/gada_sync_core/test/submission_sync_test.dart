import 'dart:async';
import 'dart:convert';

import 'package:gada_sync_core/gada_sync_core.dart';
import 'package:test/test.dart';

String uuid(int number) =>
    '${number.toString().padLeft(8, '0')}-1111-4111-8111-${number.toString().padLeft(12, '0')}';

final scope = SyncScope(
  backendId: 'fictional-backend',
  organizationId: 'demo-organization',
  principalId: 'demo-collector',
  installationId: 'demo-device',
);
final otherScope = SyncScope(
  backendId: 'fictional-backend',
  organizationId: 'other-demo-organization',
  principalId: 'demo-collector',
  installationId: 'demo-device',
);

SubmissionUpload operation(int number) => SubmissionUpload.fromJson({
      'clientId': uuid(number),
      'operationId': uuid(number + 100),
      'formId': 'fictional-attendance',
      'formVersion': 1,
      'collectedAt': '2026-12-21T09:00:00Z',
      'data': {'employeeId': 'DEMO-$number', 'attendance': 'present'},
    });

JsonObject accepted(SubmissionUpload upload, {bool replay = false}) => {
      'operationId': upload.operationId,
      'clientId': upload.clientId,
      'status': replay ? 'already_accepted' : 'accepted',
      'submissionId': 'record-${upload.clientId}',
      'revision': (upload.correction?.baseRevision ?? 0) + 1,
    };

JsonObject rejected(SubmissionUpload upload, {required bool retryable}) => {
      'operationId': upload.operationId,
      'clientId': upload.clientId,
      'status': 'rejected',
      'error': {
        'code': retryable ? 'temporarily_unavailable' : 'invalid_employee',
        'message': 'Fictional validation failure.',
        'retryable': retryable,
      },
    };

SubmissionReceipts receipts(Iterable<JsonObject> results) =>
    SubmissionReceipts.fromJson({
      'type': 'submission_receipts',
      'protocolVersion': protocolVersion,
      'results': results.toList(),
    });

/// Test outbox with atomic staged writes and an exclusive upload session.
/// Production durability and crash-recoverable locks belong to the platform
/// adapter; reusing this instance simulates a reopened coordinator's storage.
final class TestOutbox implements SubmissionOutbox, SubmissionUploadSession {
  @override
  SyncScope scope;
  final pending = <String, SubmissionUpload>{};
  final acceptedReceipts = <String, SubmissionReceipt>{};
  final rejectedReceipts = <String, SubmissionReceipt>{};
  final permanentFailures = <String, SubmissionUpload>{};
  var applyCalls = 0;
  var activeSessions = 0;
  var peakSessions = 0;
  var failRead = false;
  var failBeforeCommit = false;
  var loseCommitConfirmation = false;
  var ignoreLimit = false;
  Future<void> _previous = Future.value();

  TestOutbox(this.scope, Iterable<SubmissionUpload> operations) {
    for (final upload in operations) {
      pending[upload.operationId] = upload;
    }
  }

  @override
  Future<T> withUploadSession<T>(
    Future<T> Function(SubmissionUploadSession) action,
  ) async {
    final previous = _previous;
    final release = Completer<void>();
    _previous = release.future;
    await previous;
    activeSessions++;
    if (activeSessions > peakSessions) peakSessions = activeSessions;
    try {
      return await action(this);
    } finally {
      activeSessions--;
      release.complete();
    }
  }

  @override
  Future<List<SubmissionUpload>> readPending({required int limit}) async {
    if (failRead) throw const TestStorageException();
    return ignoreLimit
        ? pending.values.toList()
        : pending.values.take(limit).toList();
  }

  @override
  Future<void> applyReceipts(
    SubmissionBatch batch,
    ReconciledReceipts result,
  ) async {
    applyCalls++;
    final stagedPending = Map.of(pending);
    final stagedAccepted = Map.of(acceptedReceipts);
    final stagedRejected = Map.of(rejectedReceipts);
    final stagedPermanent = Map.of(permanentFailures);
    for (final upload in batch.submissions) {
      if (pending[upload.operationId]?.toJson() != upload.toJson()) {
        throw StateError('Unexpected queued operation');
      }
    }
    for (final entry in result.accepted.entries) {
      stagedAccepted[entry.key] = entry.value;
      stagedRejected.remove(entry.key);
      stagedPending.remove(entry.key);
    }
    for (final entry in result.rejected.entries) {
      stagedRejected[entry.key] = entry.value;
      if (!entry.value.error!.retryable) {
        stagedPermanent[entry.key] = stagedPending.remove(entry.key)!;
      }
    }
    if (failBeforeCommit) throw const TestStorageException();
    pending
      ..clear()
      ..addAll(stagedPending);
    acceptedReceipts
      ..clear()
      ..addAll(stagedAccepted);
    rejectedReceipts
      ..clear()
      ..addAll(stagedRejected);
    permanentFailures
      ..clear()
      ..addAll(stagedPermanent);
    if (loseCommitConfirmation) throw const TestStorageException();
  }
}

final class TestStorageException implements Exception {
  const TestStorageException();
}

final class TestTransport implements SubmissionUploadTransport {
  @override
  SyncScope scope;
  final FutureOr<SubmissionReceipts> Function(SubmissionBatch) respond;
  final requests = <SubmissionBatch>[];
  final timeouts = <Duration>[];
  var active = 0;
  var peakActive = 0;

  TestTransport(this.scope, this.respond);

  @override
  Future<SubmissionReceipts> upload(
    SubmissionBatch batch, {
    required Duration timeout,
  }) async {
    requests.add(batch);
    timeouts.add(timeout);
    active++;
    if (active > peakActive) peakActive = active;
    try {
      return await respond(batch);
    } finally {
      active--;
    }
  }
}

TestTransport acceptingTransport() => TestTransport(
      scope,
      (batch) => receipts(batch.submissions.map(accepted)),
    );

SubmissionSyncCoordinator coordinator(
        TestOutbox outbox, TestTransport transport, {int batchSize = 100}) =>
    SubmissionSyncCoordinator(
        outbox: outbox, transport: transport, batchSize: batchSize);

void main() {
  test('scope equality binds backend, organization, principal and installation',
      () {
    expect(
        scope,
        SyncScope(
            backendId: 'fictional-backend',
            organizationId: 'demo-organization',
            principalId: 'demo-collector',
            installationId: 'demo-device'));
    expect(scope, isNot(otherScope));
    expect(
        scope,
        isNot(SyncScope(
            backendId: 'other-backend',
            organizationId: scope.organizationId,
            principalId: scope.principalId,
            installationId: scope.installationId)));
    expect(
        scope,
        isNot(SyncScope(
            backendId: 'fictional-backend',
            organizationId: 'demo-organization',
            principalId: 'demo-collector',
            installationId: 'another-device')));
    expect(
        () => SyncScope(
            backendId: 'fictional-backend',
            organizationId: ' ',
            principalId: 'person',
            installationId: 'device'),
        throwsArgumentError);
  });

  test(
      'constructor rejects mismatched scope and invalid batch/timeout settings',
      () {
    final outbox = TestOutbox(scope, []);
    final transport = acceptingTransport();
    expect(
        () =>
            coordinator(outbox, TestTransport(otherScope, (_) => receipts([]))),
        throwsArgumentError);
    expect(
        () => coordinator(outbox, transport, batchSize: 0), throwsRangeError);
    expect(
        () => coordinator(outbox, transport, batchSize: 501), throwsRangeError);
    expect(
        () => SubmissionSyncCoordinator(
            outbox: outbox,
            transport: transport,
            requestTimeout: Duration.zero),
        throwsArgumentError);
  });

  test('an empty queue returns idle without a network request', () async {
    final outbox = TestOutbox(scope, []);
    final transport = acceptingTransport();
    final result = await coordinator(outbox, transport).syncOnce();
    expect(result.status, SubmissionSyncStatus.idle);
    expect(result.attemptedCount, 0);
    expect(transport.requests, isEmpty);
    expect(outbox.applyCalls, 0);
  });

  test(
      'sends a bounded batch and persists only that batch before the next pass',
      () async {
    final operations = [operation(1), operation(2), operation(3)];
    final outbox = TestOutbox(scope, operations);
    final transport = acceptingTransport();
    final sync = coordinator(outbox, transport, batchSize: 2);
    final result = await sync.syncOnce();
    expect(result.status, SubmissionSyncStatus.completed);
    expect(result.attemptedCount, 2);
    expect(result.acceptedCount, 2);
    expect(result.unacknowledgedCount, 0);
    expect(outbox.pending.keys, [operations.last.operationId]);
    expect(outbox.acceptedReceipts.length, 2);
    expect(transport.timeouts.single, const Duration(seconds: 30));
    expect((await sync.syncOnce()).acceptedCount, 1);
    expect(outbox.pending, isEmpty);
    expect(outbox.acceptedReceipts.length, 3);
  });

  test('fails closed if a storage adapter violates its batch limit', () async {
    final outbox = TestOutbox(scope, [operation(1), operation(2)])
      ..ignoreLimit = true;
    final transport = acceptingTransport();
    final result =
        await coordinator(outbox, transport, batchSize: 1).syncOnce();
    expect(result.status, SubmissionSyncStatus.storageFailed);
    expect(transport.requests, isEmpty);
    expect(outbox.pending.length, 2);
  });

  test('handles partial acceptance, missing results and both rejection types',
      () async {
    final operations = List.generate(4, (index) => operation(index + 1));
    final outbox = TestOutbox(scope, operations);
    final transport = TestTransport(
        scope,
        (batch) => receipts([
              rejected(batch.submissions[2], retryable: true),
              accepted(batch.submissions[0]),
              rejected(batch.submissions[1], retryable: false),
              // Operation 4 is not acknowledged.
            ]));
    final result = await coordinator(outbox, transport).syncOnce();
    expect(result.status, SubmissionSyncStatus.completed);
    expect(result.acceptedCount, 1);
    expect(result.rejectedCount, 2);
    expect(result.unacknowledgedCount, 1);
    expect(outbox.acceptedReceipts.keys, [operations[0].operationId]);
    expect(outbox.permanentFailures.keys, [operations[1].operationId]);
    expect(outbox.permanentFailures.values.single.data, operations[1].data);
    expect(outbox.pending.keys,
        [operations[2].operationId, operations[3].operationId]);
    expect(outbox.rejectedReceipts[operations[2].operationId]?.error?.retryable,
        isTrue);
  });

  test('a subsequent pass retries the same transiently rejected operation',
      () async {
    final operations = [operation(1), operation(2)];
    final outbox = TestOutbox(scope, operations);
    var passes = 0;
    final transport = TestTransport(scope, (batch) {
      if (passes++ == 0) {
        return receipts([
          rejected(batch.submissions.first, retryable: true),
          rejected(batch.submissions.last, retryable: false),
        ]);
      }
      expect(batch.submissions.single.toJson(), operations.first.toJson());
      return receipts([accepted(batch.submissions.single)]);
    });
    final sync = coordinator(outbox, transport);
    final initial = await sync.syncOnce();
    expect(initial.rejectedCount, 2);
    expect(sync.isSyncing, isFalse);
    final retried = await sync.syncOnce();
    expect(retried.acceptedCount, 1);
    expect(outbox.pending, isEmpty);
    expect(outbox.permanentFailures.keys, [operations.last.operationId]);
  });

  test('a completely missing acknowledgement leaves operations pending',
      () async {
    final outbox = TestOutbox(scope, [operation(1)]);
    final transport = TestTransport(scope, (_) => receipts([]));
    final result = await coordinator(outbox, transport).syncOnce();
    expect(result.status, SubmissionSyncStatus.completed);
    expect(result.acceptedCount, 0);
    expect(result.unacknowledgedCount, 1);
    expect(outbox.pending.length, 1);
  });

  test('rejects a foreign receipt before applying any accepted outcome',
      () async {
    final outbox = TestOutbox(scope, [operation(1), operation(2)]);
    final transport = TestTransport(
        scope,
        (batch) => receipts([
              accepted(batch.submissions.first),
              accepted(operation(9)),
            ]));
    final result = await coordinator(outbox, transport).syncOnce();
    expect(result.status, SubmissionSyncStatus.invalidResponse);
    expect(result.receipts, isNull);
    expect(outbox.pending.length, 2);
    expect(outbox.applyCalls, 0);
  });

  test('does not apply a malformed or duplicate receipt response', () async {
    final outbox = TestOutbox(scope, [operation(1)]);
    final transport = TestTransport(
        scope,
        (batch) => receipts([
              accepted(batch.submissions.single),
              accepted(batch.submissions.single),
            ]));
    final result = await coordinator(outbox, transport).syncOnce();
    expect(result.status, SubmissionSyncStatus.invalidResponse);
    expect(result.unacknowledgedCount, 1);
    expect(outbox.applyCalls, 0);
  });

  test(
      'a network or throttling failure preserves every operation and retry hint',
      () async {
    final outbox = TestOutbox(scope, [operation(1)]);
    final transport = TestTransport(
        scope,
        (_) => throw UploadTransportException(UploadFailureKind.throttled,
            retryAfter: const Duration(seconds: 20)));
    final result = await coordinator(outbox, transport).syncOnce();
    expect(result.status, SubmissionSyncStatus.transportFailed);
    expect(result.transportFailure, UploadFailureKind.throttled);
    expect(result.retryAfter, const Duration(seconds: 20));
    expect(outbox.pending.length, 1);
    expect(outbox.applyCalls, 0);
  });

  test('lost server reply replays the same operation after coordinator restart',
      () async {
    final upload = operation(1);
    final outbox = TestOutbox(scope, [upload]);
    final server = <String, String>{};
    final transport = TestTransport(scope, (batch) {
      final item = batch.submissions.single;
      final wirePayload = jsonEncode(item.toJson());
      if (server.containsKey(item.operationId)) {
        expect(server[item.operationId], wirePayload);
        return receipts([accepted(item, replay: true)]);
      }
      server[item.operationId] = wirePayload;
      throw TimeoutException('Simulated lost reply after server commit');
    });
    final lost = await coordinator(outbox, transport).syncOnce();
    expect(lost.status, SubmissionSyncStatus.transportFailed);
    expect(lost.transportFailure, UploadFailureKind.timeout);
    expect(outbox.pending.length, 1);
    expect(outbox.acceptedReceipts, isEmpty);
    final recovered = await coordinator(outbox, transport).syncOnce();
    expect(recovered.acceptedCount, 1);
    expect(recovered.receipts!.accepted.values.single.status,
        SubmissionReceiptStatus.alreadyAccepted);
    expect(server.length, 1);
    expect(outbox.pending, isEmpty);
    expect(transport.requests.length, 2);
  });

  test('a storage read failure never sends a batch', () async {
    final outbox = TestOutbox(scope, [operation(1)])..failRead = true;
    final transport = acceptingTransport();
    final result = await coordinator(outbox, transport).syncOnce();
    expect(result.status, SubmissionSyncStatus.storageFailed);
    expect(transport.requests, isEmpty);
    expect(outbox.pending.length, 1);
  });

  test('a receipt commit failure keeps the entire batch available for replay',
      () async {
    final outbox = TestOutbox(scope, [operation(1), operation(2)])
      ..failBeforeCommit = true;
    final transport = acceptingTransport();
    final first = await coordinator(outbox, transport).syncOnce();
    expect(first.status, SubmissionSyncStatus.storageFailed);
    expect(first.receipts, isNull);
    expect(outbox.acceptedReceipts, isEmpty);
    expect(outbox.pending.length, 2);
    outbox.failBeforeCommit = false;
    expect((await coordinator(outbox, transport).syncOnce()).acceptedCount, 2);
    expect(outbox.pending, isEmpty);
  });

  test('a lost local commit confirmation is recovered from stored state',
      () async {
    final outbox = TestOutbox(scope, [operation(1)])
      ..loseCommitConfirmation = true;
    final transport = acceptingTransport();
    final first = await coordinator(outbox, transport).syncOnce();
    expect(first.status, SubmissionSyncStatus.storageFailed);
    expect(first.receipts, isNull);
    expect(outbox.acceptedReceipts.length, 1);
    final later = await coordinator(outbox, transport).syncOnce();
    expect(later.status, SubmissionSyncStatus.idle);
    expect(transport.requests.length, 1);
  });

  test('coalesces simultaneous triggers and releases busy state on completion',
      () async {
    final gate = Completer<void>();
    final started = Completer<void>();
    final outbox = TestOutbox(scope, [operation(1)]);
    final transport = TestTransport(scope, (batch) async {
      started.complete();
      await gate.future;
      return receipts(batch.submissions.map(accepted));
    });
    final sync = coordinator(outbox, transport);
    final first = sync.syncOnce();
    final second = sync.syncOnce();
    expect(identical(first, second), isTrue);
    expect(sync.isSyncing, isTrue);
    await started.future;
    expect(transport.requests.length, 1);
    gate.complete();
    expect((await first).acceptedCount, 1);
    expect((await second).acceptedCount, 1);
    expect(sync.isSyncing, isFalse);
    expect((await sync.syncOnce()).status, SubmissionSyncStatus.idle);
  });

  test(
      'outbox serialization prevents separate coordinators sending the same operation',
      () async {
    final gate = Completer<void>();
    final started = Completer<void>();
    final outbox = TestOutbox(scope, [operation(1)]);
    final transport = TestTransport(scope, (batch) async {
      started.complete();
      await gate.future;
      return receipts(batch.submissions.map(accepted));
    });
    final first = coordinator(outbox, transport).syncOnce();
    final second = coordinator(outbox, transport).syncOnce();
    await started.future;
    expect(outbox.activeSessions, 1);
    gate.complete();
    expect((await first).acceptedCount, 1);
    expect((await second).status, SubmissionSyncStatus.idle);
    expect(outbox.peakSessions, 1);
    expect(transport.peakActive, 1);
    expect(transport.requests.length, 1);
  });

  test('scope change before sync prevents reading or sending work', () async {
    final outbox = TestOutbox(scope, [operation(1)]);
    final transport = acceptingTransport();
    final sync = coordinator(outbox, transport);
    transport.scope = otherScope;
    final result = await sync.syncOnce();
    expect(result.status, SubmissionSyncStatus.scopeChanged);
    expect(transport.requests, isEmpty);
    expect(outbox.applyCalls, 0);
  });

  test(
      'scope change during transport discards the response without updating the outbox',
      () async {
    final gate = Completer<void>();
    final started = Completer<void>();
    final outbox = TestOutbox(scope, [operation(1)]);
    final transport = TestTransport(scope, (batch) async {
      started.complete();
      await gate.future;
      return receipts(batch.submissions.map(accepted));
    });
    final sync = coordinator(outbox, transport);
    final running = sync.syncOnce();
    await started.future;
    transport.scope = otherScope;
    gate.complete();
    final result = await running;
    expect(result.status, SubmissionSyncStatus.scopeChanged);
    expect(result.receipts, isNull);
    expect(outbox.pending.length, 1);
    expect(outbox.applyCalls, 0);
  });
}
