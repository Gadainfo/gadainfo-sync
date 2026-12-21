import 'dart:async';
import 'dart:io';

import 'package:gada_sync_core/gada_sync_core.dart';
import 'package:test/test.dart';

import 'support/disk_store.dart';

CommandBatch commands(List<JsonObject> items) => CommandBatch.fromJson({
      'type': 'command_batch',
      'protocolVersion': protocolVersion,
      'commands': items,
    });
CommandReceiptAcknowledgements confirm(Iterable<CommandReceipt> receipts) =>
    CommandReceiptAcknowledgements.fromJson({
      'type': 'command_receipt_acknowledgements',
      'protocolVersion': protocolVersion,
      'results': receipts.map((receipt) => receipt.toJson()).toList()
    });

JsonObject command(SubmissionUpload item, int id,
        {String action = 'delete_submission',
        int revision = 1,
        bool snapshot = false,
        String? submissionId}) =>
    {
      'commandId': uuid(id),
      'clientId': item.clientId,
      'submissionId': submissionId ?? 'record-${item.clientId}',
      'expectedRevision': revision,
      'issuedAt': '2026-12-21T10:00:00Z',
      'action': action,
      if (action == 'return_to_draft') ...{
        'reason': 'Correct the fictional attendance',
        'fields': ['/attendance'],
        'dueAt': '2026-12-22T12:00:00Z',
        if (snapshot)
          'snapshot': {
            'formId': item.formId,
            'formVersion': item.formVersion,
            'collectedAt': item.collectedAt,
            'data': item.data
          },
      }
    };

final class CommandsTransport implements ServerCommandTransport {
  @override
  SyncScope scope;
  final FutureOr<CommandBatch> Function() receive;
  final FutureOr<CommandReceiptAcknowledgements> Function(CommandReceipts)?
      send;
  final List<CommandReceipts> sent = [];
  CommandsTransport(this.scope, this.receive, [this.send]);
  @override
  Future<CommandBatch> downloadCommands(
          {required int limit, required Duration timeout}) async =>
      await receive();
  @override
  Future<CommandReceiptAcknowledgements> acknowledgeCommands(
      CommandReceipts receipts,
      {required Duration timeout}) async {
    sent.add(receipts);
    return send == null ? confirm(receipts.results) : await send!(receipts);
  }
}

void main() {
  late Directory dir;
  late DiskTestStore store;
  late PersistentSubmissionOutbox outbox;
  late TestClock clock;
  void reopen() {
    store = DiskTestStore(scope, File('${dir.path}/store.json'));
    outbox =
        PersistentSubmissionOutbox(persistence: store, clock: () => clock.now);
  }

  setUp(() async {
    dir = await Directory.systemTemp.createTemp('gada-server-commands-');
    clock = TestClock();
    reopen();
    await OfflineFormCatalog(persistence: store).syncOnce(DefinitionTransport(
        scope,
        (cursor) => formPage(cursor, 'forms-1', [
              publishDefinition(demoDefinition('demo-attendance')),
              publishDefinition(
                  demoDefinition('purge', purgeAfterAcknowledgement: true)),
            ])));
  });
  tearDown(() => dir.delete(recursive: true));

  Future<SubmissionSyncResult> acceptPending() => SubmissionSyncCoordinator(
          outbox: outbox,
          transport:
              Transport(scope, (batch) => reply(batch.submissions.map(accept))))
      .syncOnce();
  Future<CommandSyncResult> run(List<JsonObject> items,
          {FutureOr<CommandReceiptAcknowledgements> Function(CommandReceipts)?
              send}) =>
      ServerCommandCoordinator(
              outbox: outbox,
              transport: CommandsTransport(scope, () => commands(items), send))
          .syncOnce();
  Future<CommandLedgerEntry?> ledger(int id) =>
      store.transaction((tx) => tx.findCommand(uuid(id)));

  test(
      'delete defers pending work then purges exactly the acknowledged payload and replays receipts',
      () async {
    final item = upload(1, attendance: 'FICTIONAL-DELETE-MARKER');
    await outbox.enqueue(item);
    final request = command(item, 21);
    expect((await run([request])).pull.deferredCount, 1);
    expect((await ledger(21))?.receipt.code, 'local_work_pending');
    expect((await outbox.findOperation(item.operationId))?.retainedUpload?.data,
        item.data);
    expect((await acceptPending()).acceptedCount, 1);
    final applied = await run([request],
        send: (_) => throw const SocketException('lost response'));
    expect(applied.pull.appliedCount, 1);
    expect(applied.acknowledgements.status, CommandSyncStatus.transportFailed);
    reopen();
    final accepted = (await outbox.findOperation(item.operationId))!;
    expect(accepted.payloadPurged, isTrue);
    expect(accepted.retainedUpload, isNull);
    expect(accepted.receipt?.revision, 1);
    expect((await outbox.findOperationStatus(item.operationId))?.payloadPurged,
        isTrue);
    expect((await outbox.readStatus()).acceptedCount, 1);
    expect(await store.file.readAsString(),
        isNot(contains('FICTIONAL-DELETE-MARKER')));
    await expectLater(outbox.enqueue(item), throwsStateError);
    expect((await ledger(21))?.pendingAcknowledgement, isTrue);
    expect((await run([])).acknowledgements.confirmedCount, 1);
    expect((await run([request])).pull.alreadyAppliedCount, 1);
    expect((await ledger(21))?.pendingAcknowledgement, isFalse);
    final conflict = await run([
      {...request, 'expectedRevision': 2}
    ]);
    expect(conflict.pull.status, CommandSyncStatus.invalidResponse);
    expect((await ledger(21))?.receipt.status,
        CommandReceiptStatus.alreadyApplied);
  });

  test(
      'returned draft preserves reason and user edits through duplicate delivery and resubmission',
      () async {
    final item = upload(1);
    await outbox.enqueue(item);
    await acceptPending();
    final request = command(item, 31, action: 'return_to_draft');
    expect(
        (await run([request],
                send: (_) => throw const SocketException('lost ack')))
            .pull
            .appliedCount,
        1);
    reopen();
    final draft = (await outbox.listDrafts()).single;
    expect(draft.review?.reason, 'Correct the fictional attendance');
    expect(draft.review?.fields, ['/attendance']);
    expect(draft.review?.dueAt, '2026-12-22T12:00:00Z');
    expect(draft.clientId, item.clientId);
    expect(draft.operationId, isNot(item.operationId));
    final edited = await outbox
        .saveDraft(draft, {'employeeId': 'DEMO-1', 'attendance': 'absent'});
    await run([request]);
    expect((await outbox.listDrafts()).single.toJson(), edited.toJson());
    final competing = await run(
        [command(item, 32, action: 'return_to_draft'), command(item, 33)]);
    expect(competing.pull.deferredCount, 2);
    final operation = await outbox.submitDraft(edited);
    expect(operation.correction?.commandId, uuid(31));
    expect(operation.correction?.baseRevision, 1);
    expect((await acceptPending()).acceptedCount, 1);
    expect(
        (await outbox.findOperation(operation.operationId))?.receipt?.revision,
        2);
    expect((await outbox.findOperation(item.operationId))?.isCurrent, isFalse);
    expect((await run([request])).pull.alreadyAppliedCount, 1);
    expect(await outbox.listDrafts(), isEmpty);
    expect((await run([command(item, 33)])).pull.rejectedCount, 1);
    expect((await ledger(33))?.receipt.code, 'stale_revision');
  });

  test(
      'purge-after-ack and authorized snapshot restore keep minimal receipts and exact version',
      () async {
    final item = SubmissionUpload.fromJson({
      ...upload(1, attendance: 'FICTIONAL-AUTO-PURGE').toJson(),
      'formId': 'purge'
    });
    await outbox.enqueue(item);
    final failed = SubmissionSyncCoordinator(
        outbox: outbox,
        transport: Transport(scope, (batch) {
          store.failBeforeCommit = true;
          return reply(batch.submissions.map(accept));
        }));
    expect(
        (await failed.syncOnce()).status, SubmissionSyncStatus.storageFailed);
    expect((await outbox.findOperation(item.operationId))?.retainedUpload,
        isNotNull);
    clock.advance(const Duration(minutes: 5));
    expect((await acceptPending()).acceptedCount, 1);
    reopen();
    expect(
        (await outbox.findOperation(item.operationId))?.payloadPurged, isTrue);
    expect(await store.file.readAsString(),
        isNot(contains('FICTIONAL-AUTO-PURGE')));
    expect(
        (await run([command(item, 41, action: 'return_to_draft')]))
            .pull
            .deferredCount,
        1);
    expect((await ledger(41))?.receipt.code, 'snapshot_required');
    final request =
        command(item, 42, action: 'return_to_draft', snapshot: true);
    expect((await run([request])).pull.appliedCount, 1);
    reopen();
    final draft = (await outbox.listDrafts()).single;
    expect(draft.data, item.data);
    expect(draft.formVersion, 1);
    expect((await ledger(42))!.toJson().toString(),
        isNot(contains('FICTIONAL-AUTO-PURGE')));
    final revision = await outbox.submitDraft(draft);
    expect((await acceptPending()).acceptedCount, 1);
    expect(
        (await outbox.findOperation(revision.operationId))?.receipt?.revision,
        2);
    expect((await outbox.findOperation(revision.operationId))?.payloadPurged,
        isTrue);
    expect(await store.file.readAsString(),
        isNot(contains('FICTIONAL-AUTO-PURGE')));
  });

  test(
      'command effect and receipt roll back together and recover a lost local commit',
      () async {
    final item = upload(1);
    await outbox.enqueue(item);
    await acceptPending();
    final request = command(item, 51, action: 'return_to_draft');
    store.failBeforeCommit = true;
    expect((await run([request])).pull.status, CommandSyncStatus.storageFailed);
    expect(await ledger(51), isNull);
    expect(await outbox.listDrafts(), isEmpty);
    store.loseCommitConfirmation = true;
    final uncertain = await run([request],
        send: (_) => throw const SocketException('lost ack'));
    expect(uncertain.pull.status, CommandSyncStatus.storageFailed);
    reopen();
    expect((await outbox.listDrafts()), hasLength(1));
    expect((await ledger(51))?.pendingAcknowledgement, isTrue);
    expect((await run([])).acknowledgements.confirmedCount, 1);
    final draft = (await outbox.listDrafts()).single;
    await outbox.discardDraft(draft);
    expect((await run([request])).pull.alreadyAppliedCount, 1);
    expect(await outbox.listDrafts(), isEmpty);
  });

  test(
      'receipt echo may be partial; foreign or changed echoes clear no pending outcome',
      () async {
    final item = upload(1);
    await outbox.enqueue(item);
    await acceptPending();
    final response = await run(
        [command(item, 61), command(item, 62, submissionId: 'wrong-id')],
        send: (receipts) => confirm([receipts.results.first]));
    expect(response.pull.appliedCount, 1);
    expect(response.pull.rejectedCount, 1);
    expect(response.acknowledgements.confirmedCount, 1);
    expect((await ledger(61))?.pendingAcknowledgement, isFalse);
    expect((await ledger(62))?.pendingAcknowledgement, isTrue);
    final changed = await run([],
        send: (receipts) => confirm([
              CommandReceipt.fromJson(
                  {'commandId': uuid(62), 'status': 'applied'})
            ]));
    expect(changed.acknowledgements.status, CommandSyncStatus.invalidResponse);
    expect((await ledger(62))?.pendingAcknowledgement, isTrue);
    expect((await run([])).acknowledgements.confirmedCount, 1);
  });

  test(
      'old deferred acknowledgement cannot clear an applied outcome committed concurrently',
      () async {
    final item = upload(1);
    await outbox.enqueue(item);
    final request = command(item, 71);
    final waiting = Completer<CommandReceipts>();
    final ack = Completer<CommandReceiptAcknowledgements>();
    final first =
        CommandsTransport(scope, () => commands([request]), (receipts) {
      waiting.complete(receipts);
      return ack.future;
    });
    final pending =
        ServerCommandCoordinator(outbox: outbox, transport: first).syncOnce();
    final deferred = await waiting.future;
    expect(deferred.results.single.status, CommandReceiptStatus.deferred);
    await acceptPending();
    final applied = await run([request], send: (_) => confirm([]));
    expect(applied.pull.appliedCount, 1);
    ack.complete(confirm(deferred.results));
    expect((await pending).acknowledgements.confirmedCount, 0);
    expect((await ledger(71))?.receipt.status, CommandReceiptStatus.applied);
    expect((await ledger(71))?.pendingAcknowledgement, isTrue);
    expect((await run([])).acknowledgements.confirmedCount, 1);
  });

  test('invalid snapshots and missing dependencies preserve local work',
      () async {
    final item = upload(1);
    await outbox.enqueue(item);
    await acceptPending();
    final mismatched =
        command(item, 91, action: 'return_to_draft', snapshot: true);
    final snapshot = mismatched['snapshot'] as JsonObject;
    snapshot['data'] = {'attendance': 'different'};
    expect((await run([mismatched])).pull.rejectedCount, 1);
    expect((await ledger(91))?.receipt.code, 'snapshot_identity_mismatch');
    expect(await outbox.listDrafts(), isEmpty);
    final another = SubmissionUpload.fromJson({
      ...upload(2, client: 2).toJson(),
      'formId': 'historical-form',
      'formVersion': 3
    });
    final missing =
        command(another, 92, action: 'return_to_draft', snapshot: true);
    expect((await run([missing])).pull.deferredCount, 1);
    expect((await ledger(92))?.receipt.code, 'form_version_unavailable');
    await OfflineFormCatalog(persistence: store).syncOnce(DefinitionTransport(
        scope,
        (cursor) => formPage(cursor, 'forms-2', [
              publishDefinition(demoDefinition('historical-form', version: 3))
            ])));
    expect((await run([missing])).pull.appliedCount, 1);
    expect((await outbox.listDrafts()).single.formVersion, 3);
  });

  test(
      'authorized snapshot can restore a record with no local receipt, but a scope switch cannot',
      () async {
    final item = upload(1);
    final request =
        command(item, 81, action: 'return_to_draft', snapshot: true);
    final received = Completer<CommandBatch>();
    final started = Completer<void>();
    final transport = CommandsTransport(scope, () {
      started.complete();
      return received.future;
    });
    final coordinator =
        ServerCommandCoordinator(outbox: outbox, transport: transport);
    final pending = coordinator.syncOnce();
    await started.future;
    transport.scope = SyncScope(
        backendId: 'other',
        organizationId: scope.organizationId,
        principalId: scope.principalId,
        installationId: scope.installationId);
    received.complete(commands([request]));
    expect((await pending).pull.status, CommandSyncStatus.scopeChanged);
    expect(await outbox.listDrafts(), isEmpty);
    expect((await run([request])).pull.appliedCount, 1);
    final draft = (await outbox.listDrafts()).single;
    expect(draft.clientId, item.clientId);
    await outbox.submitDraft(draft);
    expect((await acceptPending()).acceptedCount, 1);
  });
}
