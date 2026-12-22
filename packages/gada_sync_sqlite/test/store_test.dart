import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:gada_sync_core/gada_sync_core.dart';
import 'package:gada_sync_sqlite/gada_sync_sqlite.dart';
import 'package:sqlite3/sqlite3.dart';
import 'package:test/test.dart';

import '../../gada_sync_core/test/support/disk_store.dart' as demo;

import '../../gada_sync_core/test/reference_datasets_test.dart' as dataset;
import '../../gada_sync_core/test/server_commands_test.dart' as command;
import '../../gada_sync_core/test/attachment_sync_test.dart' as media;
import 'support/fictional_keys.dart';

void main() {
  late Directory directory;
  late Keys keys;
  late EncryptedSqliteStore store;
  late PersistentSubmissionOutbox outbox;
  late demo.TestClock clock;

  Future<EncryptedSqliteStore> open({SyncScope? scope, Keys? useKeys}) =>
      EncryptedSqliteStore.open(
        directory: directory,
        scope: scope ?? demo.scope,
        keys: useKeys ?? keys,
      );
  Future<void> reopen() async {
    await store.close();
    store = await open();
    outbox = PersistentSubmissionOutbox(
      persistence: store,
      clock: () => clock.now,
    );
  }

  setUp(() async {
    directory = await Directory.systemTemp.createTemp('gada-encrypted-test-');
    keys = Keys();
    clock = demo.TestClock();
    store = await open();
    outbox = PersistentSubmissionOutbox(
      persistence: store,
      clock: () => clock.now,
    );
    await OfflineFormCatalog(persistence: store).syncOnce(
      demo.DefinitionTransport(
        demo.scope,
        (cursor) => demo.formPage(cursor, 'catalog-1', [
          demo.publishDefinition(demo.demoDefinition('demo-attendance')),
          demo.publishDefinition(
            demo.demoDefinition('purge', purgeAfterAcknowledgement: true),
          ),
        ]),
      ),
    );
  });
  tearDown(() async {
    await store.close();
    await directory.delete(recursive: true);
  });

  test(
    'native encryption, reopen, lost key and wrong key fail closed',
    () async {
      final item = demo.upload(1, attendance: 'FICTIONAL-ENCRYPTION-MARKER');
      await outbox.enqueue(item);
      final path = '${directory.path}/${syncStorageId(demo.scope)}.sqlite';
      await store.close();
      final bytes = await File(path).readAsBytes();
      expect(
        latin1.decode(bytes),
        isNot(contains('FICTIONAL-ENCRYPTION-MARKER')),
      );
      expect(
        latin1.decode(bytes.take(16).toList()),
        isNot('SQLite format 3\u0000'),
      );
      final unkeyed = sqlite3.open(path);
      try {
        expect(
          () => unkeyed.select('SELECT * FROM operations'),
          throwsA(isA<SqliteException>()),
        );
      } finally {
        unkeyed.close();
      }
      await expectLater(
        open(useKeys: Keys()),
        throwsA(
          isA<SqliteStoreException>().having(
            (e) => e.failure,
            'failure',
            SqliteStoreFailure.keyUnavailable,
          ),
        ),
      );
      final wrong = Keys()
        ..values.addAll(
          keys.values.map((id, value) => MapEntry(id, 'v1:ready:${'0' * 64}')),
        );
      await expectLater(
        open(useKeys: wrong),
        throwsA(
          isA<SqliteStoreException>().having(
            (e) => e.failure,
            'failure',
            SqliteStoreFailure.invalidDatabase,
          ),
        ),
      );
      await reopen();
      expect(
        (await outbox.findOperation(item.operationId))?.upload.data,
        item.data,
      );
    },
  );

  test(
    'required datasets include pinned old drafts and current forms',
    () async {
      final datasets = OfflineReferenceDatasets(persistence: store);
      final forms = OfflineFormCatalog(persistence: store);
      FormDefinition form(int version) => demo.demoDefinition(
        'roster-form',
        version: version,
        bindings: [
          {
            'path': '/employee',
            'datasetId': dataset.roster,
            'version': version,
            'selection': 'single',
          },
        ],
        schema: {
          'properties': {
            'employee': {'type': 'string'},
          },
        },
      );
      await datasets.syncChangesOnce(
        dataset.DatasetTransport(
          demo.scope,
          metadata: (cursor) => dataset.feed(cursor, 'dataset-1', [
            dataset.publish(1, 1),
            {
              'datasetId': 'unrelated',
              'availability': 'available',
              'manifest': {
                'datasetId': 'unrelated',
                'version': 1,
                'title': 'Unrelated',
                'itemCount': 1,
              },
            },
          ]),
        ),
      );
      await forms.syncOnce(
        demo.DefinitionTransport(
          demo.scope,
          (cursor) => demo.formPage(cursor, 'form-1', [
            demo.publishDefinition(form(1)),
          ]),
        ),
      );
      await outbox.createDraft(formId: 'roster-form', formVersion: 1);
      await datasets.syncChangesOnce(
        dataset.DatasetTransport(
          demo.scope,
          metadata: (cursor) =>
              dataset.feed(cursor, 'dataset-2', [dataset.publish(2, 1)]),
        ),
      );
      await forms.syncOnce(
        demo.DefinitionTransport(
          demo.scope,
          (cursor) => demo.formPage(cursor, 'form-2', [
            demo.publishDefinition(form(2)),
          ]),
        ),
      );
      final needed = await datasets.listRequiredIncomplete();
      expect(needed.map((version) => version.manifest.datasetId), [
        dataset.roster,
        dataset.roster,
      ]);
      expect(needed.map((version) => version.manifest.version), [1, 2]);
      await datasets.syncVersionOnce(
        dataset.DatasetTransport(
          demo.scope,
          download: (version, cursor) => dataset.rows(version, cursor, null, [
            dataset.item('one', 'Fictional employee'),
          ]),
        ),
        dataset.roster,
        1,
      );
      expect(
        (await datasets.listRequiredIncomplete()).map(
          (v) => v.manifest.version,
        ),
        [2],
      );
    },
  );

  test('scope isolation and exclusive ownership', () async {
    await expectLater(
      open(),
      throwsA(
        isA<SqliteStoreException>().having(
          (e) => e.failure,
          'failure',
          SqliteStoreFailure.ownershipUnavailable,
        ),
      ),
    );
    final item = demo.upload(1);
    await outbox.enqueue(item);
    final otherScope = SyncScope(
      backendId: demo.scope.backendId,
      organizationId: 'fictional-other',
      principalId: demo.scope.principalId,
      installationId: demo.scope.installationId,
    );
    final other = await open(scope: otherScope);
    try {
      expect(
        await PersistentSubmissionOutbox(
          persistence: other,
        ).findOperation(item.operationId),
        isNull,
      );
      expect(keys.values, hasLength(2));
    } finally {
      await other.close();
    }
  });

  test(
    'rollback and committed notifications, transaction handle invalidation',
    () async {
      final events = <void>[];
      final subscription = store.changes.listen(events.add);
      late SubmissionQueueTransaction escaped;
      try {
        await expectLater(
          store.transaction((tx) async {
            escaped = tx;
            await tx.writeFormCursor('uncommitted');
            throw StateError('abort fictional write');
          }),
          throwsStateError,
        );
        expect(
          await store.transaction((tx) => tx.readFormCursor()),
          'catalog-1',
        );
        await expectLater(escaped.writeFormCursor('invalid'), throwsStateError);
        await Future<void>.delayed(Duration.zero);
        expect(events, isEmpty);
        await store.transaction((tx) => tx.writeFormCursor('committed'));
        await Future<void>.delayed(Duration.zero);
        expect(events, hasLength(1));
      } finally {
        await subscription.cancel();
      }
      await reopen();
      expect(await store.transaction((tx) => tx.readFormCursor()), 'committed');
    },
  );

  test(
    'draft, queue, receipt-driven purge and durable status survive reopen',
    () async {
      final draft = await outbox.createDraft(
        formId: 'purge',
        formVersion: 1,
        data: {'attendance': 'FICTIONAL-PURGE-MARKER'},
      );
      await reopen();
      expect((await outbox.listDrafts()).single.data, draft.data);
      final queued = await outbox.submitDraft(draft);
      await reopen();
      expect((await outbox.readStatus()).readyCount, 1);
      final sync = SubmissionSyncCoordinator(
        outbox: outbox,
        transport: demo.Transport(
          demo.scope,
          (batch) => demo.reply(batch.submissions.map(demo.accept)),
        ),
      );
      expect((await sync.syncOnce()).acceptedCount, 1);
      await sync.close();
      await reopen();
      final accepted = (await outbox.findOperation(queued.operationId))!;
      expect(accepted.payloadPurged, isTrue);
      expect(accepted.retainedUpload, isNull);
      expect(accepted.receipt?.revision, 1);
      expect((await outbox.readStatus()).lastAcceptedAt, clock.now);
      expect(
        jsonEncode(accepted.toJson()),
        isNot(contains('FICTIONAL-PURGE-MARKER')),
      );
    },
  );

  test(
    'upload exclusion does not hold a data transaction during network work',
    () async {
      await outbox.enqueue(demo.upload(1));
      final sent = Completer<SubmissionBatch>();
      final finish = Completer<SubmissionReceipts>();
      final first = SubmissionSyncCoordinator(
        outbox: outbox,
        transport: demo.Transport(demo.scope, (batch) {
          sent.complete(batch);
          return finish.future;
        }),
      );
      final second = SubmissionSyncCoordinator(
        outbox: outbox,
        transport: demo.Transport(
          demo.scope,
          (batch) => demo.reply(batch.submissions.map(demo.accept)),
        ),
      );
      final active = first.syncOnce();
      final batch = await sent.future;
      final next = second.syncOnce();
      expect((await outbox.readStatus()).retryScheduledCount, 1);
      await outbox.enqueue(demo.upload(2, client: 2));
      finish.complete(demo.reply(batch.submissions.map(demo.accept)));
      expect((await active).acceptedCount, 1);
      expect((await next).acceptedCount, 1);
      expect((await outbox.readStatus()).acceptedCount, 2);
      await first.close();
      await second.close();
    },
  );

  test('missing initialized file does not silently replace data', () async {
    await store.close();
    await File(
      '${directory.path}/${syncStorageId(demo.scope)}.sqlite',
    ).delete();
    await expectLater(
      open(),
      throwsA(
        isA<SqliteStoreException>().having(
          (e) => e.failure,
          'failure',
          SqliteStoreFailure.invalidDatabase,
        ),
      ),
    );
  });

  test(
    'dataset pagination, Unicode cursor order and eligibility share an atomic store',
    () async {
      var datasets = OfflineReferenceDatasets(persistence: store);
      await datasets.syncChangesOnce(
        dataset.DatasetTransport(
          demo.scope,
          metadata: (cursor) =>
              dataset.feed(cursor, 'dataset-1', [dataset.publish(1, 2)]),
        ),
      );
      final firstId = '\u{10000}';
      final secondId = '\uE000';
      await datasets.syncVersionOnce(
        dataset.DatasetTransport(
          demo.scope,
          download: (version, cursor) => dataset.rows(version, cursor, 'next', [
            dataset.item(firstId, 'Équipe A'),
          ]),
        ),
        dataset.roster,
        1,
      );
      await reopen();
      datasets = OfflineReferenceDatasets(persistence: store);
      expect((await datasets.findVersion(dataset.roster, 1))?.receivedCount, 1);
      await datasets.syncVersionOnce(
        dataset.DatasetTransport(
          demo.scope,
          download: (version, cursor) => dataset.rows(version, cursor, null, [
            dataset.item(secondId, 'Équipe B'),
          ]),
        ),
        dataset.roster,
        1,
      );
      expect(
        (await datasets.search(
          dataset.roster,
          1,
          query: 'ÉQUIPE',
          limit: 1,
        )).single.itemId,
        firstId,
      );
      expect(
        (await datasets.search(
          dataset.roster,
          1,
          afterItemId: firstId,
        )).single.itemId,
        secondId,
      );
      final bound = demo.demoDefinition(
        'bound',
        bindings: [
          {
            'path': '/choice',
            'datasetId': dataset.roster,
            'version': 1,
            'selection': 'single',
          },
        ],
      );
      await OfflineFormCatalog(persistence: store).syncOnce(
        demo.DefinitionTransport(
          demo.scope,
          (cursor) => demo.formPage(cursor, 'catalog-2', [
            demo.publishDefinition(bound),
          ]),
        ),
      );
      final draft = await outbox.createDraft(
        formId: 'bound',
        formVersion: 1,
        data: {'choice': firstId},
      );
      await outbox.submitDraft(draft);
      expect((await outbox.readStatus()).readyCount, 1);
      await datasets.syncChangesOnce(
        dataset.DatasetTransport(
          demo.scope,
          metadata: (cursor) => dataset.feed(cursor, 'dataset-2', [
            {'datasetId': dataset.roster, 'availability': 'revoked'},
          ]),
        ),
      );
      expect((await outbox.readStatus()).blockedCount, 1);
      expect(await outbox.nextPendingAttemptAt(), isNull);
      expect(
        await store.transaction((tx) => tx.readReady(clock.now, 5)),
        isEmpty,
      );
    },
  );

  test(
    'command ledger and returned correction survive reopen with acknowledgement recovery',
    () async {
      final item = demo.upload(1);
      await outbox.enqueue(item);
      final sync = SubmissionSyncCoordinator(
        outbox: outbox,
        transport: demo.Transport(
          demo.scope,
          (batch) => demo.reply(batch.submissions.map(demo.accept)),
        ),
      );
      await sync.syncOnce();
      await sync.close();
      final request = command.command(item, 201, action: 'return_to_draft');
      final first = ServerCommandCoordinator(
        outbox: outbox,
        transport: command.CommandsTransport(
          demo.scope,
          () => command.commands([request]),
          (_) => throw const SocketException('fictional network outage'),
        ),
      );
      expect((await first.syncOnce()).pull.appliedCount, 1);
      await first.close();
      await reopen();
      expect(
        (await outbox.listDrafts()).single.review?.reason,
        'Correct the fictional attendance',
      );
      expect((await outbox.readStatus()).pendingCommandAcknowledgementCount, 1);
      final retry = ServerCommandCoordinator(
        outbox: outbox,
        transport: command.CommandsTransport(
          demo.scope,
          () => command.commands([]),
        ),
      );
      expect((await retry.syncOnce()).acknowledgements.confirmedCount, 1);
      await retry.close();
      expect(
        (await outbox.listCommandStatuses()).single.pendingAcknowledgement,
        isFalse,
      );
    },
  );

  test(
    'process termination releases ownership, rolls back incomplete write and retains attempt',
    () async {
      final item = demo.upload(1);
      await outbox.enqueue(item);
      await store.close();
      final process = await Process.start(
        Platform.resolvedExecutable,
        ['run', 'test/support/crash_worker.dart', directory.path],
        environment: {'CI': 'true'},
      );
      final stderr = process.stderr.transform(utf8.decoder).join();
      final lines = StreamIterator(
        process.stdout.transform(utf8.decoder).transform(const LineSplitter()),
      );
      int? workerPid;
      try {
        process.stdin.writeln(jsonEncode(keys.values));
        await process.stdin.flush();
        while (await lines.moveNext().timeout(const Duration(seconds: 30))) {
          final match = RegExp(r'ready:(\d+)$').firstMatch(lines.current);
          if (match != null) {
            workerPid = int.parse(match.group(1)!);
            break;
          }
        }
        expect(
          workerPid,
          isNotNull,
          reason: 'Native child failed to reserve the operation',
        );
        await expectLater(
          open(),
          throwsA(
            isA<SqliteStoreException>().having(
              (e) => e.failure,
              'failure',
              SqliteStoreFailure.ownershipUnavailable,
            ),
          ),
        );
        Process.killPid(workerPid!, ProcessSignal.sigkill);
        await process.exitCode.timeout(const Duration(seconds: 10));
        await reopen();
        expect(
          await store.transaction((tx) => tx.readFormCursor()),
          'catalog-1',
        );
        final pending = (await outbox.findOperation(item.operationId))!;
        expect(pending.attempts, 1);
        expect(pending.state, QueuedSubmissionState.pending);
        expect((await outbox.readStatus()).retryScheduledCount, 1);
        clock.advance(const Duration(minutes: 5));
        final retry = SubmissionSyncCoordinator(
          outbox: outbox,
          transport: demo.Transport(
            demo.scope,
            (batch) => demo.reply(
              batch.submissions.map((item) => demo.accept(item, replay: true)),
            ),
          ),
        );
        expect((await retry.syncOnce()).acceptedCount, 1);
        await retry.close();
      } finally {
        if (workerPid != null) {
          Process.killPid(workerPid, ProcessSignal.sigkill);
        }
        process.kill(ProcessSignal.sigkill);
        await lines.cancel();
        await process.stdin.close();
        await stderr.timeout(const Duration(seconds: 10));
      }
    },
    timeout: const Timeout(Duration(minutes: 2)),
  );

  test(
    'simulated disk-full result rolls back and excludes native error content',
    () async {
      await expectLater(
        store.transaction((tx) async {
          await tx.writeFormCursor('fictional-incomplete');
          throw SqliteException(
            extendedResultCode: SqlError.SQLITE_FULL,
            message: 'FICTIONAL-SENSITIVE-ERROR',
          );
        }),
        throwsA(
          isA<SqliteStoreException>()
              .having(
                (e) => e.failure,
                'failure',
                SqliteStoreFailure.insufficientStorage,
              )
              .having(
                (e) => e.toString(),
                'sanitized message',
                isNot(contains('FICTIONAL-SENSITIVE-ERROR')),
              ),
        ),
      );
      await reopen();
      expect(await store.transaction((tx) => tx.readFormCursor()), 'catalog-1');
    },
  );

  test(
    'unsupported future database version is rejected without migration or recreation',
    () async {
      await store.close();
      final file = '${directory.path}/${syncStorageId(demo.scope)}.sqlite';
      final fixtureKey = keys.values.values.single.split(':').last;
      final database = sqlite3.open(file);
      try {
        database.execute('PRAGMA key = "x\'$fixtureKey\'"');
        database.execute('PRAGMA user_version=99');
      } finally {
        database.close();
      }
      await expectLater(
        open(),
        throwsA(
          isA<SqliteStoreException>().having(
            (e) => e.failure,
            'failure',
            SqliteStoreFailure.unsupportedSchema,
          ),
        ),
      );
    },
  );

  test(
    'upgrade version 1 encrypted store without dropping queued data and persist attachment chunks',
    () async {
      final existing = demo.upload(1);
      await outbox.enqueue(existing);
      await store.close();
      final file = '${directory.path}/${syncStorageId(demo.scope)}.sqlite';
      // Fixture equivalent to the previous SDK schema, before any attachments.
      final database = sqlite3.open(file);
      final fixtureKey = keys.values.values.single.split(':').last;
      try {
        database.execute('PRAGMA key = "x\'$fixtureKey\'"');
        for (final table in [
          'operation_attachments',
          'draft_attachments',
          'attachment_chunks',
          'attachments',
        ]) {
          database.execute('DROP TABLE $table');
        }
        database.execute('PRAGMA user_version=1');
      } finally {
        database.close();
      }
      await reopen();
      expect(
        (await outbox.findOperation(existing.operationId))?.upload.data,
        existing.data,
      );
      final draft = await outbox.createDraft(formId: 'purge', formVersion: 1);
      final bytes = utf8.encode('FICTIONAL-PRIVATE-ATTACHMENT-MARKER');
      final imported = await outbox.importAttachment(
        draft,
        Stream.value(bytes),
        contentType: 'text/plain',
      );
      final queued = await outbox.submitDraft(
        await outbox.saveDraft(
          draft,
          {'attachment': imported.attachmentId},
          attachmentIds: [imported.attachmentId],
        ),
      );
      await reopen();
      expect((await outbox.readStatus()).blockedCount, 1);
      expect((await outbox.readStatus()).readyCount, 1);
      final retained = await outbox
          .readAttachmentContent(imported.attachmentId)
          .expand((chunk) => chunk)
          .toList();
      expect(retained, bytes);
      final diskBytes = await File(file).readAsBytes();
      expect(
        latin1.decode(diskBytes),
        isNot(contains('FICTIONAL-PRIVATE-ATTACHMENT-MARKER')),
      );
      final transport = media.AttachmentTestTransport(demo.scope)
        ..scanApproved = true;
      final attachments = AttachmentSyncCoordinator(
        outbox: outbox,
        transport: transport,
      );
      expect(
        (await attachments.syncOnce()).status,
        AttachmentSyncStatus.accepted,
      );
      await attachments.close();
      final sync = SubmissionSyncCoordinator(
        outbox: outbox,
        transport: demo.Transport(
          demo.scope,
          (batch) => demo.reply(batch.submissions.map(demo.accept)),
        ),
      );
      expect((await sync.syncOnce()).acceptedCount, 2);
      await sync.close();
      await reopen();
      expect(
        (await outbox.findOperation(queued.operationId))?.payloadPurged,
        isTrue,
      );
      expect(
        (await outbox.findAttachment(imported.attachmentId))?.payloadPurged,
        isTrue,
      );
      expect(
        await store.transaction(
          (tx) => tx.readAttachmentChunk(imported.attachmentId, 0),
        ),
        isNull,
      );
    },
  );

  test(
    'explicit deletion removes file chunks and a verified snapshot restores attachment identity',
    () async {
      final draft = await outbox.createDraft(
        formId: 'demo-attendance',
        formVersion: 1,
      );
      final imported = await outbox.importAttachment(
        draft,
        Stream.value([5, 7, 9]),
        contentType: 'image/jpeg',
      );
      final edited = await outbox.saveDraft(
        draft,
        {'photo': imported.attachmentId},
        attachmentIds: [imported.attachmentId],
      );
      final queued = await outbox.submitDraft(edited);
      final attachments = AttachmentSyncCoordinator(
        outbox: outbox,
        transport: media.AttachmentTestTransport(demo.scope)
          ..scanApproved = true,
      );
      await attachments.syncOnce();
      await attachments.close();
      final sync = SubmissionSyncCoordinator(
        outbox: outbox,
        transport: demo.Transport(
          demo.scope,
          (batch) => demo.reply(batch.submissions.map(demo.accept)),
        ),
      );
      expect((await sync.syncOnce()).acceptedCount, 1);
      await sync.close();
      final request = command.command(queued.upload, 221);
      final delete = ServerCommandCoordinator(
        outbox: outbox,
        transport: command.CommandsTransport(
          demo.scope,
          () => command.commands([request]),
        ),
      );
      expect((await delete.syncOnce()).pull.appliedCount, 1);
      await delete.close();
      await reopen();
      expect(
        (await outbox.findAttachment(imported.attachmentId))?.payloadPurged,
        isTrue,
      );
      final correction = command.command(
        queued.upload,
        222,
        action: 'return_to_draft',
        snapshot: true,
      );
      (correction['snapshot'] as JsonObject)['attachmentIds'] = [
        imported.attachmentId,
      ];
      final restore = ServerCommandCoordinator(
        outbox: outbox,
        transport: command.CommandsTransport(
          demo.scope,
          () => command.commands([correction]),
        ),
      );
      expect((await restore.syncOnce()).pull.appliedCount, 1);
      await restore.close();
      final restored = (await outbox.listDrafts()).single;
      expect(restored.attachmentIds, [imported.attachmentId]);
      await outbox.submitDraft(restored);
      expect((await outbox.readStatus()).readyCount, 1);
    },
  );
}
