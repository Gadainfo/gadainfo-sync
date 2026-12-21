import 'dart:async';
import 'dart:io';

import 'package:gada_sync_core/gada_sync_core.dart';
import 'package:test/test.dart';

import 'support/disk_store.dart';

void main() {
  late Directory dir;
  late DiskTestStore store;
  late OfflineFormCatalog catalog;
  late PersistentSubmissionOutbox outbox;
  final clock = TestClock();

  void reopen() {
    store = DiskTestStore(scope, File('${dir.path}/store.json'));
    catalog = OfflineFormCatalog(persistence: store);
    outbox =
        PersistentSubmissionOutbox(persistence: store, clock: () => clock.now);
  }

  setUp(() async {
    dir = await Directory.systemTemp.createTemp('gada-form-catalog-');
    reopen();
  });
  tearDown(() => dir.delete(recursive: true));

  Future<FormCatalogSyncResult> apply(String next, List<JsonObject> changes,
          {bool more = false}) =>
      catalog.syncOnce(DefinitionTransport(
          scope, (cursor) => formPage(cursor, next, changes, hasMore: more)));

  test('paged catalog and historical drafts survive reopening', () async {
    final v1 = demoDefinition('attendance', schema: {
      'required': ['attendance']
    });
    final v2 = demoDefinition('attendance', version: 2, schema: {
      'required': ['attendance', 'shift']
    });
    expect((await apply('c1', [publishDefinition(v1)], more: true)).hasMore,
        isTrue);
    final draft =
        await outbox.createDraft(formId: 'attendance', formVersion: 1);
    reopen();
    expect(await catalog.cursor(), 'c1');
    await apply('c2',
        [publishDefinition(v2), publishDefinition(demoDefinition('another'))]);
    reopen();
    expect((await catalog.listAvailable(limit: 1)).single.formId, 'another');
    expect((await catalog.listAvailable(afterFormId: 'another')).single.version,
        2);
    expect((await catalog.findVersion('attendance', 1))?.toJson(), v1.toJson());
    await expectLater(outbox.createDraft(formId: 'attendance', formVersion: 1),
        throwsStateError);
    final edited = await outbox.saveDraft(draft, {'attendance': 'present'});
    expect((await outbox.submitDraft(edited)).upload.formVersion, 1);
    final current = await outbox.createDraft(
        formId: 'attendance', formVersion: 2, data: {'attendance': 'present'});
    await expectLater(
        outbox.submitDraft(current), throwsA(isA<InvalidFormResponse>()));
    expect(await outbox.findDraft(current.operationId), isNotNull);
    final valid = await outbox
        .saveDraft(current, {'attendance': 'present', 'shift': 'morning'});
    expect((await outbox.submitDraft(valid)).upload.formVersion, 2);
  });

  test('page and cursor commit atomically and definitions remain immutable',
      () async {
    final first = demoDefinition('first');
    store.failBeforeCommit = true;
    await expectLater(apply('c1', [publishDefinition(first)]),
        throwsA(isA<FileSystemException>()));
    reopen();
    expect(await catalog.cursor(), isNull);
    expect(await catalog.listAvailable(), isEmpty);
    store.loseCommitConfirmation = true;
    await expectLater(apply('c1', [publishDefinition(first)]),
        throwsA(isA<FileSystemException>()));
    reopen();
    expect(await catalog.cursor(), 'c1');
    expect((await catalog.listAvailable()).single.toJson(), first.toJson());
    await expectLater(
        apply('c2', [
          publishDefinition(demoDefinition('second')),
          publishDefinition(demoDefinition('first', schema: {
            'required': ['different']
          }))
        ]),
        throwsFormatException);
    reopen();
    expect(await catalog.cursor(), 'c1');
    expect(await catalog.findVersion('second', 1), isNull);
    expect((await catalog.findVersion('first', 1))?.toJson(), first.toJson());
    await apply('c2', [publishDefinition(demoDefinition('first', version: 2))]);
    await expectLater(
        apply('c3', [publishDefinition(first)]), throwsFormatException);
    expect(await catalog.cursor(), 'c2');
  });

  test('late page cannot restore a form revoked by a newer committed cursor',
      () async {
    final form = demoDefinition('demo');
    await apply('c1', [publishDefinition(form)]);
    final started = Completer<void>();
    final response = Completer<FormChangePage>();
    final other = OfflineFormCatalog(
        persistence: DiskTestStore(scope, store.file, store.locks));
    final delayed = other.syncOnce(DefinitionTransport(scope, (cursor) {
      started.complete();
      return response.future;
    }));
    final rejected = expectLater(delayed, throwsStateError);
    await started.future;
    await apply('c2', [
      {'formId': 'demo', 'availability': 'revoked'}
    ]);
    response.complete(formPage('c1', 'old', [publishDefinition(form)]));
    await rejected;
    expect(await catalog.cursor(), 'c2');
    expect(await catalog.findVersion('demo', 1), isNull);
  });

  test(
      'archive permits existing records; deletion and revocation withhold pending data',
      () async {
    final form = demoDefinition('demo');
    await apply('c1', [publishDefinition(form)]);
    final draft = await outbox.createDraft(formId: 'demo', formVersion: 1);
    await apply('c2', [
      {'formId': 'demo', 'availability': 'archived'}
    ]);
    expect(await catalog.listAvailable(), isEmpty);
    expect(await catalog.findVersion('demo', 1), isNotNull);
    await expectLater(
        outbox.createDraft(formId: 'demo', formVersion: 1), throwsStateError);
    final queued = await outbox.submitDraft(draft);
    await apply('c3', [
      {'formId': 'demo', 'availability': 'deleted'}
    ]);
    expect(await outbox.nextPendingAttemptAt(), isNull);
    expect(await catalog.findVersion('demo', 1), isNull);
    await apply('c4', [publishDefinition(form)]);
    final unfinished = await outbox.createDraft(formId: 'demo', formVersion: 1);
    await apply('c5', [
      {'formId': 'demo', 'availability': 'revoked'}
    ]);
    reopen();
    final transport = Transport(
        scope, (_) => throw StateError('Revoked operations must not upload'));
    expect(
        (await SubmissionSyncCoordinator(outbox: outbox, transport: transport)
                .syncOnce())
            .status,
        SubmissionSyncStatus.idle);
    expect(transport.calls, 0);
    await expectLater(outbox.saveDraft(unfinished, {}), throwsStateError);
    await expectLater(outbox.submitDraft(unfinished), throwsStateError);
    expect(await outbox.findDraft(unfinished.operationId), isNotNull);
    expect((await outbox.findOperation(queued.upload.operationId))?.state,
        QueuedSubmissionState.pending);
    await apply('c6', [publishDefinition(form)]);
    expect(await outbox.nextPendingAttemptAt(), isNotNull);
    expect((await catalog.listAvailable()).single.version, 1);
  });

  test('wrong scope, wrong cursor and oversized page do not affect catalog',
      () async {
    final foreign = SyncScope(
        backendId: 'other',
        organizationId: scope.organizationId,
        principalId: scope.principalId,
        installationId: scope.installationId);
    var calls = 0;
    await expectLater(
        catalog.syncOnce(DefinitionTransport(foreign, (_) {
          calls++;
          return formPage(null, 'c1', []);
        })),
        throwsStateError);
    expect(calls, 0);
    await expectLater(
        catalog.syncOnce(
            DefinitionTransport(scope, (_) => formPage('wrong', 'c1', []))),
        throwsFormatException);
    await expectLater(
        catalog.syncOnce(
            DefinitionTransport(
                scope,
                (cursor) => formPage(cursor, 'c1', [
                      publishDefinition(demoDefinition('a')),
                      publishDefinition(demoDefinition('b'))
                    ])),
            limit: 1),
        throwsFormatException);
    expect(await catalog.cursor(), isNull);
  });

  test(
      'offline validation supports local refs, conditional requirements, tuples and formats',
      () {
    final form = demoDefinition('complex', schema: {
      r'$defs': {
        'code': {'type': 'string', 'pattern': r'^DEMO-[0-9]+$'}
      },
      'properties': {
        'id': {r'$ref': r'#/$defs/code'},
        'attendance': {
          'enum': ['present', 'absent']
        },
        'email': {'type': 'string', 'format': 'email'},
        'scores': {
          'type': 'array',
          'prefixItems': [
            {'type': 'integer'},
            {'type': 'boolean'}
          ],
          'items': false
        },
      },
      'required': ['id', 'attendance', 'scores'],
      'if': {
        'properties': {
          'attendance': {'const': 'absent'}
        }
      },
      'then': {
        'required': ['email']
      },
      'additionalProperties': false,
    });
    final validator = FormResponseValidator(form);
    expect(
        validator.validate({
          'id': 'DEMO-1',
          'attendance': 'present',
          'scores': [1, true]
        }),
        isEmpty);
    expect(
        validator.validate({
          'id': 'bad',
          'attendance': 'absent',
          'scores': [1, true, 2]
        }),
        isNotEmpty);
    expect(
        validator.validate({
          'id': 'DEMO-1',
          'attendance': 'absent',
          'scores': [1, true],
          'email': 'bad'
        }),
        isNotEmpty);
    expect(
        validator.validate({
          'id': 'DEMO-1',
          'attendance': 'absent',
          'scores': [1, true],
          'email': 'demo@example.org'
        }),
        isEmpty);
  });

  test(
      'all new enqueue routes enforce pinned schemas and retain rejected history',
      () async {
    final form = demoDefinition('demo-attendance', schema: {
      'properties': {
        'attendance': {
          'enum': ['present', 'absent']
        }
      },
      'required': ['attendance'],
    });
    await apply('c1', [publishDefinition(form)]);
    await expectLater(outbox.enqueue(upload(1, attendance: 'invalid')),
        throwsA(isA<InvalidFormResponse>()));
    expect(await outbox.findOperation(upload(1).operationId), isNull);
    final initial = upload(1);
    await outbox.enqueue(initial);
    final transport = Transport(scope,
        (batch) => reply([reject(batch.submissions.single, retryable: false)]));
    await SubmissionSyncCoordinator(outbox: outbox, transport: transport)
        .syncOnce();
    final invalid = upload(2, attendance: 'invalid');
    await expectLater(outbox.replaceFailed(initial.operationId, invalid),
        throwsA(isA<InvalidFormResponse>()));
    expect(
        (await outbox.findOperation(initial.operationId))?.isCurrent, isTrue);
    expect(await outbox.findOperation(invalid.operationId), isNull);
  });

  test('embedded schema resources resolve offline by their canonical ID', () {
    final form = demoDefinition('bundled', schema: {
      r'$id': 'https://example.invalid/root',
      r'$defs': {
        'code': {
          r'$id': 'https://example.invalid/code',
          'type': 'string',
          'minLength': 2
        },
      },
      'properties': {
        'code': {r'$ref': 'https://example.invalid/code'}
      },
    });
    final validator = FormResponseValidator(form);
    expect(validator.validate({'code': 'AB'}), isEmpty);
    expect(validator.validate({'code': 'A'}), isNotEmpty);
  });

  test('unresolved remote or broken local references fail closed', () async {
    final remote = demoDefinition('remote', schema: {
      'properties': {
        'code': {r'$ref': 'https://example.invalid/schema'}
      }
    });
    final broken = demoDefinition('broken', schema: {
      'properties': {
        'code': {r'$ref': '#/missing'}
      }
    });
    await apply('c1', [publishDefinition(remote), publishDefinition(broken)]);
    for (final id in ['remote', 'broken']) {
      await expectLater(outbox.createDraft(formId: id, formVersion: 1),
          throwsA(isA<UnsupportedFormSchema>()));
    }
    expect(await outbox.listDrafts(), isEmpty);
  });
}
