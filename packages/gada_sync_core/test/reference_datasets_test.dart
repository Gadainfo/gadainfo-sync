import 'dart:async';
import 'dart:io';

import 'package:gada_sync_core/gada_sync_core.dart';
import 'package:test/test.dart';

import 'support/disk_store.dart';

const roster = 'demo-roster';

JsonObject publish(int version, int count) => {
      'datasetId': roster,
      'availability': 'available',
      'manifest': {
        'datasetId': roster,
        'version': version,
        'title': 'Fictional roster',
        'itemCount': count
      }
    };
JsonObject item(String id, String label) => {'itemId': id, 'label': label};
DatasetChangePage feed(String? from, String next, List<JsonObject> changes) =>
    DatasetChangePage.fromJson({
      'type': 'dataset_changes',
      'protocolVersion': protocolVersion,
      'fromCursor': from,
      'nextCursor': next,
      'hasMore': false,
      'changes': changes
    });
DatasetItemPage rows(
        int version, String? from, String? next, List<JsonObject> items) =>
    DatasetItemPage.fromJson({
      'type': 'dataset_items',
      'protocolVersion': protocolVersion,
      'datasetId': roster,
      'version': version,
      'fromCursor': from,
      'nextCursor': next,
      'items': items
    });

final class DatasetTransport implements ReferenceDatasetTransport {
  @override
  final SyncScope scope;
  final FutureOr<DatasetChangePage> Function(String?)? metadata;
  final FutureOr<DatasetItemPage> Function(int, String?)? download;
  int calls = 0;
  DatasetTransport(this.scope, {this.metadata, this.download});
  @override
  Future<DatasetChangePage> downloadChanges(
      {required String? cursor,
      required int limit,
      required Duration timeout}) async {
    calls++;
    return await metadata!(cursor);
  }

  @override
  Future<DatasetItemPage> downloadItems(
      {required String datasetId,
      required int version,
      required String? cursor,
      required int limit,
      required Duration timeout}) async {
    calls++;
    return await download!(version, cursor);
  }
}

void main() {
  late Directory dir;
  late DiskTestStore store;
  late OfflineReferenceDatasets datasets;
  late OfflineFormCatalog forms;
  late PersistentSubmissionOutbox outbox;

  void reopen() {
    store = DiskTestStore(scope, File('${dir.path}/store.json'));
    datasets = OfflineReferenceDatasets(persistence: store);
    forms = OfflineFormCatalog(persistence: store);
    outbox = PersistentSubmissionOutbox(persistence: store);
  }

  setUp(() async {
    dir = await Directory.systemTemp.createTemp('gada-datasets-');
    reopen();
  });
  tearDown(() => dir.delete(recursive: true));

  Future<DatasetCatalogSyncResult> apply(
          String next, List<JsonObject> changes) =>
      datasets.syncChangesOnce(DatasetTransport(scope,
          metadata: (cursor) => feed(cursor, next, changes)));
  Future<CachedDatasetVersion> download(
          int version, String? next, List<JsonObject> items) =>
      datasets.syncVersionOnce(
          DatasetTransport(scope,
              download: (v, cursor) => rows(v, cursor, next, items)),
          roster,
          version);
  FormDefinition form(int version) =>
      demoDefinition('attendance', version: version, bindings: [
        {
          'path': '/employee',
          'datasetId': roster,
          'version': version,
          'selection': 'single'
        },
        {
          'path': '/team~1members',
          'datasetId': roster,
          'version': version,
          'selection': 'multiple'
        },
      ], schema: {
        'required': ['employee'],
        'properties': {
          'employee': {'type': 'string'},
          'team/members': {
            'type': 'array',
            'items': {'type': 'string'}
          }
        }
      });
  Future<void> publishForm(int version) async {
    await forms.syncOnce(DefinitionTransport(
        scope,
        (cursor) => formPage(
            cursor, 'form-$version', [publishDefinition(form(version))])));
  }

  test(
      'partial download resumes after restart, complete version exposes bounded search',
      () async {
    await apply('d1', [publish(1, 3)]);
    expect(
        (await download(1, 'page-2', [item('B', 'Beta')])).complete, isFalse);
    await expectLater(
        datasets.search(roster, 1), throwsA(isA<DatasetNotReady>()));
    reopen();
    expect(await datasets.cursor(), 'd1');
    final previous = (await datasets.findVersion(roster, 1))!;
    expect(previous.receivedCount, 1);
    expect(previous.cursor, 'page-2');
    final resumed = DatasetTransport(scope, download: (v, cursor) {
      expect(cursor, 'page-2');
      return rows(v, cursor, null, [item('A', 'Alpha'), item('C', 'Gamma')]);
    });
    expect(
        (await datasets.syncVersionOnce(resumed, roster, 1)).complete, isTrue);
    reopen();
    expect((await datasets.search(roster, 1, query: ' ALPHA ')).single.itemId,
        'A');
    expect((await datasets.search(roster, 1, query: 'b')).single.label, 'Beta');
    expect((await datasets.search(roster, 1, limit: 1)).single.itemId, 'A');
    expect(
        (await datasets.search(roster, 1, afterItemId: 'A'))
            .map((row) => row.itemId),
        ['B', 'C']);
    expect((await datasets.findItem(roster, 1, 'C'))?.label, 'Gamma');
    final noNetwork = DatasetTransport(scope);
    expect((await datasets.syncVersionOnce(noNetwork, roster, 1)).complete,
        isTrue);
    expect(noNetwork.calls, 0);
  });

  test('manifest and rows recover atomically after rollback or lost commit',
      () async {
    store.failBeforeCommit = true;
    await expectLater(
        apply('d1', [publish(1, 2)]), throwsA(isA<FileSystemException>()));
    reopen();
    expect(await datasets.cursor(), isNull);
    await apply('d1', [publish(1, 2)]);
    store.failBeforeCommit = true;
    await expectLater(download(1, 'page-2', [item('A', 'Alpha')]),
        throwsA(isA<FileSystemException>()));
    reopen();
    expect((await datasets.findVersion(roster, 1))?.receivedCount, 0);
    store.loseCommitConfirmation = true;
    await expectLater(download(1, 'page-2', [item('A', 'Alpha')]),
        throwsA(isA<FileSystemException>()));
    reopen();
    expect((await datasets.findVersion(roster, 1))?.receivedCount, 1);
    await expectLater(
        download(1, null, [item('A', 'Duplicate')]), throwsFormatException);
    await expectLater(
        download(1, 'page-3', [item('B', 'Beta')]), throwsFormatException);
    expect((await datasets.findVersion(roster, 1))?.cursor, 'page-2');
    await download(1, null, [item('B', 'Beta')]);
    expect((await datasets.search(roster, 1)).map((row) => row.label),
        ['Alpha', 'Beta']);
    await expectLater(apply('d2', [publish(1, 3)]), throwsFormatException);
    expect(await datasets.cursor(), 'd1');
  });

  test('form versions validate stable IDs and retain removed historical items',
      () async {
    await publishForm(1);
    final draft =
        await outbox.createDraft(formId: 'attendance', formVersion: 1, data: {
      'employee': 'A',
      'team/members': ['A', 'B']
    });
    await expectLater(
        outbox.submitDraft(draft), throwsA(isA<DatasetNotReady>()));
    expect(await outbox.findDraft(draft.operationId), isNotNull);
    await apply('d1', [publish(1, 2)]);
    await download(1, null, [item('A', 'Alpha'), item('B', 'Beta')]);
    await publishForm(2);
    await apply('d2', [publish(2, 1)]);
    await download(2, null, [item('B', 'Beta renamed')]);
    expect((await datasets.findItem(roster, 1, 'A'))?.label, 'Alpha');
    expect(await datasets.findItem(roster, 2, 'A'), isNull);
    expect((await outbox.submitDraft(draft)).upload.formVersion, 1);
    final invalid = await outbox.createDraft(
        formId: 'attendance', formVersion: 2, data: {'employee': 'A'});
    await expectLater(
        outbox.submitDraft(invalid), throwsA(isA<InvalidDatasetSelection>()));
    final duplicate = await outbox.saveDraft(invalid, {
      'employee': 'B',
      'team/members': ['B', 'B']
    });
    await expectLater(
        outbox.submitDraft(duplicate), throwsA(isA<InvalidDatasetSelection>()));
    final valid = await outbox.saveDraft(duplicate, {
      'employee': 'B',
      'team/members': ['B']
    });
    expect((await outbox.submitDraft(valid)).upload.data['employee'], 'B');
    final imported = SubmissionUpload.fromJson({
      ...upload(77).toJson(),
      'formId': 'attendance',
      'formVersion': 2,
      'data': {'employee': 'Beta renamed'}
    });
    await expectLater(
        outbox.enqueue(imported), throwsA(isA<InvalidDatasetSelection>()));
    expect(await outbox.findOperation(imported.operationId), isNull);
  });

  test(
      'revocation and deletion withhold data and uploads; explicit restore reuses complete version',
      () async {
    await publishForm(1);
    await apply('d1', [publish(1, 1)]);
    await download(1, null, [item('A', 'Alpha')]);
    final draft = await outbox.createDraft(
        formId: 'attendance', formVersion: 1, data: {'employee': 'A'});
    final queued = await outbox.submitDraft(draft);
    await apply('d2', [
      {'datasetId': roster, 'availability': 'archived'}
    ]);
    expect(await datasets.findItem(roster, 1, 'A'), isNotNull);
    await apply('d3', [
      {'datasetId': roster, 'availability': 'deleted'}
    ]);
    expect(await outbox.nextPendingAttemptAt(), isNull);
    await apply('d4', [
      {'datasetId': roster, 'availability': 'revoked'}
    ]);
    reopen();
    expect(await datasets.findVersion(roster, 1), isNull);
    expect((await outbox.readStatus()).blockedCount, 1);
    expect(
        (await outbox.findOperationStatus(queued.upload.operationId))
            ?.blockedBy,
        QueueBlockReason.datasetUnavailable);
    await expectLater(
        datasets.findItem(roster, 1, 'A'), throwsA(isA<DatasetNotReady>()));
    final transport = Transport(scope,
        (_) => throw StateError('Revoked dataset must block new reservation'));
    expect(
        (await SubmissionSyncCoordinator(outbox: outbox, transport: transport)
                .syncOnce())
            .status,
        SubmissionSyncStatus.idle);
    expect(transport.calls, 0);
    expect((await outbox.findOperation(queued.upload.operationId))?.state,
        QueuedSubmissionState.pending);
    await apply('d5', [publish(1, 1)]);
    expect(await outbox.nextPendingAttemptAt(), isNotNull);
    expect((await datasets.search(roster, 1)).single.itemId, 'A');
  });

  test('in-flight row page cannot commit after revocation', () async {
    await apply('d1', [publish(1, 2)]);
    final started = Completer<void>();
    final response = Completer<DatasetItemPage>();
    final other = OfflineReferenceDatasets(
        persistence: DiskTestStore(scope, store.file, store.locks));
    final pending = other.syncVersionOnce(
        DatasetTransport(scope, download: (v, cursor) {
          started.complete();
          return response.future;
        }),
        roster,
        1);
    final rejected = expectLater(pending, throwsA(isA<DatasetNotReady>()));
    await started.future;
    await apply('d2', [
      {'datasetId': roster, 'availability': 'revoked'}
    ]);
    response.complete(rows(1, null, 'page-2', [item('A', 'Alpha')]));
    await rejected;
    await apply('d3', [publish(1, 2)]);
    expect((await datasets.findVersion(roster, 1))?.receivedCount, 0);
  });

  test('a second download cannot overwrite a committed dataset page', () async {
    await apply('d1', [publish(1, 2)]);
    final started = Completer<void>();
    final response = Completer<DatasetItemPage>();
    final other = OfflineReferenceDatasets(
        persistence: DiskTestStore(scope, store.file, store.locks));
    final competing = other.syncVersionOnce(
        DatasetTransport(scope, download: (v, cursor) {
          started.complete();
          return response.future;
        }),
        roster,
        1);
    final rejected = expectLater(competing, throwsStateError);
    await started.future;
    await download(1, 'page-2', [item('A', 'Alpha')]);
    response.complete(rows(1, null, 'older-page', [item('B', 'Beta')]));
    await rejected;
    reopen();
    expect((await datasets.findVersion(roster, 1))?.cursor, 'page-2');
    await download(1, null, [item('B', 'Beta')]);
    expect((await datasets.search(roster, 1)).map((row) => row.itemId),
        ['A', 'B']);
  });

  test(
      'empty dataset is complete; foreign transport and malformed page are refused',
      () async {
    await apply('d1', [publish(1, 0), publish(2, 1)]);
    expect(await datasets.search(roster, 1), isEmpty);
    final foreign = SyncScope(
        backendId: 'other',
        organizationId: scope.organizationId,
        principalId: scope.principalId,
        installationId: scope.installationId);
    final wrong = DatasetTransport(foreign);
    await expectLater(
        datasets.syncVersionOnce(wrong, roster, 2), throwsStateError);
    expect(wrong.calls, 0);
    final mismatched = DatasetTransport(scope,
        download: (_, cursor) => rows(1, cursor, null, []));
    await expectLater(
        datasets.syncVersionOnce(mismatched, roster, 2), throwsFormatException);
    expect((await datasets.findVersion(roster, 2))?.receivedCount, 0);
  });
}
