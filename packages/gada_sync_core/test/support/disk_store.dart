import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:gada_sync_core/gada_sync_core.dart';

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
        final drafts = <String, SubmissionDraft>{};
        final forms = <(String, int), FormDefinition>{};
        final availability = <String, FormAvailability>{};
        String? cursor;

        if (await file.exists()) {
          final json = jsonDecode(await file.readAsString()) as JsonObject;
          if (jsonEncode(json['scope']) != jsonEncode(_scopeJson)) {
            throw StateError('Wrong scope');
          }
          for (final raw in json['entries'] as List<Object?>) {
            final entry = QueuedSubmission.fromJson(raw as JsonObject);
            data[entry.upload.operationId] = entry;
          }
          for (final raw in (json['drafts'] ?? []) as List<Object?>) {
            final draft = SubmissionDraft.fromJson(raw as JsonObject);
            if (drafts.containsKey(draft.operationId) ||
                drafts.values
                    .any((other) => other.clientId == draft.clientId)) {
              throw StateError('Duplicate draft');
            }
            drafts[draft.operationId] = draft;
          }
          for (final raw in (json['forms'] ?? []) as List<Object?>) {
            final definition = FormDefinition.fromJson(raw);
            forms[(definition.formId, definition.version)] = definition;
          }
          for (final entry
              in ((json['availability'] ?? <String, Object?>{}) as JsonObject)
                  .entries) {
            availability[entry.key] =
                FormAvailability.values.byName(entry.value as String);
          }
          cursor = json['formCursor'] as String?;
        }
        final tx = DiskTransaction(data, drafts, forms, availability, cursor);
        final result = await action(tx);
        if (tx.dirty) {
          final temp = File('${file.path}.tmp');
          await temp.writeAsString(
              jsonEncode({
                'scope': _scopeJson,
                'entries': data.values.map((entry) => entry.toJson()).toList(),
                'drafts': drafts.values.map((draft) => draft.toJson()).toList(),
                'forms': forms.values.map((form) => form.toJson()).toList(),
                'availability':
                    availability.map((id, value) => MapEntry(id, value.name)),
                'formCursor': tx.formCursor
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
  final Map<String, SubmissionDraft> drafts;
  final Map<(String, int), FormDefinition> forms;
  final Map<String, FormAvailability> availability;
  String? formCursor;
  bool dirty = false;
  DiskTransaction(this.entries, this.drafts, this.forms, this.availability,
      this.formCursor);

  @override
  Future<String?> readFormCursor() async => formCursor;

  @override
  Future<void> writeFormCursor(String cursor) async {
    formCursor = cursor;
    dirty = true;
  }

  @override
  Future<FormAvailability?> findFormAvailability(String formId) async =>
      availability[formId];

  @override
  Future<void> putFormAvailability(
      String formId, FormAvailability status) async {
    availability[formId] = status;
    dirty = true;
  }

  @override
  Future<FormDefinition?> findFormDefinition(
          String formId, int version) async =>
      forms[(formId, version)];

  @override
  Future<FormDefinition?> findLatestFormDefinition(String formId) async {
    final versions = forms.values
        .where((form) => form.formId == formId)
        .toList()
      ..sort((a, b) => b.version.compareTo(a.version));
    return versions.isEmpty ? null : versions.first;
  }

  @override
  Future<void> putFormDefinition(FormDefinition definition) async {
    final key = (definition.formId, definition.version);
    if (forms.containsKey(key)) throw StateError('Form version already exists');
    forms[key] = definition;
    dirty = true;
  }

  @override
  Future<List<FormDefinition>> readAvailableForms(int limit,
      {String? afterFormId}) async {
    final ids = availability.keys
        .where((id) =>
            availability[id] == FormAvailability.available &&
            (afterFormId == null || id.compareTo(afterFormId) > 0))
        .toList()
      ..sort();
    return [
      for (final id in ids.take(limit)) (await findLatestFormDefinition(id))!
    ];
  }

  bool _formEligible(QueuedSubmission entry) {
    final status = availability[entry.upload.formId];
    return (status == FormAvailability.available ||
            status == FormAvailability.archived) &&
        forms.containsKey((entry.upload.formId, entry.upload.formVersion));
  }

  @override
  Future<SubmissionDraft?> findDraft(String operationId) async =>
      drafts[operationId];

  @override
  Future<SubmissionDraft?> findDraftForClient(String clientId) async {
    final matches = drafts.values.where((draft) => draft.clientId == clientId);
    return matches.isEmpty ? null : matches.single;
  }

  @override
  Future<List<SubmissionDraft>> readDrafts(int limit,
      {String? afterOperationId, String? formId}) async {
    final sorted = drafts.values
        .where((draft) =>
            (formId == null || draft.formId == formId) &&
            (afterOperationId == null ||
                draft.operationId.compareTo(afterOperationId) > 0))
        .toList()
      ..sort((a, b) => a.operationId.compareTo(b.operationId));
    return sorted.take(limit).toList();
  }

  @override
  Future<void> putDraft(SubmissionDraft draft) async {
    final current = await findDraftForClient(draft.clientId);
    if (current != null && current.operationId != draft.operationId) {
      throw StateError('A draft already exists');
    }
    if (entries.containsKey(draft.operationId)) {
      throw StateError('Operation already queued');
    }
    drafts[draft.operationId] = draft;
    dirty = true;
  }

  @override
  Future<void> deleteDraft(String operationId) async {
    drafts.remove(operationId);
    dirty = true;
  }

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
    final ready = entries.values
        .where((entry) => entry.isReady(now) && _formEligible(entry))
        .toList();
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
            entry.isCurrent &&
            entry.state == QueuedSubmissionState.pending &&
            _formEligible(entry))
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

FormDefinition demoDefinition(String id,
        {int version = 1, JsonObject schema = const {}}) =>
    FormDefinition.fromJson({
      'type': 'form_definition',
      'protocolVersion': protocolVersion,
      'formId': id,
      'version': version,
      'title': 'Fictional form $id',
      'dataSchema': {
        r'$schema': jsonSchemaDialect,
        'type': 'object',
        ...schema
      },
      'retention': 'retain'
    });

JsonObject publishDefinition(FormDefinition definition) => {
      'formId': definition.formId,
      'availability': 'available',
      'definition': definition.toJson()
    };

final class DefinitionTransport implements FormDefinitionTransport {
  @override
  final SyncScope scope;
  final FutureOr<FormChangePage> Function(String? cursor) respond;
  DefinitionTransport(this.scope, this.respond);
  @override
  Future<FormChangePage> downloadChanges(
          {required String? cursor,
          required int limit,
          required Duration timeout}) async =>
      await respond(cursor);
}

FormChangePage formPage(String? from, String next, List<JsonObject> changes,
        {bool hasMore = false}) =>
    FormChangePage.fromJson({
      'type': 'form_changes',
      'protocolVersion': protocolVersion,
      'fromCursor': from,
      'nextCursor': next,
      'hasMore': hasMore,
      'changes': changes,
    });
