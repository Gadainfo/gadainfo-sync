import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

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
  final changes = StreamController<void>.broadcast();
}

/// Disk-backed conformance test adapter, restricted to disposable fictional
/// fixtures. It reloads the file for every transaction and replaces it only
/// on successful writes. This is not the encrypted Flutter storage adapter.
final class DiskTestStore implements SubmissionQueuePersistence {
  @override
  final SyncScope scope;
  final File file;
  final DiskLocks locks;
  @override
  Stream<void> get changes => locks.changes.stream;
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
        final datasets = <(String, int), CachedDatasetVersion>{};
        final datasetItems = <(String, int, String), DatasetItem>{};
        final datasetAvailability = <String, DatasetAvailability>{};
        String? datasetCursor;
        DateTime? lastAcceptedAt;
        final commands = <String, CommandLedgerEntry>{};
        final attachments = <String, AttachmentRecord>{};
        final attachmentChunks = <(String, int), Uint8List>{};

        if (await file.exists()) {
          final json = jsonDecode(await file.readAsString()) as JsonObject;
          if (jsonEncode(json['scope']) != jsonEncode(_scopeJson)) {
            throw StateError('Wrong scope');
          }
          for (final raw in json['entries'] as List<Object?>) {
            final entry = QueuedSubmission.fromJson(raw as JsonObject);
            data[entry.operationId] = entry;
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
          for (final raw in (json['datasets'] ?? []) as List<Object?>) {
            final cached = CachedDatasetVersion.fromJson(raw as JsonObject);
            datasets[(cached.manifest.datasetId, cached.manifest.version)] =
                cached;
          }
          for (final raw in (json['datasetItems'] ?? []) as List<Object?>) {
            final item = raw as JsonObject;
            final row = DatasetItem.fromJson(item['item']);
            final key = (
              item['datasetId'] as String,
              item['version'] as int,
              row.itemId
            );
            if (datasetItems.containsKey(key)) {
              throw StateError('Duplicate dataset row');
            }
            datasetItems[key] = row;
          }
          for (final entry in ((json['datasetAvailability'] ??
                  <String, Object?>{}) as JsonObject)
              .entries) {
            datasetAvailability[entry.key] =
                DatasetAvailability.values.byName(entry.value as String);
          }
          datasetCursor = json['datasetCursor'] as String?;
          for (final raw in (json['commands'] ?? []) as List<Object?>) {
            final entry = CommandLedgerEntry.fromJson(raw as JsonObject);
            if (commands.containsKey(entry.commandId)) {
              throw StateError('Duplicate command');
            }
            commands[entry.commandId] = entry;
          }
          for (final raw in (json['attachments'] ?? []) as List<Object?>) {
            final record = AttachmentRecord.fromJson(raw as JsonObject);
            attachments[record.attachmentId] = record;
          }
          for (final raw in (json['attachmentChunks'] ?? []) as List<Object?>) {
            final row = raw as JsonObject;
            attachmentChunks[(
              row['attachmentId'] as String,
              row['offset'] as int
            )] = base64Decode(row['bytes'] as String);
          }
          final acceptedAt = json['lastAcceptedAt'] as String?;
          lastAcceptedAt =
              acceptedAt == null ? null : DateTime.parse(acceptedAt);
        }
        final tx = DiskTransaction(
            data,
            drafts,
            forms,
            availability,
            cursor,
            datasets,
            datasetItems,
            datasetAvailability,
            datasetCursor,
            lastAcceptedAt,
            commands,
            attachments,
            attachmentChunks);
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
                'formCursor': tx.formCursor,
                'datasets':
                    datasets.values.map((cached) => cached.toJson()).toList(),
                'datasetItems': datasetItems.entries
                    .map((entry) => {
                          'datasetId': entry.key.$1,
                          'version': entry.key.$2,
                          'item': entry.value.toJson()
                        })
                    .toList(),
                'datasetAvailability': datasetAvailability
                    .map((id, value) => MapEntry(id, value.name)),
                'datasetCursor': tx.datasetCursor,
                'lastAcceptedAt': tx.lastAcceptedAt?.toIso8601String(),
                'commands':
                    commands.values.map((entry) => entry.toJson()).toList(),
                'attachments': attachments.values
                    .map((record) => record.toJson())
                    .toList(),
                'attachmentChunks': attachmentChunks.entries
                    .map((entry) => {
                          'attachmentId': entry.key.$1,
                          'offset': entry.key.$2,
                          'bytes': base64Encode(entry.value)
                        })
                    .toList()
              }),
              flush: true);
          if (failBeforeCommit) {
            failBeforeCommit = false;
            await temp.delete();
            throw const FileSystemException('Simulated transaction rollback');
          }
          await temp.rename(file.path);
          locks.changes.add(null);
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
  final Map<(String, int), CachedDatasetVersion> datasets;
  final Map<(String, int, String), DatasetItem> datasetItems;
  final Map<String, DatasetAvailability> datasetAvailability;
  String? datasetCursor;
  DateTime? lastAcceptedAt;
  final Map<String, CommandLedgerEntry> commands;
  final Map<String, AttachmentRecord> attachments;
  final Map<(String, int), Uint8List> attachmentChunks;
  bool dirty = false;
  DiskTransaction(
      this.entries,
      this.drafts,
      this.forms,
      this.availability,
      this.formCursor,
      this.datasets,
      this.datasetItems,
      this.datasetAvailability,
      this.datasetCursor,
      this.lastAcceptedAt,
      this.commands,
      this.attachments,
      this.attachmentChunks);

  @override
  Future<String?> readDatasetCursor() async => datasetCursor;

  @override
  Future<void> writeDatasetCursor(String cursor) async {
    datasetCursor = cursor;
    dirty = true;
  }

  @override
  Future<DatasetAvailability?> findDatasetAvailability(
          String datasetId) async =>
      datasetAvailability[datasetId];

  @override
  Future<void> putDatasetAvailability(
      String datasetId, DatasetAvailability status) async {
    datasetAvailability[datasetId] = status;
    dirty = true;
  }

  @override
  Future<CachedDatasetVersion?> findDatasetVersion(
          String datasetId, int version) async =>
      datasets[(datasetId, version)];

  @override
  Future<void> putDatasetVersion(CachedDatasetVersion version) async {
    datasets[(version.manifest.datasetId, version.manifest.version)] = version;
    dirty = true;
  }

  @override
  Future<List<CachedDatasetVersion>> readRequiredIncompleteVersions(
      int limit) async {
    final needed = <(String, int)>{};
    for (final form in forms.values) {
      final state = availability[form.formId];
      if (state != FormAvailability.available &&
          state != FormAvailability.archived) {
        continue;
      }
      final latest = state == FormAvailability.available &&
          (await findLatestFormDefinition(form.formId))?.version ==
              form.version;
      final pinned = drafts.values.any((draft) =>
              draft.formId == form.formId &&
              draft.formVersion == form.version) ||
          entries.values.any((entry) =>
              entry.isCurrent &&
              entry.state != QueuedSubmissionState.accepted &&
              entry.formId == form.formId &&
              entry.formVersion == form.version);
      if (latest || pinned) {
        needed.addAll(form.datasetBindings
            .map((binding) => (binding.datasetId, binding.version)));
      }
    }
    final versions = datasets.values
        .where((version) =>
            !version.complete &&
            needed.contains(
                (version.manifest.datasetId, version.manifest.version)) &&
            (datasetAvailability[version.manifest.datasetId] ==
                    DatasetAvailability.available ||
                datasetAvailability[version.manifest.datasetId] ==
                    DatasetAvailability.archived))
        .toList()
      ..sort((a, b) {
        final id = a.manifest.datasetId.compareTo(b.manifest.datasetId);
        return id != 0 ? id : a.manifest.version.compareTo(b.manifest.version);
      });
    return versions.take(limit).toList();
  }

  @override
  Future<DatasetItem?> findDatasetItem(
          String datasetId, int version, String itemId) async =>
      datasetItems[(datasetId, version, itemId)];

  @override
  Future<void> insertDatasetItem(
      String datasetId, int version, DatasetItem item) async {
    final key = (datasetId, version, item.itemId);
    if (datasetItems.containsKey(key)) throw StateError('Duplicate item');
    datasetItems[key] = item;
    dirty = true;
  }

  @override
  Future<List<DatasetItem>> searchDatasetItems(String datasetId, int version,
      {required String query, required int limit, String? afterItemId}) async {
    final matches = datasetItems.entries
        .where((entry) {
          final item = entry.value;
          return entry.key.$1 == datasetId &&
              entry.key.$2 == version &&
              (afterItemId == null || item.itemId.compareTo(afterItemId) > 0) &&
              (item.label.toLowerCase().contains(query) ||
                  item.itemId.toLowerCase().contains(query));
        })
        .map((entry) => entry.value)
        .toList()
      ..sort((a, b) => a.itemId.compareTo(b.itemId));
    return matches.take(limit).toList();
  }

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
    final status = availability[entry.formId];
    final form = forms[(entry.formId, entry.formVersion)];
    return (status == FormAvailability.available ||
            status == FormAvailability.archived) &&
        form != null &&
        form.datasetBindings.every((binding) {
          final availability = datasetAvailability[binding.datasetId];
          return (availability == DatasetAvailability.available ||
                  availability == DatasetAvailability.archived) &&
              datasets[(binding.datasetId, binding.version)]?.complete == true;
        });
  }

  bool _eligible(QueuedSubmission entry) =>
      _formEligible(entry) &&
      entry.attachmentIds.every((id) => attachments[id]?.accepted == true);

  @override
  Future<AttachmentRecord?> findAttachment(String attachmentId) async =>
      attachments[attachmentId];
  @override
  Future<void> putAttachment(AttachmentRecord record) async {
    attachments[record.attachmentId] = record;
    dirty = true;
  }

  @override
  Future<void> insertAttachmentChunk(
      String attachmentId, int offset, Uint8List bytes) async {
    final key = (attachmentId, offset);
    if (attachmentChunks.containsKey(key)) {
      throw StateError('Duplicate attachment chunk');
    }
    attachmentChunks[key] = Uint8List.fromList(bytes);
    dirty = true;
  }

  @override
  Future<Uint8List?> readAttachmentChunk(
      String attachmentId, int offset) async {
    final bytes = attachmentChunks[(attachmentId, offset)];
    return bytes == null ? null : Uint8List.fromList(bytes);
  }

  @override
  Future<void> deleteAttachmentChunks(String attachmentId) async {
    attachmentChunks.removeWhere((key, _) => key.$1 == attachmentId);
    dirty = true;
  }

  @override
  Future<void> deleteAttachment(String attachmentId) async {
    if (await hasAttachmentReference(attachmentId)) {
      throw StateError('Attachment still referenced');
    }
    attachments.remove(attachmentId);
    dirty = true;
  }

  @override
  Future<bool> hasAttachmentReference(String attachmentId,
          {bool retainedOnly = false}) async =>
      drafts.values
          .any((draft) => draft.attachmentIds.contains(attachmentId)) ||
      entries.values.any((entry) =>
          (!retainedOnly || !entry.payloadPurged) &&
          entry.attachmentIds.contains(attachmentId));
  bool _attachmentEligible(String attachmentId) => entries.values.any((entry) =>
      entry.isCurrent &&
      entry.state == QueuedSubmissionState.pending &&
      _formEligible(entry) &&
      entry.attachmentIds.contains(attachmentId));
  @override
  Future<bool> isAttachmentUploadEligible(String attachmentId) async =>
      _attachmentEligible(attachmentId);
  @override
  Future<List<AttachmentRecord>> readReadyAttachments(
      DateTime now, int limit) async {
    final rows = attachments.values
        .where((record) =>
            !record.terminal &&
            _attachmentEligible(record.attachmentId) &&
            !record.nextAttemptAt!.isAfter(now))
        .toList()
      ..sort((a, b) {
        final due = a.nextAttemptAt!.compareTo(b.nextAttemptAt!);
        return due == 0 ? a.attachmentId.compareTo(b.attachmentId) : due;
      });
    return rows.take(limit).toList();
  }

  @override
  Future<DateTime?> nextAttachmentAttemptAt() async {
    final dates = attachments.values
        .where((record) =>
            !record.terminal && _attachmentEligible(record.attachmentId))
        .map((record) => record.nextAttemptAt!)
        .toList()
      ..sort();
    return dates.isEmpty ? null : dates.first;
  }

  @override
  Future<List<AttachmentRecord>> readAttachments(String clientId, int limit,
      {String? afterAttachmentId}) async {
    final rows = attachments.values
        .where((record) =>
            record.manifest.clientId == clientId &&
            (afterAttachmentId == null ||
                record.attachmentId.compareTo(afterAttachmentId) > 0))
        .toList()
      ..sort((a, b) => a.attachmentId.compareTo(b.attachmentId));
    return rows.take(limit).toList();
  }

  @override
  Future<void> deleteUnsentOperation(String operationId) async {
    final entry = entries[operationId];
    if (entry == null ||
        !entry.isCurrent ||
        entry.state != QueuedSubmissionState.pending ||
        entry.attempts != 0) {
      throw StateError('Operation may have reached server');
    }
    entries.remove(operationId);
    dirty = true;
  }

  @override
  Future<CommandLedgerEntry?> findCommand(String commandId) async =>
      commands[commandId];

  @override
  Future<void> putCommand(CommandLedgerEntry entry) async {
    commands[entry.commandId] = entry;
    dirty = true;
  }

  @override
  Future<List<CommandLedgerEntry>> readCommands(int limit,
      {String? afterCommandId, CommandReceiptStatus? status}) async {
    final result = commands.values
        .where((entry) =>
            (afterCommandId == null ||
                entry.commandId.compareTo(afterCommandId) > 0) &&
            (status == null || entry.receipt.status == status))
        .toList()
      ..sort((a, b) => a.commandId.compareTo(b.commandId));
    return result.take(limit).toList();
  }

  @override
  Future<List<CommandLedgerEntry>> readPendingCommandReceipts(int limit) async {
    final pending = commands.values
        .where((entry) => entry.pendingAcknowledgement)
        .toList()
      ..sort((a, b) => a.commandId.compareTo(b.commandId));
    return pending.take(limit).toList();
  }

  @override
  Future<SubmissionQueueStatus> readQueueStatus(DateTime now) async {
    var ready = 0;
    var retry = 0;
    var blocked = 0;
    var accepted = 0;
    var failed = 0;
    DateTime? nextAttemptAt;
    DateTime? nextRetryAt;
    for (final entry in entries.values.where((entry) => entry.isCurrent)) {
      switch (entry.state) {
        case QueuedSubmissionState.accepted:
          accepted++;
        case QueuedSubmissionState.failed:
          failed++;
        case QueuedSubmissionState.pending:
          if (!_eligible(entry)) {
            blocked++;
            continue;
          }
          final next = entry.nextAttemptAt!;
          if (nextAttemptAt == null || next.isBefore(nextAttemptAt)) {
            nextAttemptAt = next;
          }
          if (next.isAfter(now)) {
            retry++;
            if (nextRetryAt == null || next.isBefore(nextRetryAt)) {
              nextRetryAt = next;
            }
          } else {
            ready++;
          }
      }
    }
    return SubmissionQueueStatus(
        observedAt: now,
        draftCount: drafts.length,
        reviewDraftCount:
            drafts.values.where((draft) => draft.review != null).length,
        pendingCommandAcknowledgementCount: commands.values
            .where((entry) => entry.pendingAcknowledgement)
            .length,
        deferredCommandCount: commands.values
            .where((entry) =>
                entry.receipt.status == CommandReceiptStatus.deferred)
            .length,
        readyCount: ready,
        retryScheduledCount: retry,
        blockedCount: blocked,
        acceptedCount: accepted,
        failedCount: failed,
        nextAttemptAt: nextAttemptAt,
        nextRetryAt: nextRetryAt,
        lastAcceptedAt: lastAcceptedAt);
  }

  @override
  Future<void> writeLastAcceptedAt(DateTime at) async {
    lastAcceptedAt = at;
    dirty = true;
  }

  @override
  Future<List<QueuedSubmission>> readCurrentOperations(int limit,
      {QueuedSubmissionState? state, String? afterOperationId}) async {
    final result = entries.values
        .where((entry) =>
            entry.isCurrent &&
            (state == null || entry.state == state) &&
            (afterOperationId == null ||
                entry.operationId.compareTo(afterOperationId) > 0))
        .toList()
      ..sort((a, b) => a.operationId.compareTo(b.operationId));
    return result.take(limit).toList();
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
        .where((entry) => entry.isCurrent && entry.clientId == clientId)
        .toList();
    if (current.length > 1) throw StateError('Duplicate current operation');
    return current.isEmpty ? null : current.single;
  }

  @override
  Future<List<QueuedSubmission>> readReady(DateTime now, int limit) async {
    final ready = entries.values
        .where((entry) => entry.isReady(now) && _eligible(entry))
        .toList();
    ready.sort((a, b) {
      final due = a.nextAttemptAt!.compareTo(b.nextAttemptAt!);
      if (due != 0) return due;
      final time = a.enqueuedAt.compareTo(b.enqueuedAt);
      return time != 0 ? time : a.operationId.compareTo(b.operationId);
    });
    return ready.take(limit).toList();
  }

  @override
  Future<DateTime?> nextPendingAttemptAt() async {
    final dates = entries.values
        .where((entry) =>
            entry.isCurrent &&
            entry.state == QueuedSubmissionState.pending &&
            _eligible(entry))
        .map((entry) => entry.nextAttemptAt!)
        .toList()
      ..sort();
    return dates.isEmpty ? null : dates.first;
  }

  @override
  Future<void> put(QueuedSubmission entry) async {
    if (entry.isCurrent) {
      final current = await findCurrent(entry.clientId);
      if (current != null && current.operationId != entry.operationId) {
        throw StateError('A current record already exists');
      }
    }
    entries[entry.operationId] = entry;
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
        {int version = 1,
        JsonObject schema = const {},
        List<JsonObject> bindings = const [],
        bool purgeAfterAcknowledgement = false}) =>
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
      'retention': purgeAfterAcknowledgement ? 'purge_after_ack' : 'retain',
      if (bindings.isNotEmpty) 'datasetBindings': bindings,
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
