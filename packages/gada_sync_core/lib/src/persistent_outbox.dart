import 'dart:async';
import 'dart:math';
import 'dart:typed_data';
import 'package:crypto/crypto.dart';

import 'protocol.dart';
import 'json_equality.dart';
import 'form_validation.dart';
import 'dataset_store.dart';
import 'submission_sync.dart';
import 'queue_status.dart';
import 'command_store.dart';

export 'queue_status.dart';
export 'command_store.dart'
    show CommandLedgerEntry, CommandTransaction, CommandOutcomeStatus;

part 'command_sync.dart';
part 'attachment_sync.dart';

/// Bounded exponential backoff. Jitter spreads concurrent devices' requests.
/// A server retry hint may exceed the local maximum delay.
final class SubmissionRetryPolicy {
  final Duration baseDelay;
  final Duration maximumDelay;
  final double jitter;
  final Random _random;

  SubmissionRetryPolicy({
    this.baseDelay = const Duration(seconds: 5),
    this.maximumDelay = const Duration(minutes: 5),
    this.jitter = 0.2,
    Random? random,
  }) : _random = random ?? Random() {
    if (baseDelay <= Duration.zero || maximumDelay < baseDelay) {
      throw ArgumentError('Retry delays must be positive and ordered');
    }
    if (!jitter.isFinite || jitter < 0 || jitter > 1) {
      throw ArgumentError.value(jitter, 'jitter', 'Must be between 0 and 1');
    }
  }

  Duration delayForAttempt(int attempt, {Duration? retryAfter}) {
    if (attempt < 1) throw ArgumentError.value(attempt, 'attempt');
    if (retryAfter?.isNegative ?? false) {
      throw ArgumentError.value(retryAfter, 'retryAfter');
    }
    final cap = maximumDelay.inMicroseconds;
    var delay = baseDelay.inMicroseconds;
    for (var i = 1; i < attempt && delay < cap; i++) {
      delay = delay > cap ~/ 2 ? cap : delay * 2;
    }
    final jittered = jitter == 0
        ? delay
        : max(1, (delay * (1 - jitter * _random.nextDouble())).round());
    return Duration(
        microseconds: max(jittered, retryAfter?.inMicroseconds ?? 0));
  }
}

/// Serializable local state for one immutable submission operation. Historical
/// entries retain their receipts when a correction or replacement is queued.
final class QueuedSubmission {
  final SubmissionUpload _storedUpload;
  final bool payloadPurged;
  final DateTime enqueuedAt;
  final QueuedSubmissionState state;
  final bool isCurrent;
  final int attempts;
  final DateTime? nextAttemptAt;
  final SubmissionReceipt? receipt;
  final QueueAttemptOutcome? lastOutcome;
  final UploadFailureKind? transportFailure;

  QueuedSubmission._(
      {required SubmissionUpload upload,
      this.payloadPurged = false,
      required this.enqueuedAt,
      required this.state,
      required this.isCurrent,
      required this.attempts,
      this.nextAttemptAt,
      this.receipt,
      this.lastOutcome,
      this.transportFailure})
      : _storedUpload = upload;

  /// Retained payload, if local retention has not removed it. The original
  /// operation identity and verified receipt remain available after purge.
  SubmissionUpload? get retainedUpload => payloadPurged ? null : _storedUpload;
  SubmissionUpload get upload =>
      retainedUpload ??
      (throw StateError('Accepted submission payload was purged'));
  String get operationId => _storedUpload.operationId;
  String get clientId => _storedUpload.clientId;
  String get formId => _storedUpload.formId;
  int get formVersion => _storedUpload.formVersion;
  String get collectedAt => _storedUpload.collectedAt;
  Correction? get correction => _storedUpload.correction;
  List<String> get attachmentIds => _storedUpload.attachmentIds;

  factory QueuedSubmission.pending(SubmissionUpload upload, DateTime now) =>
      QueuedSubmission._(
          upload: upload,
          enqueuedAt: now.toUtc(),
          state: QueuedSubmissionState.pending,
          isCurrent: true,
          attempts: 0,
          nextAttemptAt: now.toUtc());

  /// This storage format is separate from the public synchronization protocol.
  /// Reject unsupported or inconsistent persisted state rather than requeueing
  /// a record that may already have been accepted.
  factory QueuedSubmission.fromJson(JsonObject json) {
    final purged = json['formatVersion'] == 2;
    final fields = {
      'formatVersion',
      purged ? 'identity' : 'upload',
      'enqueuedAt',
      'state',
      'isCurrent',
      'attempts',
      'nextAttemptAt',
      'receipt',
      'lastOutcome',
      'transportFailure'
    };
    if ((!purged && json['formatVersion'] != 1) ||
        json.length != fields.length ||
        !json.keys.toSet().containsAll(fields)) {
      throw const FormatException('Unsupported queue format');
    }
    final identity = json['identity'];
    if (purged && (identity is! JsonObject || identity.containsKey('data'))) {
      throw const FormatException('Invalid purged operation identity');
    }
    final upload = SubmissionUpload.fromJson(purged
        ? {...identity as JsonObject, 'data': <String, Object?>{}}
        : json['upload']);
    final state = _enumValue(QueuedSubmissionState.values, json['state']);
    final attempts = json['attempts'];
    final current = json['isCurrent'];
    final next =
        json['nextAttemptAt'] == null ? null : _date(json['nextAttemptAt']);
    final receipt = json['receipt'] == null
        ? null
        : SubmissionReceipt.fromJson(json['receipt']);
    final outcome = json['lastOutcome'] == null
        ? null
        : _enumValue(QueueAttemptOutcome.values, json['lastOutcome']);
    final failure = json['transportFailure'] == null
        ? null
        : _enumValue(UploadFailureKind.values, json['transportFailure']);
    if (attempts is! int ||
        attempts < 0 ||
        current is! bool ||
        (state == QueuedSubmissionState.pending) != (next != null) ||
        (!current && state == QueuedSubmissionState.pending) ||
        (purged && state != QueuedSubmissionState.accepted) ||
        (outcome == QueueAttemptOutcome.transportFailed) != (failure != null)) {
      throw const FormatException('Invalid queue state');
    }
    if (receipt != null) {
      // Reuse the wire-level correlation and revision checks on stored receipts.
      SubmissionReceipts.fromJson({
        'type': 'submission_receipts',
        'protocolVersion': protocolVersion,
        'results': [receipt.toJson()]
      }).reconcile(SubmissionBatch.fromSubmissions([upload]));
    }
    if ((state == QueuedSubmissionState.accepted &&
            (receipt == null ||
                receipt.status == SubmissionReceiptStatus.rejected)) ||
        (state == QueuedSubmissionState.failed &&
            (receipt?.status != SubmissionReceiptStatus.rejected ||
                receipt?.error?.retryable != false)) ||
        (state == QueuedSubmissionState.pending &&
            receipt != null &&
            (receipt.status != SubmissionReceiptStatus.rejected ||
                receipt.error?.retryable != true)) ||
        (state != QueuedSubmissionState.pending &&
            (outcome != null || failure != null)) ||
        (attempts == 0 &&
            (receipt != null ||
                outcome != null ||
                state != QueuedSubmissionState.pending))) {
      throw const FormatException('Stored receipt and queue state disagree');
    }
    return QueuedSubmission._(
        upload: upload,
        payloadPurged: purged,
        enqueuedAt: _date(json['enqueuedAt']),
        state: state,
        isCurrent: current,
        attempts: attempts,
        nextAttemptAt: next,
        receipt: receipt,
        lastOutcome: outcome,
        transportFailure: failure);
  }

  static T _enumValue<T extends Enum>(List<T> values, Object? name) =>
      values.firstWhere((value) => value.name == name,
          orElse: () =>
              throw const FormatException('Invalid queue enum value'));

  static DateTime _date(Object? value) {
    final date = value is String ? DateTime.tryParse(value) : null;
    if (date == null || !date.isUtc || date.toIso8601String() != value) {
      throw const FormatException('Invalid queue timestamp');
    }
    return date;
  }

  bool isReady(DateTime now) =>
      isCurrent &&
      state == QueuedSubmissionState.pending &&
      nextAttemptAt != null &&
      !nextAttemptAt!.isAfter(now);

  JsonObject toJson() => {
        'formatVersion': payloadPurged ? 2 : 1,
        if (payloadPurged)
          'identity': (Map<String, Object?>.of(_storedUpload.toJson())
            ..remove('data'))
        else
          'upload': upload.toJson(),
        'enqueuedAt': enqueuedAt.toIso8601String(),
        'state': state.name,
        'isCurrent': isCurrent,
        'attempts': attempts,
        'nextAttemptAt': nextAttemptAt?.toIso8601String(),
        'receipt': receipt?.toJson(),
        'lastOutcome': lastOutcome?.name,
        'transportFailure': transportFailure?.name,
      };

  QueuedSubmission _historical() => QueuedSubmission._(
      upload: _storedUpload,
      payloadPurged: payloadPurged,
      enqueuedAt: enqueuedAt,
      state: state,
      isCurrent: false,
      attempts: attempts,
      receipt: receipt);

  QueuedSubmission _purged() {
    if (state != QueuedSubmissionState.accepted || receipt == null) {
      throw StateError('Only a verified accepted revision can be purged');
    }
    if (payloadPurged) return this;
    return QueuedSubmission._(
        upload: SubmissionUpload.fromJson(
            {..._storedUpload.toJson(), 'data': <String, Object?>{}}),
        payloadPurged: true,
        enqueuedAt: enqueuedAt,
        state: state,
        isCurrent: isCurrent,
        attempts: attempts,
        receipt: receipt);
  }

  QueuedSubmission _reserve(DateTime next) => QueuedSubmission._(
      upload: upload,
      enqueuedAt: enqueuedAt,
      state: state,
      isCurrent: isCurrent,
      attempts: attempts + 1,
      nextAttemptAt: next,
      receipt: receipt,
      lastOutcome: QueueAttemptOutcome.awaitingReceipt);

  QueuedSubmission _defer(DateTime next,
          {QueueAttemptOutcome? outcome,
          UploadFailureKind? failure,
          SubmissionReceipt? rejected}) =>
      QueuedSubmission._(
          upload: upload,
          enqueuedAt: enqueuedAt,
          state: state,
          isCurrent: isCurrent,
          attempts: attempts,
          nextAttemptAt: next,
          receipt: rejected ?? receipt,
          lastOutcome: outcome,
          transportFailure: failure);

  QueuedSubmission _finish(SubmissionReceipt result) => QueuedSubmission._(
      upload: upload,
      enqueuedAt: enqueuedAt,
      state: result.status == SubmissionReceiptStatus.rejected
          ? QueuedSubmissionState.failed
          : QueuedSubmissionState.accepted,
      isCurrent: isCurrent,
      attempts: attempts,
      receipt: result);
}

/// An editable local JSON record. The candidate operation ID is reserved at
/// creation and becomes immutable when the draft is promoted to the outbox.
final class SubmissionDraft {
  final SubmissionUpload _candidate;
  final int editVersion;
  final DateTime updatedAt;
  final String? replacesOperationId;
  final CorrectionReview? review;

  SubmissionDraft._(this._candidate, this.editVersion, this.updatedAt,
      this.replacesOperationId,
      [this.review]);

  String get operationId => _candidate.operationId;
  String get clientId => _candidate.clientId;
  String get formId => _candidate.formId;
  int get formVersion => _candidate.formVersion;
  String get collectedAt => _candidate.collectedAt;
  JsonObject get data => _candidate.data;
  Correction? get correction => _candidate.correction;
  List<String> get attachmentIds => _candidate.attachmentIds;

  factory SubmissionDraft.fromJson(JsonObject json) {
    final format = json['formatVersion'];
    final fields = {
      'formatVersion',
      'candidate',
      'editVersion',
      'updatedAt',
      'replacesOperationId',
      if (format == 2) 'review'
    };
    final version = json['editVersion'];
    final replacement = json['replacesOperationId'];
    if ((format != 1 && format != 2) ||
        json.length != fields.length ||
        !json.keys.toSet().containsAll(fields) ||
        version is! int ||
        version < 1 ||
        (replacement != null && replacement is! String)) {
      throw const FormatException('Invalid draft format');
    }
    final candidate = SubmissionUpload.fromJson(json['candidate']);
    if (candidate.clientId == candidate.operationId) {
      throw const FormatException(
          'Draft requires distinct client and operation IDs');
    }
    if (replacement is String) {
      // Validate the predecessor ID with the same wire model as other IDs.
      SubmissionUpload.fromJson(
          {...candidate.toJson(), 'operationId': replacement});
      if (replacement == candidate.operationId) {
        throw const FormatException('Draft cannot replace its own operation');
      }
    }
    final review = json['review'] == null
        ? null
        : CorrectionReview.fromJson(json['review']);
    if (review != null && candidate.correction == null) {
      throw const FormatException(
          'Correction review requires a correction identity');
    }
    return SubmissionDraft._(
        candidate,
        version,
        QueuedSubmission._date(json['updatedAt']),
        replacement as String?,
        review);
  }

  JsonObject toJson() => {
        'formatVersion': 2,
        'candidate': _candidate.toJson(),
        'editVersion': editVersion,
        'updatedAt': updatedAt.toIso8601String(),
        'replacesOperationId': replacesOperationId,
        'review': review?.toJson(),
      };
}

String _secureUuid() {
  final random = Random.secure();
  final bytes = List.generate(16, (_) => random.nextInt(256));
  bytes[6] = (bytes[6] & 0x0f) | 0x40;
  bytes[8] = (bytes[8] & 0x3f) | 0x80;
  final hex =
      bytes.map((byte) => byte.toRadixString(16).padLeft(2, '0')).join();
  return '${hex.substring(0, 8)}-${hex.substring(8, 12)}-'
      '${hex.substring(12, 16)}-${hex.substring(16, 20)}-${hex.substring(20)}';
}

/// Transactional record access for an installation-scoped persistent store.
/// Implementations must provide atomic commit/rollback. Returned records cannot
/// be mutated. Queries must respect current records, status and due times.
abstract interface class SubmissionQueueTransaction
    implements DatasetTransaction, CommandTransaction, AttachmentTransaction {
  // Form definitions and cursor share the same scope and transaction as drafts
  // and the queue. Implementations retain immutable historical versions.
  Future<String?> readFormCursor();
  Future<void> writeFormCursor(String cursor);
  Future<FormAvailability?> findFormAvailability(String formId);
  Future<void> putFormAvailability(
      String formId, FormAvailability availability);
  Future<FormDefinition?> findFormDefinition(String formId, int version);
  Future<FormDefinition?> findLatestFormDefinition(String formId);
  Future<void> putFormDefinition(FormDefinition definition);

  /// Latest available definitions ordered by form ID, strictly after the
  /// supplied cursor. Return at most [limit] rows.
  Future<List<FormDefinition>> readAvailableForms(int limit,
      {String? afterFormId});

  /// Aggregate current records and drafts at the supplied UTC time. Use the
  /// same eligibility conditions as readReady and nextPendingAttemptAt. The
  /// next retry timestamp is the earliest future eligible attempt, including
  /// when other work is ready immediately. Include the last accepted time,
  /// open review drafts, deferred commands and pending acknowledgements.
  Future<SubmissionQueueStatus> readQueueStatus(DateTime now);

  /// Record a confirmed accepted receipt timestamp in the receipt transaction.
  Future<void> writeLastAcceptedAt(DateTime at);

  /// Current operations, ordered by operation ID with an exclusive cursor.
  Future<List<QueuedSubmission>> readCurrentOperations(int limit,
      {QueuedSubmissionState? state, String? afterOperationId});

  Future<QueuedSubmission?> findOperation(String operationId);
  Future<QueuedSubmission?> findCurrent(String clientId);
  Future<SubmissionDraft?> findDraft(String operationId);
  Future<SubmissionDraft?> findDraftForClient(String clientId);

  /// Return editable drafts in ascending operation-ID order, strictly after
  /// [afterOperationId] when supplied, optionally restricted to [formId].
  Future<List<SubmissionDraft>> readDrafts(int limit,
      {String? afterOperationId, String? formId});

  /// Enforce a unique draft operation ID and at most one draft per client ID.
  Future<void> putDraft(SubmissionDraft draft);
  Future<void> deleteDraft(String operationId);

  /// Current pending records due by [now], in deterministic order by due time,
  /// enqueue time and operation ID. Exclude deleted/revoked or missing forms
  /// and missing pinned form or dataset versions, incomplete datasets, and
  /// deleted or revoked datasets. Never return more than [limit].
  Future<List<QueuedSubmission>> readReady(DateTime now, int limit);

  /// Earliest due time among operations whose pinned form is still eligible.
  Future<DateTime?> nextPendingAttemptAt();

  /// Upsert by operation ID. Enforce at most one current operation per client
  /// ID within the same scope (including across concurrent transactions).
  Future<void> put(QueuedSubmission entry);
}

/// Platform persistence for one backend/account/device scope. The future must
/// complete after durable commit; on failure the transaction must roll back or
/// leave a recoverable committed state. An upload lock is not a long-lived DB
/// transaction. A fenced session adapter must reject writes if its lease or
/// authenticated scope is lost. Storage encryption belongs to the adapter.
abstract interface class SubmissionQueuePersistence {
  SyncScope get scope;

  /// Broadcast invalidations after durable scoped mutating commits, including commits
  /// whose confirmation was lost. Notify all observers sharing this backing
  /// store, including writes to the form and dataset catalogs. Never emit data
  /// or invalidate on read-only transactions.
  Stream<void> get changes;

  Future<T> transaction<T>(
      Future<T> Function(SubmissionQueueTransaction) action);
  Future<T> withUploadLock<T>(
      Future<T> Function(SubmissionQueuePersistence) action);
}

/// Platform-independent durable queue behavior over an atomic storage adapter.
/// Drafts reserve SDK-generated IDs, and imported operations may supply IDs.
/// The outbox records attempt reservations prior to network I/O, so retry eligibility
/// remains known even when a process terminates before receiving a reply.
final class PersistentSubmissionOutbox implements SubmissionOutbox {
  final SubmissionQueuePersistence _store;
  final SubmissionRetryPolicy retryPolicy;
  final DateTime Function() _clock;
  final String Function() _generateId;
  @override
  final SyncScope scope;

  PersistentSubmissionOutbox(
      {required SubmissionQueuePersistence persistence,
      SubmissionRetryPolicy? retryPolicy,
      DateTime Function()? clock,
      String Function()? generateId})
      : _store = persistence,
        scope = persistence.scope,
        retryPolicy = retryPolicy ?? SubmissionRetryPolicy(),
        _clock = clock ?? DateTime.now,
        _generateId = generateId ?? _secureUuid;

  DateTime _now() => _clock().toUtc();

  void _assertScope(SubmissionQueuePersistence store) {
    if (scope != _store.scope || scope != store.scope) {
      throw StateError('Queue storage scope changed');
    }
  }

  Future<T> _transaction<T>(SubmissionQueuePersistence store,
      Future<T> Function(SubmissionQueueTransaction) action) async {
    _assertScope(store);
    return store.transaction((tx) async {
      _assertScope(store);
      final result = await action(tx);
      _assertScope(store);
      return result;
    });
  }

  Future<void> _assertNoDraft(
      SubmissionQueueTransaction tx, SubmissionUpload upload) async {
    if (await tx.findDraft(upload.operationId) != null ||
        await tx.findDraftForClient(upload.clientId) != null) {
      throw StateError(
          'An editable draft already reserves this record or operation');
    }
  }

  Future<FormDefinition?> _availableDefinition(
      SubmissionQueueTransaction tx, String formId, int version,
      {bool newRecord = false}) async {
    final status = await tx.findFormAvailability(formId);
    if (status != FormAvailability.available &&
        (newRecord || status != FormAvailability.archived)) {
      return null;
    }
    final definition = await tx.findFormDefinition(formId, version);
    if (definition == null ||
        (newRecord &&
            (await tx.findLatestFormDefinition(formId))?.version != version)) {
      return null;
    }
    return definition;
  }

  Future<FormDefinition> _requireForm(
      SubmissionQueueTransaction tx, String formId, int version,
      {bool newRecord = false}) async {
    final definition =
        await _availableDefinition(tx, formId, version, newRecord: newRecord);
    if (definition == null) {
      throw StateError('Required form version is unavailable');
    }
    return definition;
  }

  Future<void> _requireActiveCorrection(
      SubmissionQueueTransaction tx, SubmissionUpload upload) async {
    final correction = upload.correction;
    if (correction == null) return;
    final command = await tx.findCommand(correction.commandId);
    if (command?.toStatus().cancelled == true) {
      throw StateError('The correction request was cancelled');
    }
  }

  Future<void> _validateUpload(
      SubmissionQueueTransaction tx, SubmissionUpload upload) async {
    await _requireActiveCorrection(tx, upload);
    await _requireAttachments(tx, upload);
    final definition =
        await _requireForm(tx, upload.formId, upload.formVersion);
    FormResponseValidator(definition).requireValid(upload.data);
    await validateDatasetSelections(tx, definition, upload.data);
  }

  /// Create an incomplete JSON response. Both IDs are reserved durably before
  /// returning, and the draft is excluded from synchronization.
  Future<SubmissionDraft> createDraft(
          {required String formId,
          required int formVersion,
          JsonObject data = const {},
          DateTime? collectedAt}) =>
      _transaction(_store, (tx) async {
        await _requireForm(tx, formId, formVersion, newRecord: true);
        final clientId = _generateId();
        if (await tx.findCurrent(clientId) != null) {
          throw StateError('Generated client ID already exists');
        }
        return _createDraft(
            tx,
            SubmissionUpload.fromJson({
              'clientId': clientId,
              'operationId': _generateId(),
              'formId': formId,
              'formVersion': formVersion,
              'collectedAt': (collectedAt ?? _now()).toUtc().toIso8601String(),
              'data': data,
            }));
      });

  /// Start a deliberate correction of a locally accepted revision. Command
  /// authorization and restoration of purged records belong to command sync.
  Future<SubmissionDraft> createCorrectionDraft(String clientId,
          {required Correction correction}) =>
      _transaction(_store, (tx) async {
        final current = await tx.findCurrent(clientId);
        if (current == null ||
            current.state != QueuedSubmissionState.accepted ||
            current.receipt?.revision != correction.baseRevision) {
          throw StateError(
              'Correction must target the current accepted revision');
        }
        return _createDraft(
            tx,
            SubmissionUpload.fromJson({
              ...current.upload.toJson(),
              'operationId': _generateId(),
              'correction': correction.toJson(),
            }));
      });

  /// Edit a permanently rejected current operation under a fresh ID.
  Future<SubmissionDraft> createReplacementDraft(String operationId) =>
      _transaction(_store, (tx) async {
        final failed = await tx.findOperation(operationId);
        if (failed == null ||
            !failed.isCurrent ||
            failed.state != QueuedSubmissionState.failed) {
          throw StateError(
              'Replacement must target the current failed operation');
        }
        return _createDraft(
            tx,
            SubmissionUpload.fromJson({
              ...failed.upload.toJson(),
              'operationId': _generateId(),
            }),
            replacesOperationId: operationId);
      });

  Future<SubmissionDraft> _createDraft(
      SubmissionQueueTransaction tx, SubmissionUpload candidate,
      {String? replacesOperationId, CorrectionReview? review}) async {
    await _requireActiveCorrection(tx, candidate);
    await _requireAttachments(tx, candidate);
    final definition =
        await _requireForm(tx, candidate.formId, candidate.formVersion);
    FormResponseValidator(definition);
    await _assertNoDraft(tx, candidate);
    if (candidate.clientId == candidate.operationId ||
        await tx.findOperation(candidate.operationId) != null) {
      throw StateError('Generated operation ID already exists');
    }
    final draft =
        SubmissionDraft._(candidate, 1, _now(), replacesOperationId, review);
    await tx.putDraft(draft);
    return draft;
  }

  Future<SubmissionDraft?> findDraft(String operationId) =>
      _transaction(_store, (tx) => tx.findDraft(operationId));

  Future<List<SubmissionDraft>> listDrafts(
      {int limit = 100, String? afterOperationId, String? formId}) {
    if (limit < 1 || limit > maxBatchSize) {
      throw RangeError.range(limit, 1, maxBatchSize);
    }
    return _transaction(
        _store,
        (tx) async => List.unmodifiable(await tx.readDrafts(limit,
            afterOperationId: afterOperationId, formId: formId)));
  }

  Future<SubmissionDraft> _requireDraft(
      SubmissionQueueTransaction tx, SubmissionDraft expected) async {
    final stored = await tx.findDraft(expected.operationId);
    if (stored == null || !sameJson(stored.toJson(), expected.toJson())) {
      throw StateError('Draft changed or is no longer editable; reload it');
    }
    return stored;
  }

  Future<void> _requireAttachments(
      SubmissionQueueTransaction tx, SubmissionUpload upload,
      {bool acceptedOnly = false}) async {
    for (final id in upload.attachmentIds) {
      final record = await tx.findAttachment(id);
      if (record == null ||
          record.manifest.clientId != upload.clientId ||
          record.manifest.formId != upload.formId ||
          (acceptedOnly && !record.accepted)) {
        throw const AttachmentUnavailable();
      }
    }
  }

  /// Import a file from a locally readable stream into bounded encrypted chunks.
  /// No network work occurs here. The caller updates the draft's attachment IDs
  /// together with its JSON data using saveDraft. A failed import rolls back.
  Future<AttachmentRecord> importAttachment(
          SubmissionDraft draft, Stream<List<int>> content,
          {required String contentType}) =>
      _transaction(_store, (tx) async {
        final stored = await _requireDraft(tx, draft);
        await _requireForm(tx, stored.formId, stored.formVersion);
        final id = _generateId();
        final mime = contentType.trim().toLowerCase();
        if (await tx.findAttachment(id) != null) {
          throw StateError('Attachment ID already reserved');
        }
        // Validate metadata before consuming file content.
        AttachmentManifest.fromJson({
          'type': 'attachment_manifest',
          'protocolVersion': protocolVersion,
          'attachmentId': id,
          'clientId': stored.clientId,
          'formId': stored.formId,
          'sizeBytes': 1,
          'sha256': '0' * 64,
          'contentType': mime
        });
        final digest = _AttachmentDigestSink();
        final hasher = sha256.startChunkedConversion(digest);
        final buffer = Uint8List(attachmentChunkBytes);
        var total = 0;
        var used = 0;
        await for (final part in content) {
          if (part.length > maxAttachmentBytes - total - used) {
            throw RangeError('Attachment exceeds the maximum supported size');
          }
          if (part is! Uint8List &&
              part.any((byte) => byte < 0 || byte > 255)) {
            throw const FormatException('Invalid attachment bytes');
          }
          var offset = 0;
          while (offset < part.length) {
            final length = min(buffer.length - used, part.length - offset);
            buffer.setRange(used, used + length, part, offset);
            used += length;
            offset += length;
            if (used == buffer.length) {
              final chunk = Uint8List.fromList(buffer);
              hasher.add(chunk);
              await tx.insertAttachmentChunk(id, total, chunk);
              total += chunk.length;
              used = 0;
            }
          }
        }
        if (used > 0) {
          final chunk = Uint8List.fromList(buffer.sublist(0, used));
          hasher.add(chunk);
          await tx.insertAttachmentChunk(id, total, chunk);
          total += used;
        }
        hasher.close();
        final manifest = AttachmentManifest.fromJson({
          'type': 'attachment_manifest',
          'protocolVersion': protocolVersion,
          'attachmentId': id,
          'clientId': stored.clientId,
          'formId': stored.formId,
          'sizeBytes': total,
          'sha256': digest.digest!.toString(),
          'contentType': mime
        });
        final record = AttachmentRecord.pending(manifest, _now());
        await tx.putAttachment(record);
        return record;
      });

  Future<AttachmentRecord?> findAttachment(String id) =>
      _readStatusTransaction((tx) => tx.findAttachment(id));

  Future<List<AttachmentRecord>> listAttachments(String clientId,
      {int limit = 100, String? afterAttachmentId}) {
    if (limit < 1 || limit > maxBatchSize) {
      throw RangeError.range(limit, 1, maxBatchSize);
    }
    return _readStatusTransaction((tx) async => List.unmodifiable(
        await tx.readAttachments(clientId, limit,
            afterAttachmentId: afterAttachmentId)));
  }

  Stream<List<AttachmentRecord>> watchAttachments(String clientId,
          {int limit = 100, String? afterAttachmentId}) =>
      _watchCommitted(() => listAttachments(clientId,
          limit: limit, afterAttachmentId: afterAttachmentId));

  Future<DateTime?> nextAttachmentAttemptAt() =>
      _readStatusTransaction((tx) => tx.nextAttachmentAttemptAt());

  /// Read local content in bounded chunks for scoped app previews. Purged or
  /// unavailable content cannot be recreated by this method.
  Stream<Uint8List> readAttachmentContent(String id) async* {
    final entry = await findAttachment(id);
    if (entry == null || entry.payloadPurged) {
      throw const AttachmentUnavailable();
    }
    for (var offset = 0;
        offset < entry.manifest.sizeBytes;
        offset += attachmentChunkBytes) {
      final chunk = await _transaction(
          _store, (tx) => tx.readAttachmentChunk(id, offset));
      if (chunk == null ||
          chunk.length !=
              min(attachmentChunkBytes, entry.manifest.sizeBytes - offset)) {
        throw const AttachmentUnavailable();
      }
      yield chunk;
    }
  }

  /// Remove an imported file that is no longer linked to any stored record.
  /// The server expires unreferenced staged media independently.
  Future<void> discardUnlinkedAttachment(String id) =>
      _transaction(_store, (tx) async {
        if (await tx.hasAttachmentReference(id)) {
          throw StateError('Attachment still referenced');
        }
        await tx.deleteAttachmentChunks(id);
        await tx.deleteAttachment(id);
      });

  // Imported files can be left unlinked after a crash between import and draft
  // save. Preserve them while an editable draft exists. When the user discards
  // that draft or purges an accepted response, remove unreferenced imports.
  Future<void> _pruneUnlinkedForClient(
      SubmissionQueueTransaction tx, String clientId) async {
    if (await tx.findDraftForClient(clientId) != null) return;
    String? after;
    while (true) {
      final page = await tx.readAttachments(clientId, maxBatchSize,
          afterAttachmentId: after);
      for (final attachment in page) {
        if (!await tx.hasAttachmentReference(attachment.attachmentId)) {
          await tx.deleteAttachmentChunks(attachment.attachmentId);
          await tx.deleteAttachment(attachment.attachmentId);
        }
      }
      if (page.length < maxBatchSize) return;
      after = page.last.attachmentId;
    }
  }

  Future<void> _purgeUnusedAttachmentContent(
      SubmissionQueueTransaction tx, Iterable<String> ids) async {
    for (final id in ids) {
      final attachment = await tx.findAttachment(id);
      if (attachment != null &&
          attachment.accepted &&
          !attachment.payloadPurged &&
          !await tx.hasAttachmentReference(id, retainedOnly: true)) {
        await tx.deleteAttachmentChunks(id);
        await tx.putAttachment(attachment._purge());
      }
    }
  }

  /// Explicitly remove the local payload of a current, acknowledged operation.
  /// The verified receipt and operation identity survive for command replay and
  /// future authorized correction snapshots. Pending work cannot be discarded
  /// through this method, and a stale operation cannot purge a newer revision.
  Future<void> purgeAccepted(String operationId) =>
      _transaction(_store, (tx) async {
        final entry = await tx.findOperation(operationId);
        if (entry == null ||
            !entry.isCurrent ||
            entry.state != QueuedSubmissionState.accepted ||
            await tx.findDraftForClient(entry.clientId) != null) {
          throw StateError(
              'Only a current acknowledged response without an open draft can be purged');
        }
        await _purgeAccepted(tx, entry);
      });

  Future<void> _purgeAccepted(
      SubmissionQueueTransaction tx, QueuedSubmission entry) async {
    await tx.put(entry._purged());
    await _purgeUnusedAttachmentContent(tx, entry.attachmentIds);
    await _pruneUnlinkedForClient(tx, entry.clientId);
  }

  /// Return a never-attempted pending operation to an editable draft with a
  /// fresh operation ID. This enables recovery from rejected upload dependencies
  /// without changing an operation that might have reached the backend.
  Future<SubmissionDraft> reopenUnsent(String operationId) =>
      _transaction(_store, (tx) async {
        final entry = await tx.findOperation(operationId);
        if (entry == null ||
            !entry.isCurrent ||
            entry.state != QueuedSubmissionState.pending ||
            entry.attempts != 0) {
          throw StateError('Only never-attempted submissions can be reopened');
        }
        await tx.deleteUnsentOperation(operationId);
        return _createDraft(
            tx,
            SubmissionUpload.fromJson(
                {...entry.upload.toJson(), 'operationId': _generateId()}));
      });

  /// Save edited JSON using the last persisted snapshot as an optimistic lock.
  Future<SubmissionDraft> saveDraft(SubmissionDraft expected, JsonObject data,
          {List<String>? attachmentIds}) =>
      _transaction(_store, (tx) async {
        final stored = await _requireDraft(tx, expected);
        await _requireForm(tx, stored.formId, stored.formVersion);
        final edited = SubmissionDraft._(
            SubmissionUpload.fromJson({
              ...stored._candidate.toJson(),
              'data': data,
              if (attachmentIds != null) 'attachmentIds': attachmentIds,
            }),
            stored.editVersion + 1,
            _now(),
            stored.replacesOperationId,
            stored.review);
        await _requireAttachments(tx, edited._candidate);
        await tx.putDraft(edited);
        return edited;
      });

  /// Atomically remove editable data and persist the immutable queue operation.
  /// Retrying the same snapshot after a lost commit returns the saved operation.
  Future<QueuedSubmission> submitDraft(SubmissionDraft expected) =>
      _transaction(_store, (tx) async {
        final existing = await tx.findOperation(expected.operationId);
        if (existing != null) {
          if (!sameJson(
              existing.upload.toJson(), expected._candidate.toJson())) {
            throw StateError('The queued operation differs from this draft');
          }
          return existing;
        }
        final stored = await _requireDraft(tx, expected);
        await tx.deleteDraft(stored.operationId);
        final replacement = stored.replacesOperationId;
        return replacement == null
            ? _enqueue(tx, stored._candidate)
            : _replaceFailed(tx, replacement, stored._candidate);
      });

  /// Explicitly discard an editable draft, leaving any previous receipts intact.
  Future<void> discardDraft(SubmissionDraft expected) =>
      _transaction(_store, (tx) async {
        final stored = await _requireDraft(tx, expected);
        await tx.deleteDraft(stored.operationId);
        await _pruneUnlinkedForClient(tx, stored.clientId);
      });

  /// Persist a new operation before it may be uploaded. Repeated enqueueing of
  /// the same immutable operation returns its existing state. Editing data
  /// requires a new operation ID, and only one current operation is allowed.
  Future<QueuedSubmission> enqueue(SubmissionUpload upload) =>
      _transaction(_store, (tx) => _enqueue(tx, upload));

  Future<QueuedSubmission> _enqueue(
      SubmissionQueueTransaction tx, SubmissionUpload upload) async {
    final existing = await tx.findOperation(upload.operationId);
    if (existing != null) {
      if (!sameJson(existing.upload.toJson(), upload.toJson())) {
        throw StateError(
            'Operation ID already belongs to different submission data');
      }
      return existing;
    }
    await _assertNoDraft(tx, upload);
    await _validateUpload(tx, upload);
    final current = await tx.findCurrent(upload.clientId);
    if (current != null) {
      if (current.state != QueuedSubmissionState.accepted ||
          upload.correction == null ||
          upload.formId != current.formId ||
          current.receipt?.revision != upload.correction!.baseRevision) {
        throw StateError(
            'Resolve the current record before queueing another operation');
      }
      await tx.put(current._historical());
    }
    final entry = QueuedSubmission.pending(upload, _now());
    await tx.put(entry);
    return entry;
  }

  /// Replace a permanently rejected operation after the user deliberately
  /// corrects it. Keep the failed operation and its receipt as history.
  Future<QueuedSubmission> replaceFailed(
          String operationId, SubmissionUpload replacement) =>
      _transaction(
          _store, (tx) => _replaceFailed(tx, operationId, replacement));

  Future<QueuedSubmission> _replaceFailed(SubmissionQueueTransaction tx,
      String operationId, SubmissionUpload replacement) async {
    final previous = await tx.findOperation(operationId);
    final existing = await tx.findOperation(replacement.operationId);
    if (previous == null ||
        previous.state != QueuedSubmissionState.failed ||
        previous.clientId != replacement.clientId ||
        previous.formId != replacement.formId ||
        !sameJson(
            previous.correction?.toJson(), replacement.correction?.toJson())) {
      throw StateError('Replacement must match the failed record');
    }
    if (existing != null) {
      if (!previous.isCurrent &&
          sameJson(existing.upload.toJson(), replacement.toJson())) {
        return existing;
      }
      throw StateError('Replacement must use a new operation ID');
    }
    if (!previous.isCurrent) {
      throw StateError('Resolve the current record instead');
    }
    await _assertNoDraft(tx, replacement);
    await _validateUpload(tx, replacement);
    await tx.put(previous._historical());
    final entry = QueuedSubmission.pending(replacement, _now());
    await tx.put(entry);
    return entry;
  }

  /// Confirm the last durable outcome for a known server command.
  Future<CommandReceipt?> findCommandReceipt(String commandId) =>
      _readStatusTransaction(
          (tx) async => (await tx.findCommand(commandId))?.receipt);

  /// Read the last committed local outcome and acknowledgement delivery state.
  Future<CommandOutcomeStatus?> findCommandStatus(String commandId) =>
      _readStatusTransaction(
          (tx) async => (await tx.findCommand(commandId))?.toStatus());

  Future<List<CommandOutcomeStatus>> listCommandStatuses(
      {int limit = 100, String? afterCommandId, CommandReceiptStatus? status}) {
    if (limit < 1 || limit > maxBatchSize) {
      throw RangeError.range(limit, 1, maxBatchSize);
    }
    return _readStatusTransaction((tx) async {
      final entries = await tx.readCommands(limit,
          afterCommandId: afterCommandId, status: status);
      var previousId = afterCommandId;
      if (entries.length > limit) {
        throw StateError('Invalid command status page');
      }
      for (final entry in entries) {
        if ((status != null && entry.receipt.status != status) ||
            (previousId != null &&
                entry.commandId.compareTo(previousId) <= 0)) {
          throw StateError('Invalid command status page');
        }
        previousId = entry.commandId;
      }
      return List.unmodifiable(entries.map((entry) => entry.toStatus()));
    });
  }

  /// Watch one bounded command history page. Changes are committed snapshots;
  /// only record identities and outcomes are returned, never response data.
  Stream<List<CommandOutcomeStatus>> watchCommandStatuses(
          {int limit = 100,
          String? afterCommandId,
          CommandReceiptStatus? status}) =>
      _watchCommitted(() => listCommandStatuses(
          limit: limit, afterCommandId: afterCommandId, status: status));

  Future<QueuedSubmission?> findOperation(String operationId) =>
      _transaction(_store, (tx) => tx.findOperation(operationId));

  /// Read the current durable counts without loading each response into memory.
  Future<SubmissionQueueStatus> readStatus() =>
      _readStatusTransaction((tx) async {
        final now = _now();
        final snapshot = await tx.readQueueStatus(now);
        if (snapshot.observedAt != now) {
          throw StateError('Storage returned a stale queue snapshot');
        }
        return snapshot;
      });

  Future<T> _readStatusTransaction<T>(
      Future<T> Function(SubmissionQueueTransaction) action) async {
    try {
      final result = await _transaction(_store, action);
      _assertScope(_store);
      return result;
    } catch (_) {
      throw const SubmissionStatusUnavailable();
    }
  }

  /// Observe committed storage changes and retry deadlines. Each subscription
  /// starts with a fresh snapshot; pending refreshes are coalesced. No timer
  /// runs after cancellation, and watching never initiates an upload.
  Stream<SubmissionQueueStatus> watchStatus() => _watchCommitted(readStatus,
      nextRefresh: (snapshot) => snapshot.nextRetryAt);

  Stream<T> _watchCommitted<T>(Future<T> Function() read,
      {DateTime? Function(T)? nextRefresh}) {
    late StreamController<T> controller;
    StreamSubscription<void>? subscription;
    Timer? timer;
    var closed = false;
    var paused = false;
    var reading = false;
    var dirty = false;

    void finish() {
      if (closed) return;
      closed = true;
      timer?.cancel();
      unawaited(controller.close());
    }

    Future<void> refresh() async {
      dirty = true;
      if (closed || paused || reading) return;
      reading = true;
      try {
        while (dirty && !closed && !paused) {
          dirty = false;
          timer?.cancel();
          try {
            final snapshot = await read();
            if (closed) break;
            if (paused) {
              dirty = true;
              break;
            }
            if (dirty) continue;
            _assertScope(_store);
            controller.add(snapshot);
            final next = nextRefresh?.call(snapshot);
            if (next != null) {
              timer =
                  Timer(next.difference(_now()), () => unawaited(refresh()));
            }
          } catch (_) {
            if (closed) break;
            controller.addError(const SubmissionStatusUnavailable());
            if (scope != _store.scope) finish();
          }
        }
      } finally {
        reading = false;
      }
    }

    controller = StreamController<T>(
      onListen: () {
        try {
          _assertScope(_store);
          // Subscribe before the first read so a commit cannot fall between
          // reading the initial snapshot and starting observation.
          subscription = _store.changes.listen((_) => unawaited(refresh()),
              onError: (Object error, StackTrace stack) {
            if (!closed) {
              controller.addError(const SubmissionStatusUnavailable());
            }
          }, onDone: finish);
          unawaited(refresh());
        } catch (_) {
          controller.addError(const SubmissionStatusUnavailable());
          finish();
        }
      },
      onPause: () {
        paused = true;
        timer?.cancel();
      },
      onResume: () {
        paused = false;
        unawaited(refresh());
      },
      onCancel: () async {
        closed = true;
        timer?.cancel();
        await subscription?.cancel();
      },
    );
    return controller.stream;
  }

  Future<QueuedOperationStatus> _operationStatus(
      SubmissionQueueTransaction tx, QueuedSubmission entry) async {
    QueueBlockReason? blockedBy;
    if (entry.state == QueuedSubmissionState.pending) {
      final definition =
          await _availableDefinition(tx, entry.formId, entry.formVersion);
      if (definition == null) {
        blockedBy = QueueBlockReason.formUnavailable;
      } else {
        try {
          await requireFormDatasets(tx, definition);
        } on DatasetNotReady {
          blockedBy = QueueBlockReason.datasetUnavailable;
        }
        if (blockedBy == null) {
          try {
            await _requireAttachments(tx, entry.upload, acceptedOnly: true);
          } on AttachmentUnavailable {
            blockedBy = QueueBlockReason.attachmentUnavailable;
          }
        }
      }
    }
    return QueuedOperationStatus(
        operationId: entry.operationId,
        clientId: entry.clientId,
        formId: entry.formId,
        formVersion: entry.formVersion,
        isCurrent: entry.isCurrent,
        payloadPurged: entry.payloadPurged,
        state: entry.state,
        attempts: entry.attempts,
        enqueuedAt: entry.enqueuedAt,
        nextAttemptAt: entry.nextAttemptAt,
        lastOutcome: entry.lastOutcome,
        transportFailure: entry.transportFailure,
        blockedBy: blockedBy,
        lastRejection: entry.receipt?.error);
  }

  Future<QueuedOperationStatus?> findOperationStatus(String operationId) =>
      _readStatusTransaction((tx) async {
        final entry = await tx.findOperation(operationId);
        return entry == null ? null : _operationStatus(tx, entry);
      });

  Future<List<QueuedOperationStatus>> listOperationStatuses(
      {int limit = 100,
      QueuedSubmissionState? state,
      String? afterOperationId}) {
    if (limit < 1 || limit > maxBatchSize) {
      throw RangeError.range(limit, 1, maxBatchSize);
    }
    return _readStatusTransaction((tx) async {
      final entries = await tx.readCurrentOperations(limit,
          state: state, afterOperationId: afterOperationId);
      if (entries.length > limit ||
          entries.any((entry) =>
              !entry.isCurrent || (state != null && entry.state != state))) {
        throw StateError('Storage returned invalid operation status page');
      }
      return List.unmodifiable(
          [for (final entry in entries) await _operationStatus(tx, entry)]);
    });
  }

  /// Earliest eligible pending attempt. Applications may use this timestamp to
  /// schedule a timer while online and resume after reconnect or restart.
  Future<DateTime?> nextPendingAttemptAt() =>
      _transaction(_store, (tx) => tx.nextPendingAttemptAt());

  @override
  Future<T> withUploadSession<T>(
      Future<T> Function(SubmissionUploadSession) action) async {
    _assertScope(_store);
    return _store.withUploadLock((locked) async {
      _assertScope(locked);
      final session = _PersistentUploadSession(this, locked);
      try {
        return await action(session);
      } finally {
        session._closed = true;
      }
    });
  }
}

final class _PersistentUploadSession
    implements RetryAwareSubmissionUploadSession {
  final PersistentSubmissionOutbox _outbox;
  final SubmissionQueuePersistence _locked;
  Map<String, int>? _reservedAttempts;
  bool _closed = false;
  bool _started = false;
  bool _finishing = false;

  _PersistentUploadSession(this._outbox, this._locked);
  @override
  SyncScope get scope => _locked.scope;

  @override
  Future<List<SubmissionUpload>> readPending({required int limit}) async {
    if (_closed || _started) {
      throw StateError('Upload session closed or already reserved a batch');
    }
    if (limit < 1 || limit > maxBatchSize) {
      throw RangeError.range(limit, 1, maxBatchSize);
    }
    _started = true;
    final reserved = await _outbox._transaction(_locked, (tx) async {
      final now = _outbox._now();
      final entries = await tx.readReady(now, limit);
      if (entries.length > limit ||
          entries.any((entry) => !entry.isReady(now))) {
        throw StateError('Storage returned ineligible queued operations');
      }
      if (entries.isNotEmpty) {
        SubmissionBatch.fromSubmissions(entries.map((entry) => entry.upload));
      }
      final result = <QueuedSubmission>[];
      for (final entry in entries) {
        final definition =
            await _outbox._requireForm(tx, entry.formId, entry.formVersion);
        await requireFormDatasets(tx, definition);
        await _outbox._requireAttachments(tx, entry.upload, acceptedOnly: true);
        final attempt = entry._reserve(
            now.add(_outbox.retryPolicy.delayForAttempt(entry.attempts + 1)));
        await tx.put(attempt);
        result.add(attempt);
      }
      if (_closed) throw StateError('Upload session closed during reservation');
      return result;
    });
    _reservedAttempts = {
      for (final entry in reserved) entry.operationId: entry.attempts
    };
    return List.unmodifiable(reserved.map((entry) => entry.upload));
  }

  Future<List<QueuedSubmission>> _verifyReservation(
      SubmissionQueueTransaction tx, SubmissionBatch batch) async {
    final reserved = _reservedAttempts;
    if (_closed ||
        reserved == null ||
        reserved.length != batch.submissions.length) {
      throw StateError('Batch was not reserved by this session');
    }
    final entries = <QueuedSubmission>[];
    for (final upload in batch.submissions) {
      final entry = await tx.findOperation(upload.operationId);
      if (entry == null ||
          !entry.isCurrent ||
          entry.state != QueuedSubmissionState.pending ||
          reserved[upload.operationId] != entry.attempts ||
          !sameJson(entry.upload.toJson(), upload.toJson())) {
        throw StateError(
            'Reserved operation changed or no longer belongs to the session');
      }
      entries.add(entry);
    }
    return entries;
  }

  DateTime _retryAt(QueuedSubmission entry, DateTime now,
      {Duration? retryAfter}) {
    final suggested = now.add(_outbox.retryPolicy
        .delayForAttempt(entry.attempts, retryAfter: retryAfter));
    final existing = entry.nextAttemptAt!;
    return existing.isAfter(suggested) ? existing : suggested;
  }

  void _beginCompletion() {
    if (_closed || _finishing || _reservedAttempts == null) {
      throw StateError('No unfinished upload reservation in this session');
    }
    _finishing = true;
  }

  @override
  Future<void> applyReceipts(
      SubmissionBatch batch, ReconciledReceipts receipts) async {
    _beginCompletion();
    // Reconcile again to reject a result from a different batch before writing.
    final verified = SubmissionReceipts.fromJson({
      'type': 'submission_receipts',
      'protocolVersion': protocolVersion,
      'results': [...receipts.accepted.values, ...receipts.rejected.values]
          .map((receipt) => receipt.toJson())
          .toList()
    }).reconcile(batch);
    if (verified.unacknowledgedOperationIds.length !=
            receipts.unacknowledgedOperationIds.length ||
        !verified.unacknowledgedOperationIds
            .containsAll(receipts.unacknowledgedOperationIds)) {
      throw StateError('Receipt result belongs to a different batch');
    }
    await _outbox._transaction(_locked, (tx) async {
      final entries = await _verifyReservation(tx, batch);
      final now = _outbox._now();
      for (final entry in entries) {
        final result = verified.accepted[entry.operationId] ??
            verified.rejected[entry.operationId];
        if (result == null) {
          await tx.put(entry._defer(_retryAt(entry, now),
              outcome: QueueAttemptOutcome.missingReceipt));
        } else if (result.error?.retryable == true) {
          await tx.put(entry._defer(_retryAt(entry, now), rejected: result));
        } else {
          var finished = entry._finish(result);
          if (finished.state == QueuedSubmissionState.accepted) {
            final definition =
                await tx.findFormDefinition(entry.formId, entry.formVersion);
            if (definition?.purgeAfterAcknowledgement == true) {
              finished = finished._purged();
            }
          }
          await tx.put(finished);
          if (finished.payloadPurged) {
            await _outbox._purgeUnusedAttachmentContent(
                tx, finished.attachmentIds);
            await _outbox._pruneUnlinkedForClient(tx, finished.clientId);
          }
        }
      }
      if (verified.accepted.isNotEmpty) await tx.writeLastAcceptedAt(now);
      if (_closed) {
        throw StateError('Upload session closed during receipt application');
      }
    });
    _reservedAttempts = null;
  }

  @override
  Future<void> recordAttemptFailure(SubmissionBatch batch,
      {required SubmissionSyncStatus status,
      UploadFailureKind? transportFailure,
      Duration? retryAfter}) async {
    _beginCompletion();
    if (status != SubmissionSyncStatus.invalidResponse &&
        status != SubmissionSyncStatus.transportFailed) {
      throw ArgumentError('Can only record an unconfirmed transport attempt');
    }
    if ((status == SubmissionSyncStatus.transportFailed) !=
        (transportFailure != null)) {
      throw ArgumentError('Transport failure kind must match the status');
    }
    await _outbox._transaction(_locked, (tx) async {
      final entries = await _verifyReservation(tx, batch);
      final now = _outbox._now();
      for (final entry in entries) {
        await tx.put(entry._defer(_retryAt(entry, now, retryAfter: retryAfter),
            outcome: status == SubmissionSyncStatus.invalidResponse
                ? QueueAttemptOutcome.invalidResponse
                : QueueAttemptOutcome.transportFailed,
            failure: transportFailure));
      }
      if (_closed) {
        throw StateError('Upload session closed during failure recording');
      }
    });
    _reservedAttempts = null;
  }
}
