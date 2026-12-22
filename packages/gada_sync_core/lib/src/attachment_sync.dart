part of 'persistent_outbox.dart';

/// Durable local state contains only the immutable manifest and verified server
/// progress; the bytes are stored separately in encrypted bounded chunks.
final class AttachmentRecord {
  final AttachmentManifest manifest;
  final AttachmentProgress? progress;
  final int attempts;
  final DateTime? nextAttemptAt;
  final bool payloadPurged;
  final AttachmentSyncStatus? lastFailure;

  const AttachmentRecord._(this.manifest, this.progress, this.attempts,
      this.nextAttemptAt, this.payloadPurged, this.lastFailure);

  factory AttachmentRecord.pending(AttachmentManifest manifest, DateTime now) =>
      AttachmentRecord._(manifest, null, 0, now.toUtc(), false, null);

  bool get accepted => progress?.state == AttachmentTransferState.accepted;
  bool get rejected => progress?.state == AttachmentTransferState.rejected;
  bool get terminal => accepted || rejected;
  int get receivedBytes => progress?.receivedBytes ?? 0;
  String get attachmentId => manifest.attachmentId;

  factory AttachmentRecord.fromJson(JsonObject json) {
    final fields = {
      'formatVersion',
      'manifest',
      'progress',
      'attempts',
      'nextAttemptAt',
      'payloadPurged',
      'lastFailure'
    };
    final manifest = AttachmentManifest.fromJson(json['manifest']);
    final progress = json['progress'] == null
        ? null
        : AttachmentProgress.fromJson(json['progress']);
    final attempts = json['attempts'];
    final purged = json['payloadPurged'];
    final next = json['nextAttemptAt'] == null
        ? null
        : QueuedSubmission._date(json['nextAttemptAt']);
    final failure = json['lastFailure'] == null
        ? null
        : QueuedSubmission._enumValue(
            AttachmentSyncStatus.values, json['lastFailure']);
    final terminal = progress?.state == AttachmentTransferState.accepted ||
        progress?.state == AttachmentTransferState.rejected;
    if (json['formatVersion'] != 1 ||
        json.length != fields.length ||
        !json.keys.toSet().containsAll(fields) ||
        attempts is! int ||
        attempts < 0 ||
        purged is! bool ||
        terminal != (next == null) ||
        (purged && progress?.state != AttachmentTransferState.accepted) ||
        (progress != null &&
            !sameJson(progress.manifest.toJson(), manifest.toJson())) ||
        (attempts == 0 && (progress != null || failure != null)) ||
        (failure != null &&
            (terminal ||
                (failure != AttachmentSyncStatus.transportFailed &&
                    failure != AttachmentSyncStatus.invalidResponse)))) {
      throw const FormatException('Invalid stored attachment state');
    }
    return AttachmentRecord._(
        manifest, progress, attempts, next, purged, failure);
  }

  JsonObject toJson() => {
        'formatVersion': 1,
        'manifest': manifest.toJson(),
        'progress': progress?.toJson(),
        'attempts': attempts,
        'nextAttemptAt': nextAttemptAt?.toIso8601String(),
        'payloadPurged': payloadPurged,
        'lastFailure': lastFailure?.name
      };

  AttachmentRecord _reserve(DateTime next) =>
      AttachmentRecord._(manifest, progress, attempts + 1, next, false, null);
  AttachmentRecord _observe(AttachmentProgress value, DateTime next) =>
      AttachmentRecord._(
          manifest,
          value,
          attempts,
          value.state == AttachmentTransferState.accepted ||
                  value.state == AttachmentTransferState.rejected
              ? null
              : next,
          false,
          null);
  AttachmentRecord _retry(DateTime next, AttachmentSyncStatus failure) =>
      AttachmentRecord._(manifest, progress, attempts, next, false, failure);
  AttachmentRecord _purge() =>
      AttachmentRecord._(manifest, progress, attempts, null, true, null);
}

/// Content, progress and submission references share the same local transaction.
/// Store chunks securely and return a fresh byte buffer on every read.
abstract interface class AttachmentTransaction {
  Future<AttachmentRecord?> findAttachment(String attachmentId);
  Future<void> putAttachment(AttachmentRecord record);
  Future<void> insertAttachmentChunk(
      String attachmentId, int offset, Uint8List bytes);
  Future<Uint8List?> readAttachmentChunk(String attachmentId, int offset);
  Future<void> deleteAttachmentChunks(String attachmentId);
  Future<void> deleteAttachment(String attachmentId);
  Future<bool> hasAttachmentReference(String attachmentId,
      {bool retainedOnly = false});
  Future<bool> isAttachmentUploadEligible(String attachmentId);
  Future<List<AttachmentRecord>> readReadyAttachments(DateTime now, int limit);
  Future<DateTime?> nextAttachmentAttemptAt();
  Future<List<AttachmentRecord>> readAttachments(String clientId, int limit,
      {String? afterAttachmentId});
  Future<void> deleteUnsentOperation(String operationId);
}

final class AttachmentUnavailable implements Exception {
  const AttachmentUnavailable();
  @override
  String toString() =>
      'Attachment is unavailable or belongs to a different record';
}

final class _AttachmentDigestSink implements Sink<Digest> {
  Digest? digest;
  @override
  void add(Digest value) => digest = value;
  @override
  void close() {}
}

/// Each method operates inside the authenticated scope. Register/inspect must
/// be idempotent; a chunk is a binary body indexed by its exact offset, with a
/// SHA-256 hash. The backend verifies the whole file and scans it before acceptance.
abstract interface class AttachmentTransferTransport {
  SyncScope get scope;
  Future<AttachmentProgress> inspect(AttachmentManifest manifest,
      {required Duration timeout});
  Future<AttachmentProgress> uploadChunk(AttachmentManifest manifest,
      {required int offset,
      required Uint8List bytes,
      required String sha256,
      required Duration timeout});
}

enum AttachmentSyncStatus {
  idle,
  progressed,
  scanning,
  accepted,
  rejected,
  transportFailed,
  invalidResponse,
  storageFailed,
  scopeChanged
}

final class AttachmentSyncResult {
  final AttachmentSyncStatus status;
  final int receivedBytes;
  final int chunksAttempted;
  final UploadFailureKind? transportFailure;
  final Duration? retryAfter;
  const AttachmentSyncResult(this.status,
      {this.receivedBytes = 0,
      this.chunksAttempted = 0,
      this.transportFailure,
      this.retryAfter});
}

/// One bounded upload pass for one file referenced by a queued submission.
/// The same upload-session lock serializes file and submission network passes;
/// no local write transaction is held while the transport is in flight.
final class AttachmentSyncCoordinator {
  final PersistentSubmissionOutbox _outbox;
  final AttachmentTransferTransport _transport;
  final SyncScope scope;
  final int maxChunksPerPass;
  final Duration requestTimeout;
  final Duration scanPollInterval;
  Future<AttachmentSyncResult>? _inFlight;
  bool _closed = false;

  AttachmentSyncCoordinator(
      {required PersistentSubmissionOutbox outbox,
      required AttachmentTransferTransport transport,
      this.maxChunksPerPass = 8,
      this.requestTimeout = const Duration(seconds: 30),
      this.scanPollInterval = const Duration(seconds: 5)})
      : _outbox = outbox,
        _transport = transport,
        scope = outbox.scope {
    if (transport.scope != scope ||
        maxChunksPerPass < 1 ||
        maxChunksPerPass > 64 ||
        requestTimeout <= Duration.zero ||
        scanPollInterval <= Duration.zero) {
      throw ArgumentError('Invalid attachment synchronization configuration');
    }
  }

  bool get _scopeMatches =>
      scope == _outbox._store.scope && scope == _transport.scope;

  Future<AttachmentSyncResult> syncOnce() {
    if (_closed) {
      return Future.error(StateError('Attachment coordinator closed'));
    }
    return _inFlight ??= Future<AttachmentSyncResult>.microtask(_run)
        .whenComplete(() => _inFlight = null);
  }

  Future<void> close() async {
    _closed = true;
    await _inFlight;
  }

  Future<AttachmentSyncResult> _run() async {
    if (!_scopeMatches) {
      return const AttachmentSyncResult(AttachmentSyncStatus.scopeChanged);
    }
    try {
      return await _outbox._store.withUploadLock((session) async {
        if (!_scopeMatches || session.scope != scope) {
          return const AttachmentSyncResult(AttachmentSyncStatus.scopeChanged);
        }
        final selected = await _outbox._transaction(session, (tx) async {
          if (!_scopeMatches) throw StateError('Attachment scope changed');
          final records = await tx.readReadyAttachments(_outbox._now(), 1);
          if (records.isEmpty) return null;
          final record = records.single;
          if (record.terminal ||
              record.payloadPurged ||
              record.nextAttemptAt!.isAfter(_outbox._now())) {
            throw StateError('Invalid ready attachment');
          }
          final reserved = record._reserve(_outbox
              ._now()
              .add(_outbox.retryPolicy.delayForAttempt(record.attempts + 1)));
          await tx.putAttachment(reserved);
          if (!_scopeMatches) throw StateError('Attachment scope changed');
          return reserved;
        });
        if (selected == null) {
          return const AttachmentSyncResult(AttachmentSyncStatus.idle);
        }
        return _transfer(session, selected);
      });
    } catch (_) {
      return AttachmentSyncResult(_scopeMatches
          ? AttachmentSyncStatus.storageFailed
          : AttachmentSyncStatus.scopeChanged);
    }
  }

  Future<AttachmentSyncResult> _transfer(
      SubmissionQueuePersistence session, AttachmentRecord initial) async {
    var current = initial;
    var chunks = 0;
    _AttachmentTransferFailure? networkFailure;
    try {
      if (!_scopeMatches) {
        return const AttachmentSyncResult(AttachmentSyncStatus.scopeChanged);
      }
      final eligible = await _outbox._transaction(session, (tx) async {
        if (!_scopeMatches) throw StateError('Attachment scope changed');
        return tx.isAttachmentUploadEligible(current.attachmentId);
      });
      if (!_scopeMatches) {
        return const AttachmentSyncResult(AttachmentSyncStatus.scopeChanged);
      }
      if (!eligible) {
        return const AttachmentSyncResult(AttachmentSyncStatus.idle);
      }
      var progress = await _network(
          () => _transport.inspect(current.manifest, timeout: requestTimeout));
      _verifyProgress(current, progress);
      current = await _commitProgress(session, current, progress);
      while (progress.state == AttachmentTransferState.receiving &&
          chunks < maxChunksPerPass) {
        final bytes = await _outbox._transaction(session, (tx) async {
          if (!_scopeMatches) throw StateError('Attachment scope changed');
          if (!await tx.isAttachmentUploadEligible(current.attachmentId)) {
            return null;
          }
          final chunk = await tx.readAttachmentChunk(
              current.attachmentId, current.receivedBytes);
          if (chunk == null) {
            throw StateError('Local attachment chunk unavailable');
          }
          return chunk;
        });
        if (bytes == null) {
          return AttachmentSyncResult(AttachmentSyncStatus.progressed,
              receivedBytes: current.receivedBytes, chunksAttempted: chunks);
        }
        final expectedLength = min(attachmentChunkBytes,
            current.manifest.sizeBytes - current.receivedBytes);
        if (bytes.length != expectedLength) {
          throw StateError('Local attachment chunk unavailable');
        }
        if (!_scopeMatches) {
          return const AttachmentSyncResult(AttachmentSyncStatus.scopeChanged);
        }
        final end = current.receivedBytes + bytes.length;
        chunks++;
        progress = await _network(() => _transport.uploadChunk(current.manifest,
            offset: current.receivedBytes,
            bytes: bytes,
            sha256: sha256.convert(bytes).toString(),
            timeout: requestTimeout));
        _verifyProgress(current, progress, expectedEnd: end);
        current = await _commitProgress(session, current, progress);
      }
      return AttachmentSyncResult(
          switch (progress.state) {
            AttachmentTransferState.receiving =>
              AttachmentSyncStatus.progressed,
            AttachmentTransferState.scanning => AttachmentSyncStatus.scanning,
            AttachmentTransferState.accepted => AttachmentSyncStatus.accepted,
            AttachmentTransferState.rejected => AttachmentSyncStatus.rejected,
          },
          receivedBytes: current.receivedBytes,
          chunksAttempted: chunks);
    } on _AttachmentTransferFailure catch (failure) {
      networkFailure = failure;
    } catch (_) {
      // Only network method failures may be classified as transport errors.
      return AttachmentSyncResult(
          _scopeMatches
              ? AttachmentSyncStatus.storageFailed
              : AttachmentSyncStatus.scopeChanged,
          receivedBytes: current.receivedBytes,
          chunksAttempted: chunks);
    }
    if (!_scopeMatches) {
      return const AttachmentSyncResult(AttachmentSyncStatus.scopeChanged);
    }
    try {
      await _outbox._transaction(session, (tx) async {
        if (!_scopeMatches) throw StateError('Attachment scope changed');
        final stored = await tx.findAttachment(current.attachmentId);
        if (stored != null &&
            !stored.terminal &&
            sameJson(stored.toJson(), current.toJson())) {
          await tx.putAttachment(current._retry(
              _outbox._now().add(_outbox.retryPolicy.delayForAttempt(
                  current.attempts,
                  retryAfter: networkFailure!.retryAfter)),
              networkFailure.status));
        }
        if (!_scopeMatches) throw StateError('Attachment scope changed');
      });
    } catch (_) {
      return AttachmentSyncResult(
          _scopeMatches
              ? AttachmentSyncStatus.storageFailed
              : AttachmentSyncStatus.scopeChanged,
          receivedBytes: current.receivedBytes,
          chunksAttempted: chunks);
    }
    return AttachmentSyncResult(networkFailure.status,
        receivedBytes: current.receivedBytes,
        chunksAttempted: chunks,
        transportFailure: networkFailure.kind,
        retryAfter: networkFailure.retryAfter);
  }

  Future<AttachmentProgress> _network(
      Future<AttachmentProgress> Function() call) async {
    try {
      return await call();
    } on FormatException {
      throw const _AttachmentTransferFailure(
          AttachmentSyncStatus.invalidResponse);
    } on UploadTransportException catch (error) {
      throw _AttachmentTransferFailure(AttachmentSyncStatus.transportFailed,
          kind: error.kind, retryAfter: error.retryAfter);
    } catch (_) {
      throw const _AttachmentTransferFailure(
          AttachmentSyncStatus.transportFailed);
    }
  }

  void _verifyProgress(AttachmentRecord current, AttachmentProgress progress,
      {int? expectedEnd}) {
    if (!sameJson(progress.manifest.toJson(), current.manifest.toJson()) ||
        progress.receivedBytes < current.receivedBytes ||
        (expectedEnd != null &&
            progress.state != AttachmentTransferState.rejected &&
            progress.receivedBytes != expectedEnd) ||
        (current.progress?.state == AttachmentTransferState.scanning &&
            progress.state == AttachmentTransferState.receiving)) {
      throw const _AttachmentTransferFailure(
          AttachmentSyncStatus.invalidResponse);
    }
  }

  Future<AttachmentRecord> _commitProgress(SubmissionQueuePersistence session,
          AttachmentRecord current, AttachmentProgress progress) =>
      _outbox._transaction(session, (tx) async {
        if (!_scopeMatches) throw StateError('Attachment scope changed');
        final stored = await tx.findAttachment(current.attachmentId);
        if (stored == null || !sameJson(stored.toJson(), current.toJson())) {
          throw StateError('Attachment changed during upload');
        }
        final next = current._observe(
            progress,
            _outbox._now().add(
                progress.state == AttachmentTransferState.scanning
                    ? scanPollInterval
                    : Duration.zero));
        await tx.putAttachment(next);
        if (!_scopeMatches) throw StateError('Attachment scope changed');
        return next;
      });
}

final class _AttachmentTransferFailure implements Exception {
  final AttachmentSyncStatus status;
  final UploadFailureKind? kind;
  final Duration? retryAfter;
  const _AttachmentTransferFailure(this.status, {this.kind, this.retryAfter});
}
