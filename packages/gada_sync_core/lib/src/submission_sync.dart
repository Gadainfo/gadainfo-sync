import 'dart:async';

import 'protocol.dart';

/// An authenticated collection context. The backend derives authorization from
/// credentials bound to this scope; these identifiers alone grant no access.
final class SyncScope {
  final String backendId;
  final String organizationId;
  final String principalId;
  final String installationId;

  SyncScope({
    required this.backendId,
    required this.organizationId,
    required this.principalId,
    required this.installationId,
  }) {
    if ([backendId, organizationId, principalId, installationId]
        .any((id) => id.trim().isEmpty)) {
      throw ArgumentError('Synchronization scope IDs must be nonempty');
    }
  }

  @override
  bool operator ==(Object other) =>
      other is SyncScope &&
      backendId == other.backendId &&
      organizationId == other.organizationId &&
      principalId == other.principalId &&
      installationId == other.installationId;

  @override
  int get hashCode =>
      Object.hash(backendId, organizationId, principalId, installationId);
}

/// A storage adapter bound to exactly one collection context.
abstract interface class SubmissionOutbox {
  SyncScope get scope;

  /// Serialize upload sessions for the same scope and backing store, including
  /// when more than one coordinator or process is active. The adapter must
  /// recover abandoned sessions after process termination and reject stale
  /// session writes if ownership is lost. Release ownership on all outcomes.
  /// The exclusive upload session is separate from a database write
  /// transaction: queued reads and receipt commits must complete locally while
  /// network I/O takes place outside the write transaction.
  Future<T> withUploadSession<T>(
    Future<T> Function(SubmissionUploadSession session) action,
  );
}

/// Exclusive access to upload-ready operations within one scoped outbox.
abstract interface class SubmissionUploadSession {
  SyncScope get scope;

  /// Return at most [limit] ready, already persisted and immutable operations.
  /// Drafts, accepted operations and permanent failures are excluded. Any
  /// retry eligibility and deterministic queue ordering belong to the store.
  Future<List<SubmissionUpload>> readPending({required int limit});

  /// In one atomic local transaction, verify the session and the immutable
  /// requested operations still match the queued records. Persist accepted
  /// receipts, retain failed records with rejection details, and leave missing
  /// receipts pending. A retryable rejection remains eligible under the store's
  /// retry policy; a permanent rejection requires explicit recovery. Commit
  /// before returning. If the adapter cannot confirm the transaction outcome,
  /// throw and allow the coordinator to read durable state on its next pass.
  Future<void> applyReceipts(
    SubmissionBatch batch,
    ReconciledReceipts receipts,
  );
}

/// Optional capability for adapters that persist retry schedules. A durable
/// adapter reserves an attempt in [SubmissionUploadSession.readPending] before
/// network I/O. This callback records a completed but unconfirmed attempt and
/// honors any server retry hint. The reservation survives interrupted calls.
abstract interface class RetryAwareSubmissionUploadSession
    implements SubmissionUploadSession {
  Future<void> recordAttemptFailure(
    SubmissionBatch batch, {
    required SubmissionSyncStatus status,
    UploadFailureKind? transportFailure,
    Duration? retryAfter,
  });
}

/// A transport bound to credentials for one synchronization context.
abstract interface class SubmissionUploadTransport {
  SyncScope get scope;

  /// Submit the exact batch and decode the server reply with
  /// [SubmissionReceipts.fromJson]. The adapter must enforce the timeout and
  /// settle its own request before completing or throwing. A server may still
  /// have committed after a lost reply; retrying the original operation IDs is
  /// how the SDK recovers. Translate known transport problems into
  /// [UploadTransportException], and malformed JSON/receipts into
  /// [FormatException]. Never switch credentials to another scope in flight.
  Future<SubmissionReceipts> upload(
    SubmissionBatch batch, {
    required Duration timeout,
  });
}

/// Value-free transport failure categories for scheduling and UI feedback.
enum UploadFailureKind {
  network,
  timeout,
  authentication,
  throttled,
  server,
  unknown,
}

/// An exception an adapter can return for a known request failure. It contains
/// no response body, credentials or submitted data.
final class UploadTransportException implements Exception {
  final UploadFailureKind kind;
  final Duration? retryAfter;

  UploadTransportException(this.kind, {this.retryAfter}) {
    if (retryAfter?.isNegative ?? false) {
      throw ArgumentError.value(
          retryAfter, 'retryAfter', 'Must be nonnegative');
    }
  }
}

enum SubmissionSyncStatus {
  idle,
  completed,
  transportFailed,
  invalidResponse,
  storageFailed,
  scopeChanged,
}

/// One bounded synchronization pass. Receipts are exposed only after the
/// store confirms their atomic application. A failed pass cannot be used as
/// evidence that a submission was accepted or that it can be deleted.
final class SubmissionSyncResult {
  final SubmissionSyncStatus status;
  final int attemptedCount;
  final ReconciledReceipts? receipts;
  final UploadFailureKind? transportFailure;
  final Duration? retryAfter;

  const SubmissionSyncResult._(
    this.status, {
    this.attemptedCount = 0,
    this.receipts,
    this.transportFailure,
    this.retryAfter,
  });

  int get acceptedCount => receipts?.accepted.length ?? 0;
  int get rejectedCount => receipts?.rejected.length ?? 0;

  /// Operations whose acknowledgement was not confirmed in this pass. On a
  /// storage failure, durable state must be read again on the next pass.
  int get unacknowledgedCount =>
      receipts?.unacknowledgedOperationIds.length ?? attemptedCount;
}

enum SubmissionSyncPhase {
  idle,
  waitingForStorage,
  uploading,
  committingReceipts,
  recordingFailure
}

/// A value-free summary of the latest completed pass. Confirmed receipts are
/// available separately through the normal synchronization result and queue.
final class SubmissionPassSummary {
  final SubmissionSyncStatus status;
  final int attemptedCount;
  final int acceptedCount;
  final int rejectedCount;
  final int unacknowledgedCount;
  final UploadFailureKind? transportFailure;
  final Duration? retryAfter;

  SubmissionPassSummary._(SubmissionSyncResult result)
      : status = result.status,
        attemptedCount = result.attemptedCount,
        acceptedCount = result.acceptedCount,
        rejectedCount = result.rejectedCount,
        unacknowledgedCount = result.unacknowledgedCount,
        transportFailure = result.transportFailure,
        retryAfter = result.retryAfter;

  JsonObject toDiagnostics() => {
        'status': status.name,
        'attemptedCount': attemptedCount,
        'acceptedCount': acceptedCount,
        'rejectedCount': rejectedCount,
        'unacknowledgedCount': unacknowledgedCount,
        'transportFailure': transportFailure?.name,
        'retryAfterMs': retryAfter?.inMilliseconds,
      };
}

/// Transient activity for this coordinator instance, independent of the durable
/// scoped queue snapshot. No payloads, identifiers or receipt text are exposed.
final class SubmissionSyncActivity {
  final SubmissionSyncPhase phase;
  final int inProgressCount;
  final SubmissionPassSummary? lastPass;

  const SubmissionSyncActivity._(
      this.phase, this.inProgressCount, this.lastPass);
  bool get isSyncing => phase != SubmissionSyncPhase.idle;

  JsonObject toDiagnostics() => {
        'phase': phase.name,
        'inProgressCount': inProgressCount,
        'lastPass': lastPass?.toDiagnostics()
      };
}

/// Coordinates one bounded upload pass at a time using replaceable adapters.
/// Concurrent triggers on this coordinator share the same future. The outbox
/// additionally serializes independent coordinators using the same store.
/// Applications schedule additional passes for remaining work and retries.
final class SubmissionSyncCoordinator {
  final SubmissionOutbox _outbox;
  final SubmissionUploadTransport _transport;
  final SyncScope scope;
  final int batchSize;
  final Duration requestTimeout;
  Future<SubmissionSyncResult>? _inFlight;
  final _activityChanges = StreamController<SubmissionSyncActivity>.broadcast();
  SubmissionSyncActivity _activity =
      const SubmissionSyncActivity._(SubmissionSyncPhase.idle, 0, null);
  bool _closed = false;
  Future<void>? _closing;

  SubmissionSyncCoordinator({
    required SubmissionOutbox outbox,
    required SubmissionUploadTransport transport,
    this.batchSize = 100,
    this.requestTimeout = const Duration(seconds: 30),
  })  : _outbox = outbox,
        _transport = transport,
        scope = outbox.scope {
    if (transport.scope != scope) {
      throw ArgumentError('Outbox and transport must have the same scope');
    }
    if (batchSize < 1 || batchSize > maxBatchSize) {
      throw RangeError.range(batchSize, 1, maxBatchSize, 'batchSize');
    }
    if (requestTimeout <= Duration.zero) {
      throw ArgumentError.value(
          requestTimeout, 'requestTimeout', 'Must be positive');
    }
  }

  bool get isSyncing => _inFlight != null;
  SubmissionSyncActivity get activity => _activity;

  /// Observe the current phase immediately and subsequent phase transitions.
  /// Each listener sees current activity even when joining an active pass.
  Stream<SubmissionSyncActivity> watchActivity() => Stream.multi((controller) {
        final subscription = _activityChanges.stream
            .listen(controller.add, onDone: controller.close);
        controller.onCancel = subscription.cancel;
        controller.add(_activity);
      }, isBroadcast: true);

  void _setPhase(SubmissionSyncPhase phase,
      {int count = 0, SubmissionPassSummary? summary}) {
    _activity =
        SubmissionSyncActivity._(phase, count, summary ?? _activity.lastPass);
    if (!_activityChanges.isClosed) _activityChanges.add(_activity);
  }

  Future<SubmissionSyncResult> syncOnce() {
    if (_closed) {
      return Future.error(StateError('Synchronization coordinator is closed'));
    }
    final running = _inFlight;
    if (running != null) return running;
    // Schedule after recording the single-flight future, including when an
    // adapter invokes its callback synchronously.
    final future = Future<SubmissionSyncResult>.microtask(_run).then((result) {
      _inFlight = null;
      _setPhase(SubmissionSyncPhase.idle,
          summary: SubmissionPassSummary._(result));
      return result;
    });
    _inFlight = future;
    _setPhase(SubmissionSyncPhase.waitingForStorage);
    return future;
  }

  /// Stop accepting new work and let an existing bounded pass settle. This
  /// does not cancel its transport. Activity listeners receive stream closure.
  Future<void> close() => _closing ??= _close();

  Future<void> _close() async {
    _closed = true;
    await _inFlight;
    unawaited(_activityChanges.close());
  }

  bool _scopeMatches(SubmissionUploadSession session) =>
      scope == _outbox.scope &&
      scope == _transport.scope &&
      scope == session.scope;

  Future<SubmissionSyncResult> _unconfirmed(
    SubmissionUploadSession session,
    SubmissionBatch batch,
    SubmissionSyncStatus status, {
    UploadFailureKind? transportFailure,
    Duration? retryAfter,
  }) async {
    final attemptedCount = batch.submissions.length;
    if (!_scopeMatches(session)) {
      return SubmissionSyncResult._(SubmissionSyncStatus.scopeChanged,
          attemptedCount: attemptedCount);
    }
    if (session is RetryAwareSubmissionUploadSession) {
      _setPhase(SubmissionSyncPhase.recordingFailure, count: attemptedCount);
      await session.recordAttemptFailure(batch,
          status: status,
          transportFailure: transportFailure,
          retryAfter: retryAfter);
    }
    return SubmissionSyncResult._(status,
        attemptedCount: attemptedCount,
        transportFailure: transportFailure,
        retryAfter: retryAfter);
  }

  Future<SubmissionSyncResult> _run() async {
    var attemptedCount = 0;
    try {
      if (_outbox.scope != scope || _transport.scope != scope) {
        return const SubmissionSyncResult._(SubmissionSyncStatus.scopeChanged);
      }
      return await _outbox.withUploadSession((session) async {
        if (!_scopeMatches(session)) {
          return const SubmissionSyncResult._(
              SubmissionSyncStatus.scopeChanged);
        }
        final pending = await session.readPending(limit: batchSize);
        if (!_scopeMatches(session)) {
          return const SubmissionSyncResult._(
              SubmissionSyncStatus.scopeChanged);
        }
        if (pending.isEmpty) {
          return const SubmissionSyncResult._(SubmissionSyncStatus.idle);
        }
        if (pending.length > batchSize) {
          throw StateError('Storage adapter exceeded the requested batch size');
        }
        final batch = SubmissionBatch.fromSubmissions(pending);
        attemptedCount = batch.submissions.length;
        final ReconciledReceipts verified;
        _setPhase(SubmissionSyncPhase.uploading, count: attemptedCount);
        try {
          final reply = await _transport.upload(batch, timeout: requestTimeout);
          verified = reply.reconcile(batch);
        } on FormatException {
          return await _unconfirmed(
              session, batch, SubmissionSyncStatus.invalidResponse);
        } on UploadTransportException catch (error) {
          return await _unconfirmed(
              session, batch, SubmissionSyncStatus.transportFailed,
              transportFailure: error.kind, retryAfter: error.retryAfter);
        } on TimeoutException {
          return await _unconfirmed(
              session, batch, SubmissionSyncStatus.transportFailed,
              transportFailure: UploadFailureKind.timeout);
        } catch (_) {
          return await _unconfirmed(
              session, batch, SubmissionSyncStatus.transportFailed,
              transportFailure: UploadFailureKind.unknown);
        }
        if (!_scopeMatches(session)) {
          return SubmissionSyncResult._(SubmissionSyncStatus.scopeChanged,
              attemptedCount: attemptedCount);
        }
        _setPhase(SubmissionSyncPhase.committingReceipts,
            count: attemptedCount);
        await session.applyReceipts(batch, verified);
        // The storage transaction succeeded, but a caller changing account
        // during that transaction must not receive another account's receipts.
        if (!_scopeMatches(session)) {
          return SubmissionSyncResult._(SubmissionSyncStatus.scopeChanged,
              attemptedCount: attemptedCount);
        }
        return SubmissionSyncResult._(SubmissionSyncStatus.completed,
            attemptedCount: attemptedCount, receipts: verified);
      });
    } catch (_) {
      // A store may have lost the confirmation of its commit. Never report
      // accepted receipts until the outcome is confirmed by the store.
      return SubmissionSyncResult._(SubmissionSyncStatus.storageFailed,
          attemptedCount: attemptedCount);
    }
  }
}
