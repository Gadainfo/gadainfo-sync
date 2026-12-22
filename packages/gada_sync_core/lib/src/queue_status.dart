import 'protocol.dart';
import 'submission_sync.dart';

enum QueuedSubmissionState { pending, accepted, failed }

enum QueueAttemptOutcome {
  awaitingReceipt,
  missingReceipt,
  invalidResponse,
  transportFailed
}

enum QueueBlockReason {
  formUnavailable,
  datasetUnavailable,
  attachmentUnavailable
}

/// One committed, scoped aggregate snapshot. Counts describe current logical
/// records; historical queue operations are excluded. Drafts are independent
/// and can include a correction of an accepted or permanently failed record.
final class SubmissionQueueStatus {
  final DateTime observedAt;
  final int draftCount;
  final int reviewDraftCount;
  final int pendingCommandAcknowledgementCount;
  final int deferredCommandCount;
  final int readyCount;
  final int retryScheduledCount;
  final int blockedCount;
  final int acceptedCount;
  final int failedCount;
  final DateTime? nextAttemptAt;
  final DateTime? nextRetryAt;
  final DateTime? lastAcceptedAt;

  SubmissionQueueStatus(
      {required this.observedAt,
      required this.draftCount,
      required this.reviewDraftCount,
      required this.pendingCommandAcknowledgementCount,
      required this.deferredCommandCount,
      required this.readyCount,
      required this.retryScheduledCount,
      required this.blockedCount,
      required this.acceptedCount,
      required this.failedCount,
      required this.nextAttemptAt,
      required this.nextRetryAt,
      required this.lastAcceptedAt}) {
    if (!observedAt.isUtc ||
        [
          draftCount,
          reviewDraftCount,
          pendingCommandAcknowledgementCount,
          deferredCommandCount,
          readyCount,
          retryScheduledCount,
          blockedCount,
          acceptedCount,
          failedCount
        ].any((count) => count < 0) ||
        reviewDraftCount > draftCount ||
        [nextAttemptAt, nextRetryAt, lastAcceptedAt]
            .any((date) => date != null && !date.isUtc) ||
        (readyCount + retryScheduledCount == 0) != (nextAttemptAt == null) ||
        (retryScheduledCount == 0) != (nextRetryAt == null) ||
        (nextRetryAt != null && !nextRetryAt!.isAfter(observedAt)) ||
        (readyCount > 0 && nextAttemptAt!.isAfter(observedAt)) ||
        (readyCount == 0 && nextAttemptAt != nextRetryAt)) {
      throw ArgumentError('Inconsistent queue status');
    }
  }

  int get pendingCount => readyCount + retryScheduledCount + blockedCount;

  /// Explicitly safe aggregate telemetry. No record or scope identifiers,
  /// answers, receipt text, credentials or arbitrary exceptions are included.
  JsonObject toDiagnostics() => {
        'observedAt': observedAt.toIso8601String(),
        'draftCount': draftCount,
        'reviewDraftCount': reviewDraftCount,
        'pendingCommandAcknowledgementCount':
            pendingCommandAcknowledgementCount,
        'deferredCommandCount': deferredCommandCount,
        'pendingCount': pendingCount,
        'readyCount': readyCount,
        'retryScheduledCount': retryScheduledCount,
        'blockedCount': blockedCount,
        'acceptedCount': acceptedCount,
        'failedCount': failedCount,
        'nextAttemptAt': nextAttemptAt?.toIso8601String(),
        'nextRetryAt': nextRetryAt?.toIso8601String(),
        'lastAcceptedAt': lastAcceptedAt?.toIso8601String(),
      };
}

/// Record-level detail for the bound user's local UI. The last server rejection
/// may contain sensitive text and must never be included in diagnostics.
final class QueuedOperationStatus {
  final String operationId;
  final String clientId;
  final String formId;
  final int formVersion;
  final bool isCurrent;
  final bool payloadPurged;
  final QueuedSubmissionState state;
  final int attempts;
  final DateTime enqueuedAt;
  final DateTime? nextAttemptAt;
  final QueueAttemptOutcome? lastOutcome;
  final UploadFailureKind? transportFailure;
  final QueueBlockReason? blockedBy;
  final SubmissionFailure? lastRejection;

  const QueuedOperationStatus(
      {required this.operationId,
      required this.clientId,
      required this.formId,
      required this.formVersion,
      required this.isCurrent,
      required this.payloadPurged,
      required this.state,
      required this.attempts,
      required this.enqueuedAt,
      this.nextAttemptAt,
      this.lastOutcome,
      this.transportFailure,
      this.blockedBy,
      this.lastRejection});
}

/// A value-free read/watch failure. Reload the durable state after recovery.
final class SubmissionStatusUnavailable implements Exception {
  const SubmissionStatusUnavailable();
  @override
  String toString() => 'Submission synchronization status is unavailable';
}
