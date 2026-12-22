import 'dart:async';

import 'persistent_outbox.dart';
import 'form_catalog.dart';
import 'protocol.dart';
import 'reference_datasets.dart';
import 'submission_sync.dart';

/// One bounded pass reconciles each enabled part of a scope in dependency order.
enum SyncStage {
  forms,
  datasetCatalog,
  datasetItems,
  commands,
  attachments,
  submissions
}

enum SyncStageOutcome { idle, completed, pending, failed }

final class SyncPassResult {
  final Map<SyncStage, SyncStageOutcome> outcomes;
  final bool remoteBacklog;
  final bool interrupted;
  final bool scopeChanged;
  final bool authenticationRequired;
  final Duration? retryAfter;
  const SyncPassResult._(this.outcomes,
      {required this.remoteBacklog,
      required this.interrupted,
      required this.scopeChanged,
      required this.authenticationRequired,
      this.retryAfter});
  bool get hasFailures => outcomes.containsValue(SyncStageOutcome.failed);
  JsonObject toDiagnostics() => {
        'outcomes': outcomes
            .map((stage, outcome) => MapEntry(stage.name, outcome.name)),
        'remoteBacklog': remoteBacklog,
        'interrupted': interrupted,
        'scopeChanged': scopeChanged,
        'authenticationRequired': authenticationRequired,
        'retryAfterMs': retryAfter?.inMilliseconds,
      };
}

/// Owns scoped core coordinators. No Flutter dependency and no network calls
/// until a pass is requested. The application owns the storage lifecycle.
final class SyncPassCoordinator {
  final SubmissionQueuePersistence persistence;
  final SyncScope scope;
  final FormDefinitionTransport? _formTransport;
  final ReferenceDatasetTransport? _datasetTransport;
  final ServerCommandTransport? _commandTransport;
  final AttachmentTransferTransport? _attachmentTransport;
  final SubmissionUploadTransport _submissionTransport;
  final DateTime Function() _clock;
  final int maxDatasetPagesPerPass;
  final Duration requestTimeout;
  late final PersistentSubmissionOutbox outbox;
  late final OfflineFormCatalog forms;
  late final OfflineReferenceDatasets datasets;
  late final SubmissionSyncCoordinator submissions;
  late final ServerCommandCoordinator? commands;
  late final AttachmentSyncCoordinator? attachments;
  final _stages = StreamController<SyncStage?>.broadcast();
  SyncStage? _stage;
  bool _closed = false;
  Future<SyncPassResult>? _inFlight;
  Future<void>? _closing;

  SyncPassCoordinator(
      {required this.persistence,
      required SubmissionUploadTransport submissionTransport,
      FormDefinitionTransport? formTransport,
      ReferenceDatasetTransport? datasetTransport,
      ServerCommandTransport? commandTransport,
      AttachmentTransferTransport? attachmentTransport,
      DateTime Function()? clock,
      SubmissionRetryPolicy? retryPolicy,
      this.requestTimeout = const Duration(seconds: 30),
      this.maxDatasetPagesPerPass = 2,
      int maxAttachmentChunksPerPass = 8,
      int batchSize = 100})
      : scope = persistence.scope,
        _formTransport = formTransport,
        _datasetTransport = datasetTransport,
        _commandTransport = commandTransport,
        _attachmentTransport = attachmentTransport,
        _submissionTransport = submissionTransport,
        _clock = clock ?? DateTime.now {
    if (!scopeMatches ||
        maxDatasetPagesPerPass < 1 ||
        maxDatasetPagesPerPass > maxBatchSize ||
        requestTimeout <= Duration.zero) {
      throw ArgumentError('Invalid synchronization pass configuration');
    }
    outbox = PersistentSubmissionOutbox(
        persistence: persistence, clock: _clock, retryPolicy: retryPolicy);
    forms = OfflineFormCatalog(persistence: persistence);
    datasets = OfflineReferenceDatasets(persistence: persistence);
    submissions = SubmissionSyncCoordinator(
        outbox: outbox,
        transport: submissionTransport,
        batchSize: batchSize,
        requestTimeout: requestTimeout);
    commands = commandTransport == null
        ? null
        : ServerCommandCoordinator(
            outbox: outbox,
            transport: commandTransport,
            batchSize: batchSize,
            requestTimeout: requestTimeout);
    attachments = attachmentTransport == null
        ? null
        : AttachmentSyncCoordinator(
            outbox: outbox,
            transport: attachmentTransport,
            maxChunksPerPass: maxAttachmentChunksPerPass,
            requestTimeout: requestTimeout);
  }

  bool get scopeMatches =>
      persistence.scope == scope &&
      _submissionTransport.scope == scope &&
      (_formTransport == null || _formTransport.scope == scope) &&
      (_datasetTransport == null || _datasetTransport.scope == scope) &&
      (_commandTransport == null || _commandTransport.scope == scope) &&
      (_attachmentTransport == null || _attachmentTransport.scope == scope);
  DateTime _now() => _clock().toUtc();
  Stream<void> get changes => persistence.changes;
  SyncStage? get activeStage => _stage;
  Stream<SyncStage?> watchStage() => Stream.multi((controller) {
        final sub =
            _stages.stream.listen(controller.add, onDone: controller.close);
        controller.onCancel = sub.cancel;
        controller.add(_stage);
      }, isBroadcast: true);

  void _setStage(SyncStage? stage) {
    _stage = stage;
    if (!_stages.isClosed) _stages.add(stage);
  }

  /// Earliest eligible local upload, scan poll, dataset page or receipt flush.
  /// Disabled capabilities do not cause repeated wakeups.
  Future<DateTime?> nextLocalWorkAt() async {
    if (_closed || !scopeMatches) {
      throw StateError('Synchronization scope unavailable');
    }
    return persistence.transaction((tx) async {
      if (_closed || !scopeMatches) {
        throw StateError('Synchronization scope unavailable');
      }
      final now = _now();
      final submissionDue = await tx.nextPendingAttemptAt();
      final attachmentDue =
          attachments == null ? null : await tx.nextAttachmentAttemptAt();
      final times = <DateTime>[
        if (_datasetTransport != null &&
            (await tx.readRequiredIncompleteVersions(1)).isNotEmpty)
          now,
        if (commands != null &&
            (await tx.readPendingCommandReceipts(1)).isNotEmpty)
          now,
        if (submissionDue != null) submissionDue,
        if (attachmentDue != null) attachmentDue,
      ];
      if (_closed || !scopeMatches) {
        throw StateError('Synchronization scope unavailable');
      }
      times.sort();
      return times.isEmpty ? null : times.first;
    });
  }

  /// Refresh definitions and pull commands on remote polling passes. Local-only
  /// passes drain due attachments, receipts, dataset dependencies and responses.
  /// A lifecycle predicate prevents starting further stages after suspension.
  Future<SyncPassResult> runOnce(
      {bool refreshRemote = true, bool Function()? canContinue}) {
    if (_closed) {
      return Future.error(
          StateError('Synchronization pass coordinator closed'));
    }
    return _inFlight ??=
        Future<SyncPassResult>.microtask(() => _run(refreshRemote, canContinue))
            .whenComplete(() {
      _inFlight = null;
      _setStage(null);
    });
  }

  Future<SyncPassResult> _run(
      bool refreshRemote, bool Function()? canContinue) async {
    final outcomes = <SyncStage, SyncStageOutcome>{};
    var scopeChanged = false;
    var interrupted = false;
    var backlog = false;
    var authenticationRequired = false;
    Duration? retryAfter;
    void noteFailure(UploadFailureKind? kind, Duration? retry) {
      if (kind == UploadFailureKind.authentication) {
        authenticationRequired = true;
      }
      if (retry != null && (retryAfter == null || retry > retryAfter!)) {
        retryAfter = retry;
      }
    }

    bool allowed() {
      if (!scopeMatches) scopeChanged = true;
      if (_closed || !(canContinue?.call() ?? true)) interrupted = true;
      return !scopeChanged &&
          !interrupted &&
          !authenticationRequired &&
          (retryAfter == null || retryAfter == Duration.zero);
    }

    Future<T?> attempt<T>(SyncStage stage, Future<T> Function() action) async {
      if (!allowed()) return null;
      _setStage(stage);
      try {
        final result = await action();
        outcomes[stage] = SyncStageOutcome.completed;
        return result;
      } on UploadTransportException catch (error) {
        noteFailure(error.kind, error.retryAfter);
        outcomes[stage] = SyncStageOutcome.failed;
        return null;
      } catch (_) {
        outcomes[stage] = SyncStageOutcome.failed;
        return null;
      } finally {
        allowed();
      }
    }

    final formTransport = _formTransport;
    final datasetTransport = _datasetTransport;
    if (refreshRemote && formTransport != null) {
      final result = await attempt(SyncStage.forms,
          () => forms.syncOnce(formTransport, timeout: requestTimeout));
      if (result?.hasMore == true) backlog = true;
    }
    if (refreshRemote && datasetTransport != null) {
      final result = await attempt(
          SyncStage.datasetCatalog,
          () => datasets.syncChangesOnce(datasetTransport,
              timeout: requestTimeout));
      if (result?.hasMore == true) backlog = true;
    }
    if (datasetTransport != null) {
      final count = await attempt(SyncStage.datasetItems, () async {
        final needed = await datasets.listRequiredIncomplete(
            limit: maxDatasetPagesPerPass);
        var completed = 0;
        for (final version in needed) {
          if (!allowed()) break;
          await datasets.syncVersionOnce(datasetTransport,
              version.manifest.datasetId, version.manifest.version,
              timeout: requestTimeout);
          completed++;
        }
        return completed;
      });
      if (count == 0) outcomes[SyncStage.datasetItems] = SyncStageOutcome.idle;
    }
    final commandCoordinator = commands;
    if (commandCoordinator != null) {
      final result = await attempt(SyncStage.commands, () async {
        if (!refreshRemote &&
            (await outbox.readStatus()).pendingCommandAcknowledgementCount ==
                0) {
          return null;
        }
        if (!allowed()) return null;
        return commandCoordinator.syncOnce(pullCommands: refreshRemote);
      });
      if (result != null) {
        noteFailure(result.pull.transportFailure, result.pull.retryAfter);
        noteFailure(result.acknowledgements.transportFailure,
            result.acknowledgements.retryAfter);
        final statuses = [result.pull.status, result.acknowledgements.status];
        if (statuses.contains(CommandSyncStatus.scopeChanged)) {
          scopeChanged = true;
        }
        if (statuses.any((status) =>
            status != CommandSyncStatus.completed &&
            status != CommandSyncStatus.idle)) {
          outcomes[SyncStage.commands] = SyncStageOutcome.failed;
        } else if (result.pull.status == CommandSyncStatus.idle &&
            result.acknowledgements.status == CommandSyncStatus.idle) {
          outcomes[SyncStage.commands] = SyncStageOutcome.idle;
        }
        if (result.pull.receivedCount == commandCoordinator.batchSize &&
            result.pull.deferredCount < result.pull.receivedCount) {
          backlog = true;
        }
      } else if (outcomes[SyncStage.commands] == SyncStageOutcome.completed) {
        outcomes[SyncStage.commands] = SyncStageOutcome.idle;
      }
    }
    final attachmentCoordinator = attachments;
    if (attachmentCoordinator != null) {
      final result =
          await attempt(SyncStage.attachments, attachmentCoordinator.syncOnce);
      if (result != null) {
        noteFailure(result.transportFailure, result.retryAfter);
        if (result.status == AttachmentSyncStatus.scopeChanged) {
          scopeChanged = true;
        }
        outcomes[SyncStage.attachments] = switch (result.status) {
          AttachmentSyncStatus.idle => SyncStageOutcome.idle,
          AttachmentSyncStatus.progressed ||
          AttachmentSyncStatus.scanning =>
            SyncStageOutcome.pending,
          AttachmentSyncStatus.accepted ||
          AttachmentSyncStatus.rejected =>
            SyncStageOutcome.completed,
          _ => SyncStageOutcome.failed,
        };
      }
    }
    final submitted =
        await attempt(SyncStage.submissions, submissions.syncOnce);
    if (submitted != null) {
      noteFailure(submitted.transportFailure, submitted.retryAfter);
      if (submitted.status == SubmissionSyncStatus.scopeChanged) {
        scopeChanged = true;
      }
      outcomes[SyncStage.submissions] = switch (submitted.status) {
        SubmissionSyncStatus.idle => SyncStageOutcome.idle,
        SubmissionSyncStatus.completed => SyncStageOutcome.completed,
        _ => SyncStageOutcome.failed,
      };
    }
    allowed();
    return SyncPassResult._(Map.unmodifiable(outcomes),
        remoteBacklog: backlog,
        interrupted: interrupted,
        scopeChanged: scopeChanged,
        authenticationRequired: authenticationRequired,
        retryAfter: retryAfter);
  }

  Future<void> close() => _closing ??= _close();
  Future<void> _close() async {
    _closed = true;
    try {
      await _inFlight;
    } finally {
      await submissions.close();
      await commands?.close();
      await attachments?.close();
      unawaited(_stages.close());
    }
  }
}
