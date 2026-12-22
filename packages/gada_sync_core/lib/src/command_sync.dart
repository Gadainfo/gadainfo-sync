part of 'persistent_outbox.dart';

/// An authenticated transport bound to one installation and principal. Adapters
/// enforce deadlines, response limits and durable server acknowledgement. A
/// deferred command can be redelivered with the same immutable content.
abstract interface class ServerCommandTransport {
  SyncScope get scope;
  Future<CommandBatch> downloadCommands(
      {required int limit, required Duration timeout});
  Future<CommandReceiptAcknowledgements> acknowledgeCommands(
      CommandReceipts receipts,
      {required Duration timeout});
}

enum CommandSyncStatus {
  idle,
  completed,
  transportFailed,
  invalidResponse,
  storageFailed,
  scopeChanged
}

final class CommandPullResult {
  final CommandSyncStatus status;
  final int receivedCount;
  final int appliedCount;
  final int alreadyAppliedCount;
  final int deferredCount;
  final int rejectedCount;
  final UploadFailureKind? transportFailure;
  final Duration? retryAfter;

  const CommandPullResult._(this.status,
      {this.receivedCount = 0,
      this.appliedCount = 0,
      this.alreadyAppliedCount = 0,
      this.deferredCount = 0,
      this.rejectedCount = 0,
      this.transportFailure,
      this.retryAfter});

  factory CommandPullResult._committed(List<CommandReceipt> receipts) =>
      CommandPullResult._(
          receipts.isEmpty
              ? CommandSyncStatus.idle
              : CommandSyncStatus.completed,
          receivedCount: receipts.length,
          appliedCount: receipts
              .where(
                  (receipt) => receipt.status == CommandReceiptStatus.applied)
              .length,
          alreadyAppliedCount: receipts
              .where((receipt) =>
                  receipt.status == CommandReceiptStatus.alreadyApplied)
              .length,
          deferredCount: receipts
              .where(
                  (receipt) => receipt.status == CommandReceiptStatus.deferred)
              .length,
          rejectedCount: receipts
              .where(
                  (receipt) => receipt.status == CommandReceiptStatus.rejected)
              .length);
}

final class CommandAcknowledgementResult {
  final CommandSyncStatus status;
  final int attemptedCount;
  final int confirmedCount;
  final UploadFailureKind? transportFailure;
  final Duration? retryAfter;
  const CommandAcknowledgementResult._(this.status,
      {this.attemptedCount = 0,
      this.confirmedCount = 0,
      this.transportFailure,
      this.retryAfter});
}

final class CommandSyncResult {
  final CommandPullResult pull;
  final CommandAcknowledgementResult acknowledgements;
  const CommandSyncResult._(this.pull, this.acknowledgements);

  /// Aggregate telemetry without record IDs, review text or payloads.
  JsonObject toDiagnostics() => {
        'pullStatus': pull.status.name,
        'receivedCount': pull.receivedCount,
        'appliedCount': pull.appliedCount,
        'alreadyAppliedCount': pull.alreadyAppliedCount,
        'deferredCount': pull.deferredCount,
        'rejectedCount': pull.rejectedCount,
        'pullTransportFailure': pull.transportFailure?.name,
        'pullRetryAfterMs': pull.retryAfter?.inMilliseconds,
        'acknowledgementStatus': acknowledgements.status.name,
        'acknowledgementAttemptedCount': acknowledgements.attemptedCount,
        'acknowledgementConfirmedCount': acknowledgements.confirmedCount,
        'acknowledgementTransportFailure':
            acknowledgements.transportFailure?.name,
        'acknowledgementRetryAfterMs':
            acknowledgements.retryAfter?.inMilliseconds,
      };
}

enum CommandSyncPhase {
  idle,
  downloading,
  applying,
  readingReceipts,
  acknowledging,
  committingAcknowledgements
}

/// Transient activity for one command coordinator. Durable outcomes are read
/// from the scoped outbox, including after the process restarts.
final class CommandSyncActivity {
  final CommandSyncPhase phase;
  final CommandSyncResult? lastPass;
  const CommandSyncActivity._(this.phase, this.lastPass);
  bool get isSyncing => phase != CommandSyncPhase.idle;
  JsonObject toDiagnostics() => {
        'phase': phase.name,
        'lastPass': lastPass?.toDiagnostics(),
      };
}

/// Download a bounded batch and flush a bounded set of pending acknowledgements.
/// Receipt delivery is attempted even when download fails. Local effects and
/// outcome commits are atomic across concurrent coordinators.
final class ServerCommandCoordinator {
  final PersistentSubmissionOutbox _outbox;
  final ServerCommandTransport _transport;
  final SyncScope scope;
  final int batchSize;
  final Duration requestTimeout;
  Future<CommandSyncResult>? _inFlight;
  final _activityChanges = StreamController<CommandSyncActivity>.broadcast();
  CommandSyncActivity _activity =
      const CommandSyncActivity._(CommandSyncPhase.idle, null);
  bool _closed = false;
  Future<void>? _closing;

  ServerCommandCoordinator(
      {required PersistentSubmissionOutbox outbox,
      required ServerCommandTransport transport,
      this.batchSize = 100,
      this.requestTimeout = const Duration(seconds: 30)})
      : _outbox = outbox,
        _transport = transport,
        scope = outbox.scope {
    if (transport.scope != scope) {
      throw ArgumentError('Command transport and outbox scope must match');
    }
    if (batchSize < 1 || batchSize > maxBatchSize) {
      throw RangeError.range(batchSize, 1, maxBatchSize);
    }
    if (requestTimeout <= Duration.zero) {
      throw ArgumentError.value(requestTimeout, 'requestTimeout');
    }
  }

  bool get _scopeMatches =>
      scope == _outbox._store.scope && scope == _transport.scope;

  void _assertScope() {
    if (!_scopeMatches) throw StateError('Command scope changed');
  }

  CommandSyncActivity get activity => _activity;

  Stream<CommandSyncActivity> watchActivity() => Stream.multi((controller) {
        final subscription = _activityChanges.stream
            .listen(controller.add, onDone: controller.close);
        controller.onCancel = subscription.cancel;
        controller.add(_activity);
      }, isBroadcast: true);

  void _setPhase(CommandSyncPhase phase, {CommandSyncResult? result}) {
    _activity = CommandSyncActivity._(phase, result ?? _activity.lastPass);
    if (!_activityChanges.isClosed) _activityChanges.add(_activity);
  }

  Future<CommandSyncResult> syncOnce({bool pullCommands = true}) {
    if (_closed) {
      return Future.error(StateError('Command coordinator is closed'));
    }
    final running = _inFlight;
    if (running != null) return running;
    final future = Future<CommandSyncResult>.microtask(() async {
      final pull = pullCommands
          ? await _pull()
          : const CommandPullResult._(CommandSyncStatus.idle);
      final acknowledgements = (pull.transportFailure ==
                  UploadFailureKind.authentication ||
              (pull.retryAfter != null && pull.retryAfter! > Duration.zero))
          ? CommandAcknowledgementResult._(CommandSyncStatus.transportFailed,
              transportFailure: pull.transportFailure,
              retryAfter: pull.retryAfter)
          : await _acknowledge();
      return CommandSyncResult._(pull, acknowledgements);
    }).then((result) {
      _setPhase(CommandSyncPhase.idle, result: result);
      return result;
    }).whenComplete(() => _inFlight = null);
    _inFlight = future;
    _setPhase(pullCommands
        ? CommandSyncPhase.downloading
        : CommandSyncPhase.readingReceipts);
    return future;
  }

  /// Prevent new passes and allow an active bounded pass to settle.
  /// The transport adapter remains responsible for deadlines and scope fencing.
  Future<void> close() => _closing ??= _close();

  Future<void> _close() async {
    _closed = true;
    try {
      await _inFlight;
    } finally {
      unawaited(_activityChanges.close());
    }
  }

  Future<CommandPullResult> _pull() async {
    if (!_scopeMatches) {
      return const CommandPullResult._(CommandSyncStatus.scopeChanged);
    }
    final CommandBatch batch;
    try {
      batch = await _transport.downloadCommands(
          limit: batchSize, timeout: requestTimeout);
      if (!_scopeMatches) {
        return const CommandPullResult._(CommandSyncStatus.scopeChanged);
      }
      if (batch.commands.length > batchSize) {
        throw const FormatException('Command response exceeds requested limit');
      }
    } on FormatException {
      return const CommandPullResult._(CommandSyncStatus.invalidResponse);
    } on UploadTransportException catch (error) {
      return _scopeMatches
          ? CommandPullResult._(CommandSyncStatus.transportFailed,
              transportFailure: error.kind, retryAfter: error.retryAfter)
          : const CommandPullResult._(CommandSyncStatus.scopeChanged);
    } catch (_) {
      return CommandPullResult._(_scopeMatches
          ? CommandSyncStatus.transportFailed
          : CommandSyncStatus.scopeChanged);
    }
    if (batch.commands.isEmpty) {
      return const CommandPullResult._(CommandSyncStatus.idle);
    }
    _setPhase(CommandSyncPhase.applying);
    try {
      final receipts = await _outbox._transaction(_outbox._store, (tx) async {
        _assertScope();
        final outcomes = <CommandReceipt>[];
        // Validate and enrich older ledger entries before withdrawals in this
        // batch are evaluated. Never execute a target to discover its address.
        final byId = {
          for (final command in batch.commands) command.commandId: command
        };
        for (final command in batch.commands) {
          final stored = await tx.findCommand(command.commandId);
          if (stored != null && stored.address == null) {
            if (stored.digest != commandDigest(command)) {
              throw const FormatException(
                  'Command ID has different immutable content');
            }
            await tx.putCommand(CommandLedgerEntry(
                digest: stored.digest,
                address: command.address,
                receipt: stored.receipt,
                pendingAcknowledgement: stored.pendingAcknowledgement,
                updatedAt: stored.updatedAt));
          }
        }
        // A withdrawal delivered in the same batch must win over its target.
        for (final command in [
          ...batch.commands.where(
              (item) => item.action == ServerCommandAction.cancelCommand),
          ...batch.commands.where(
              (item) => item.action != ServerCommandAction.cancelCommand),
        ]) {
          final target = byId[command.targetCommandId];
          if (target != null &&
              !sameJson(target.address.toJson(),
                  command.cancellationTarget!.toJson())) {
            throw const FormatException(
                'Cancellation target differs from command in batch');
          }
          outcomes.add(await _applyCommand(tx, command));
        }
        _assertScope();
        return outcomes;
      });
      if (!_scopeMatches) {
        return const CommandPullResult._(CommandSyncStatus.scopeChanged);
      }
      return CommandPullResult._committed(receipts);
    } on FormatException {
      return const CommandPullResult._(CommandSyncStatus.invalidResponse);
    } catch (_) {
      return CommandPullResult._(_scopeMatches
          ? CommandSyncStatus.storageFailed
          : CommandSyncStatus.scopeChanged);
    }
  }

  Future<CommandReceipt> _applyCommand(
      SubmissionQueueTransaction tx, ServerCommand command) async {
    final digest = commandDigest(command);
    final previous = await tx.findCommand(command.commandId);
    if (previous != null &&
        ((previous.digest != null && previous.digest != digest) ||
            (previous.address != null &&
                !sameJson(
                    previous.address!.toJson(), command.address.toJson())))) {
      throw const FormatException('Command ID has different immutable content');
    }
    final CommandReceipt receipt;
    if (previous != null &&
        previous.receipt.status != CommandReceiptStatus.deferred) {
      if (previous.pendingAcknowledgement &&
          previous.digest != null &&
          previous.address != null) {
        return previous.receipt;
      }
      receipt = previous.receipt.status == CommandReceiptStatus.applied &&
              !previous.pendingAcknowledgement
          ? _receipt(command, 'already_applied')
          : previous.receipt;
    } else {
      receipt = await _execute(tx, command);
    }
    await tx.putCommand(CommandLedgerEntry(
        digest: digest,
        address: command.address,
        receipt: receipt,
        pendingAcknowledgement: true,
        updatedAt: _outbox._now()));
    return receipt;
  }

  Future<CommandReceipt> _cancelCommand(
      SubmissionQueueTransaction tx, ServerCommand command) async {
    final targetId = command.targetCommandId!;
    final targetAddress = command.cancellationTarget!;
    final previous = await tx.findCommand(targetId);
    if (previous != null) {
      if (previous.address == null) {
        if (previous.receipt.status != CommandReceiptStatus.deferred) {
          return _receipt(command, 'rejected', code: 'target_already_resolved');
        }
        // An older ledger lacks the address. Wait for its immutable command
        // to be redelivered before validating a withdrawal.
        return _receipt(command, 'deferred',
            code: 'target_identity_unavailable');
      }
      if (!sameJson(previous.address!.toJson(), targetAddress.toJson())) {
        return _receipt(command, 'rejected', code: 'target_identity_mismatch');
      }
      if (previous.receipt.status != CommandReceiptStatus.deferred) {
        if (previous.toStatus().cancelled) return _receipt(command, 'applied');
        return _receipt(command, 'rejected', code: 'target_already_resolved');
      }
    }
    if ((await tx.findDraftForClient(command.clientId))
                ?.correction
                ?.commandId ==
            targetId ||
        (await tx.findCurrent(command.clientId))?.correction?.commandId ==
            targetId) {
      return _receipt(command, 'rejected', code: 'target_already_resolved');
    }
    await tx.putCommand(CommandLedgerEntry(
        digest: previous?.digest,
        address: targetAddress,
        receipt: CommandReceipt.fromJson({
          'commandId': targetId,
          'status': 'rejected',
          'code': 'command_cancelled',
        }),
        pendingAcknowledgement: true,
        updatedAt: _outbox._now()));
    return _receipt(command, 'applied');
  }

  CommandReceipt _receipt(ServerCommand command, String status,
          {String? code}) =>
      CommandReceipt.fromJson({
        'commandId': command.commandId,
        'status': status,
        if (code != null) 'code': code
      });

  Future<CommandReceipt> _execute(
      SubmissionQueueTransaction tx, ServerCommand command) async {
    if (command.action == ServerCommandAction.cancelCommand) {
      return _cancelCommand(tx, command);
    }
    final current = await tx.findCurrent(command.clientId);
    if (current != null && current.state != QueuedSubmissionState.accepted) {
      return _receipt(command, 'deferred', code: 'local_work_pending');
    }
    if (current != null) {
      final receipt = current.receipt!;
      if (receipt.submissionId != command.submissionId) {
        return _receipt(command, 'rejected',
            code: 'submission_identity_mismatch');
      }
      if (receipt.revision! > command.expectedRevision) {
        return _receipt(command, 'rejected', code: 'stale_revision');
      }
      if (receipt.revision! < command.expectedRevision) {
        return _receipt(command, 'deferred', code: 'revision_unavailable');
      }
    }
    if (await tx.findDraftForClient(command.clientId) != null) {
      return _receipt(command, 'deferred', code: 'local_draft_exists');
    }
    if (command.action == ServerCommandAction.deleteSubmission) {
      if (current == null) {
        return _receipt(command, 'deferred', code: 'receipt_unavailable');
      }
      await tx.put(current._purged());
      await _outbox._purgeUnusedAttachmentContent(tx, current.attachmentIds);
      await _outbox._pruneUnlinkedForClient(tx, current.clientId);
      return _receipt(command, 'applied');
    }
    return _returnToDraft(tx, command, current);
  }

  Future<CommandReceipt> _returnToDraft(SubmissionQueueTransaction tx,
      ServerCommand command, QueuedSubmission? current) async {
    final snapshot = command.snapshot;
    final retained = current?.retainedUpload;
    if (snapshot != null &&
        current != null &&
        (snapshot.formId != current.formId ||
            snapshot.formVersion != current.formVersion ||
            DateTime.parse(snapshot.collectedAt) !=
                DateTime.parse(current.collectedAt) ||
            !sameJson(current.attachmentIds, snapshot.attachmentIds) ||
            (retained != null && !sameJson(retained.data, snapshot.data)))) {
      return _receipt(command, 'rejected', code: 'snapshot_identity_mismatch');
    }
    if (retained == null && snapshot == null) {
      return _receipt(command, 'deferred', code: 'snapshot_required');
    }
    final formId = retained?.formId ?? snapshot!.formId;
    final version = retained?.formVersion ?? snapshot!.formVersion;
    if (await _outbox._availableDefinition(tx, formId, version) == null) {
      return _receipt(command, 'deferred', code: 'form_version_unavailable');
    }
    final candidate = SubmissionUpload.fromJson({
      'clientId': command.clientId,
      'operationId': _outbox._generateId(),
      'formId': formId,
      'formVersion': version,
      'collectedAt': current?.collectedAt ?? snapshot!.collectedAt,
      'data': retained?.data ?? snapshot!.data,
      if ((retained?.attachmentIds ?? snapshot!.attachmentIds).isNotEmpty)
        'attachmentIds': retained?.attachmentIds ?? snapshot!.attachmentIds,
      'correction': {
        'commandId': command.commandId,
        'baseRevision': command.expectedRevision
      },
    });
    try {
      await _outbox._createDraft(tx, candidate, review: command.review);
    } on UnsupportedFormSchema {
      return _receipt(command, 'deferred', code: 'form_schema_unavailable');
    } on AttachmentUnavailable {
      return _receipt(command, 'deferred', code: 'attachment_unavailable');
    }
    return _receipt(command, 'applied');
  }

  Future<CommandAcknowledgementResult> _acknowledge() async {
    if (!_scopeMatches) {
      return const CommandAcknowledgementResult._(
          CommandSyncStatus.scopeChanged);
    }
    _setPhase(CommandSyncPhase.readingReceipts);
    final List<CommandLedgerEntry> pending;
    try {
      pending = await _outbox._transaction(_outbox._store, (tx) async {
        _assertScope();
        return tx.readPendingCommandReceipts(batchSize);
      });
      if (!_scopeMatches) {
        return const CommandAcknowledgementResult._(
            CommandSyncStatus.scopeChanged);
      }
      if (pending.length > batchSize ||
          pending.any((entry) => !entry.pendingAcknowledgement) ||
          pending.map((entry) => entry.commandId).toSet().length !=
              pending.length) {
        throw StateError('Invalid pending command receipts');
      }
    } catch (_) {
      return CommandAcknowledgementResult._(_scopeMatches
          ? CommandSyncStatus.storageFailed
          : CommandSyncStatus.scopeChanged);
    }
    if (pending.isEmpty) {
      return const CommandAcknowledgementResult._(CommandSyncStatus.idle);
    }
    final sent = CommandReceipts.fromJson({
      'type': 'command_receipts',
      'protocolVersion': protocolVersion,
      'results': pending.map((entry) => entry.receipt.toJson()).toList()
    });
    final byId = {
      for (final receipt in sent.results) receipt.commandId: receipt
    };
    final CommandReceiptAcknowledgements confirmed;
    _setPhase(CommandSyncPhase.acknowledging);
    try {
      confirmed =
          await _transport.acknowledgeCommands(sent, timeout: requestTimeout);
      if (!_scopeMatches) {
        return CommandAcknowledgementResult._(CommandSyncStatus.scopeChanged,
            attemptedCount: pending.length);
      }
      for (final receipt in confirmed.results) {
        final expected = byId[receipt.commandId];
        if (expected == null ||
            !sameJson(expected.toJson(), receipt.toJson())) {
          throw const FormatException(
              'Command receipt acknowledgement does not match sent outcome');
        }
      }
    } on FormatException {
      return CommandAcknowledgementResult._(CommandSyncStatus.invalidResponse,
          attemptedCount: pending.length);
    } on UploadTransportException catch (error) {
      return _scopeMatches
          ? CommandAcknowledgementResult._(CommandSyncStatus.transportFailed,
              attemptedCount: pending.length,
              transportFailure: error.kind,
              retryAfter: error.retryAfter)
          : CommandAcknowledgementResult._(CommandSyncStatus.scopeChanged,
              attemptedCount: pending.length);
    } catch (_) {
      return CommandAcknowledgementResult._(
          _scopeMatches
              ? CommandSyncStatus.transportFailed
              : CommandSyncStatus.scopeChanged,
          attemptedCount: pending.length);
    }
    _setPhase(CommandSyncPhase.committingAcknowledgements);
    try {
      final count = await _outbox._transaction(_outbox._store, (tx) async {
        _assertScope();
        var count = 0;
        for (final receipt in confirmed.results) {
          final current = await tx.findCommand(receipt.commandId);
          // A later applied outcome must survive an older deferred receipt's
          // acknowledgement, including when requests overlap across instances.
          if (current != null &&
              current.pendingAcknowledgement &&
              sameJson(current.receipt.toJson(), receipt.toJson())) {
            await tx.putCommand(CommandLedgerEntry(
                digest: current.digest,
                address: current.address,
                receipt: current.receipt,
                pendingAcknowledgement: false,
                updatedAt: _outbox._now()));
            count++;
          }
        }
        _assertScope();
        return count;
      });
      if (!_scopeMatches) {
        return CommandAcknowledgementResult._(CommandSyncStatus.scopeChanged,
            attemptedCount: pending.length);
      }
      return CommandAcknowledgementResult._(CommandSyncStatus.completed,
          attemptedCount: pending.length, confirmedCount: count);
    } catch (_) {
      return CommandAcknowledgementResult._(
          _scopeMatches
              ? CommandSyncStatus.storageFailed
              : CommandSyncStatus.scopeChanged,
          attemptedCount: pending.length);
    }
  }
}
