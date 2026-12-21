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

  const CommandPullResult._(this.status,
      {this.receivedCount = 0,
      this.appliedCount = 0,
      this.alreadyAppliedCount = 0,
      this.deferredCount = 0,
      this.rejectedCount = 0});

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
  const CommandAcknowledgementResult._(this.status,
      {this.attemptedCount = 0, this.confirmedCount = 0});
}

final class CommandSyncResult {
  final CommandPullResult pull;
  final CommandAcknowledgementResult acknowledgements;
  const CommandSyncResult._(this.pull, this.acknowledgements);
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

  Future<CommandSyncResult> syncOnce() {
    final running = _inFlight;
    if (running != null) return running;
    final future = Future<CommandSyncResult>.microtask(() async {
      final pull = await _pull();
      final acknowledgements = await _acknowledge();
      return CommandSyncResult._(pull, acknowledgements);
    }).whenComplete(() => _inFlight = null);
    _inFlight = future;
    return future;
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
    } catch (_) {
      return CommandPullResult._(_scopeMatches
          ? CommandSyncStatus.transportFailed
          : CommandSyncStatus.scopeChanged);
    }
    if (batch.commands.isEmpty) {
      return const CommandPullResult._(CommandSyncStatus.idle);
    }
    try {
      final receipts = await _outbox._transaction(_outbox._store, (tx) async {
        _assertScope();
        final outcomes = <CommandReceipt>[];
        for (final command in batch.commands) {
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
    if (previous != null && previous.digest != digest) {
      throw const FormatException('Command ID has different immutable content');
    }
    final CommandReceipt receipt;
    if (previous != null &&
        previous.receipt.status != CommandReceiptStatus.deferred) {
      if (previous.pendingAcknowledgement) return previous.receipt;
      receipt = previous.receipt.status == CommandReceiptStatus.applied
          ? _receipt(command, 'already_applied')
          : previous.receipt;
    } else {
      receipt = await _execute(tx, command);
    }
    await tx.putCommand(CommandLedgerEntry(
        digest: digest,
        receipt: receipt,
        pendingAcknowledgement: true,
        updatedAt: _outbox._now()));
    return receipt;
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
      'correction': {
        'commandId': command.commandId,
        'baseRevision': command.expectedRevision
      },
    });
    try {
      await _outbox._createDraft(tx, candidate, review: command.review);
    } on UnsupportedFormSchema {
      return _receipt(command, 'deferred', code: 'form_schema_unavailable');
    }
    return _receipt(command, 'applied');
  }

  Future<CommandAcknowledgementResult> _acknowledge() async {
    if (!_scopeMatches) {
      return const CommandAcknowledgementResult._(
          CommandSyncStatus.scopeChanged);
    }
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
    } catch (_) {
      return CommandAcknowledgementResult._(
          _scopeMatches
              ? CommandSyncStatus.transportFailed
              : CommandSyncStatus.scopeChanged,
          attemptedCount: pending.length);
    }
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
