import 'dart:async';

import 'persistent_outbox.dart';
import 'protocol.dart';
import 'sync_pass.dart';

/// A platform connectivity hint is not a reachability or authorization check.
enum SyncNetworkHint { unknown, unavailable, available }

enum SyncSchedulerPhase {
  paused,
  waitingForNetwork,
  waiting,
  syncing,
  retryScheduled,
  storageUnavailable,
  scopeChanged,
  authenticationRequired,
  closed
}

final class SyncSchedulerState {
  final SyncSchedulerPhase phase;
  final SyncNetworkHint networkHint;
  final bool foreground;
  final DateTime? nextWakeAt;
  final SyncPassResult? lastPass;
  const SyncSchedulerState._(this.phase, this.networkHint, this.foreground,
      this.nextWakeAt, this.lastPass);
  JsonObject toDiagnostics() => {
        'phase': phase.name,
        'networkHint': networkHint.name,
        'foreground': foreground,
        'nextWakeAt': nextWakeAt?.toIso8601String(),
        'lastPass': lastPass?.toDiagnostics()
      };
}

/// Foreground scheduler. One bounded pass at a time; availability hints,
/// committed queue changes and durable deadlines drive the next pass. The
/// scheduler owns its pass coordinator and closes it during retirement.
final class SyncScheduler {
  final SyncPassCoordinator coordinator;
  final Duration remotePollInterval;
  final Duration minimumPassInterval;
  final SubmissionRetryPolicy _retryPolicy;
  final DateTime Function() _clock;
  final _states = StreamController<SyncSchedulerState>.broadcast();
  late final StreamSubscription<void> _storageChanges;
  SyncNetworkHint _networkHint = SyncNetworkHint.unknown;
  bool _foreground = false;
  bool _closed = false;
  bool _scopeLost = false;
  bool _authenticationRequired = false;
  bool _refreshRequested = true;
  bool _planRequested = false;
  int _epoch = 0;
  int _failures = 0;
  Timer? _timer;
  Future<void>? _planning;
  Future<void>? _running;
  Future<void>? _closing;
  DateTime? _lastFinishedAt;
  DateTime? _retryNotBefore;
  late DateTime _nextRemoteAt;
  SyncPassResult? _lastPass;
  SyncSchedulerState _state = const SyncSchedulerState._(
      SyncSchedulerPhase.paused, SyncNetworkHint.unknown, false, null, null);

  SyncScheduler(
      {required this.coordinator,
      this.remotePollInterval = const Duration(minutes: 1),
      this.minimumPassInterval = const Duration(milliseconds: 500),
      SubmissionRetryPolicy? retryPolicy,
      DateTime Function()? clock})
      : _retryPolicy = retryPolicy ?? SubmissionRetryPolicy(),
        _clock = clock ?? DateTime.now {
    if (remotePollInterval <= Duration.zero ||
        minimumPassInterval <= Duration.zero) {
      throw ArgumentError('Scheduler intervals must be positive');
    }
    _nextRemoteAt = _now();
    _storageChanges = coordinator.changes.listen((_) => _schedule(),
        onError: (Object _, StackTrace __) => _schedule(),
        onDone: () {
          _scopeLost = true;
          _schedule();
        });
  }
  DateTime _now() => _clock().toUtc();
  SyncSchedulerState get state => _state;
  bool get _enabled =>
      !_closed &&
      !_scopeLost &&
      !_authenticationRequired &&
      _foreground &&
      _networkHint != SyncNetworkHint.unavailable;
  Stream<SyncSchedulerState> watchState() => Stream.multi((controller) {
        final subscription =
            _states.stream.listen(controller.add, onDone: controller.close);
        controller.onCancel = subscription.cancel;
        controller.add(_state);
      }, isBroadcast: true);

  void _publish(SyncSchedulerPhase phase, {DateTime? nextWakeAt}) {
    _state = SyncSchedulerState._(
        phase, _networkHint, _foreground, nextWakeAt, _lastPass);
    if (!_states.isClosed) _states.add(_state);
  }

  /// Pause when the app leaves its foreground lifecycle. An already-started
  /// bounded request may finish; further stages wait for reactivation.
  void setForeground(bool foreground) {
    if (_closed || _foreground == foreground) return;
    _foreground = foreground;
    if (foreground) {
      _refreshRequested = true;
    } else {
      _epoch++;
    }
    _schedule();
  }

  void setNetworkHint(SyncNetworkHint hint) {
    if (_closed || _networkHint == hint) return;
    final previous = _networkHint;
    _networkHint = hint;
    if (hint == SyncNetworkHint.unavailable) {
      _epoch++;
    }
    if (previous == SyncNetworkHint.unavailable &&
        hint != SyncNetworkHint.unavailable) {
      _refreshRequested = true;
    }
    _schedule();
  }

  /// Explicit user refresh coalesces with an active pass; retry deadlines are
  /// still respected. Calling while offline queues the refresh for reconnect.
  void requestSync() {
    if (!_closed) {
      _refreshRequested = true;
      _schedule();
    }
  }

  /// Call only after the host has refreshed or replaced credentials for this
  /// same scope. Network changes alone never clear an authentication failure.
  void credentialsRefreshed() {
    if (_closed) return;
    _authenticationRequired = false;
    _refreshRequested = true;
    _schedule();
  }

  void _schedule() {
    _timer?.cancel();
    if (_closed) return;
    _planRequested = true;
    if (_running != null || _planning != null) return;
    _planning = Future<void>.microtask(_plan).whenComplete(() {
      _planning = null;
      if (_planRequested && !_closed && _running == null) _schedule();
    });
  }

  Future<void> _plan() async {
    while (_planRequested && !_closed && _running == null) {
      _planRequested = false;
      if (!coordinator.scopeMatches) _scopeLost = true;
      if (_scopeLost) {
        _publish(SyncSchedulerPhase.scopeChanged);
        continue;
      }
      if (_authenticationRequired) {
        _publish(SyncSchedulerPhase.authenticationRequired);
        continue;
      }
      if (!_foreground) {
        _publish(SyncSchedulerPhase.paused);
        continue;
      }
      if (_networkHint == SyncNetworkHint.unavailable) {
        _publish(SyncSchedulerPhase.waitingForNetwork);
        continue;
      }
      final now = _now();
      final retry = _retryNotBefore;
      if (retry != null && retry.isAfter(now)) {
        _wait(retry, SyncSchedulerPhase.retryScheduled);
        continue;
      }
      final DateTime? local;
      try {
        local = await coordinator.nextLocalWorkAt();
      } catch (_) {
        if (_planRequested || !_enabled) continue;
        if (!coordinator.scopeMatches) {
          _scopeLost = true;
          _publish(SyncSchedulerPhase.scopeChanged);
          continue;
        }
        _failures++;
        _retryNotBefore = _now().add(_retryPolicy.delayForAttempt(_failures));
        _wait(_retryNotBefore!, SyncSchedulerPhase.storageUnavailable);
        continue;
      }
      if (_planRequested || !_enabled) continue;
      final refreshedNow = _now();
      final remoteDue = _refreshRequested ? refreshedNow : _nextRemoteAt;
      var due =
          (local != null && local.isBefore(remoteDue)) ? local : remoteDue;
      final floor = _lastFinishedAt?.add(minimumPassInterval);
      if (floor != null && floor.isAfter(due)) due = floor;
      if (due.isAfter(refreshedNow)) {
        _wait(due, SyncSchedulerPhase.waiting);
      } else {
        _startPass(!remoteDue.isAfter(refreshedNow));
      }
    }
  }

  void _wait(DateTime at, SyncSchedulerPhase phase) {
    _publish(phase, nextWakeAt: at);
    _timer = Timer(at.difference(_now()), _schedule);
  }

  void _startPass(bool refreshRemote) {
    if (refreshRemote) _refreshRequested = false;
    final epoch = _epoch;
    _publish(SyncSchedulerPhase.syncing);
    _running = Future<void>.microtask(() async {
      try {
        final result = await coordinator.runOnce(
            refreshRemote: refreshRemote,
            canContinue: () => _enabled && epoch == _epoch);
        _lastPass = result;
        if (result.scopeChanged) _scopeLost = true;
        if (result.authenticationRequired) _authenticationRequired = true;
        if (refreshRemote) {
          if (result.interrupted) {
            _refreshRequested = true;
          } else {
            _nextRemoteAt = _now()
                .add(result.remoteBacklog ? Duration.zero : remotePollInterval);
          }
        }
        if (result.hasFailures) {
          if (refreshRemote) _refreshRequested = true;
          _failures++;
          _retryNotBefore = _now().add(_retryPolicy.delayForAttempt(_failures,
              retryAfter: result.retryAfter));
        } else {
          _failures = 0;
          _retryNotBefore = null;
        }
      } catch (_) {
        _failures++;
        _retryNotBefore = _now().add(_retryPolicy.delayForAttempt(_failures));
        if (refreshRemote) _refreshRequested = true;
      } finally {
        _lastFinishedAt = _now();
        _running = null;
        _schedule();
      }
    });
  }

  Future<void> close() => _closing ??= _close();
  Future<void> _close() async {
    _closed = true;
    _epoch++;
    _timer?.cancel();
    await _storageChanges.cancel();
    await _planning;
    await _running;
    await coordinator.close();
    _publish(SyncSchedulerPhase.closed);
    unawaited(_states.close());
  }
}
