import 'dart:async';

import 'package:connectivity_plus/connectivity_plus.dart';
import 'package:flutter/widgets.dart';
import 'package:gada_sync_core/gada_sync_core.dart';

/// Connectivity is a hint. Unknown status permits bounded real requests.
abstract interface class FlutterConnectivitySource {
  Future<SyncNetworkHint> current();
  Stream<SyncNetworkHint> get changes;
}

final class ConnectivityPlusSource implements FlutterConnectivitySource {
  final Connectivity _connectivity;
  ConnectivityPlusSource({Connectivity? connectivity})
    : _connectivity = connectivity ?? Connectivity();
  SyncNetworkHint _hint(List<ConnectivityResult> results) => results.isEmpty
      ? SyncNetworkHint.unknown
      : results.every((result) => result == ConnectivityResult.none)
      ? SyncNetworkHint.unavailable
      : SyncNetworkHint.available;
  @override
  Future<SyncNetworkHint> current() async =>
      _hint(await _connectivity.checkConnectivity());
  @override
  Stream<SyncNetworkHint> get changes =>
      _connectivity.onConnectivityChanged.map(_hint).distinct();
}

/// Owns the foreground scheduler for one authenticated scope. Initial and resume
/// connectivity checks cannot overwrite newer stream events or resurrect a
/// suspended/retired scope. Retire this object before switching accounts.
final class FlutterSyncLifecycle {
  final SyncScheduler scheduler;
  final FlutterConnectivitySource _source;
  final WidgetsBinding _binding;
  final Duration connectivityTimeout;
  late final AppLifecycleListener _lifecycle;
  late final StreamSubscription<SyncNetworkHint> _subscription;
  int _generation = 0;
  bool _closed = false;
  bool _resumed = false;
  Future<void>? _closing;

  FlutterSyncLifecycle({
    required this.scheduler,
    FlutterConnectivitySource? connectivity,
    WidgetsBinding? binding,
    this.connectivityTimeout = const Duration(seconds: 5),
  }) : _source = connectivity ?? ConnectivityPlusSource(),
       _binding = binding ?? WidgetsFlutterBinding.ensureInitialized() {
    if (connectivityTimeout <= Duration.zero) {
      throw ArgumentError('Connectivity timeout must be positive');
    }
    _subscription = _source.changes.listen(
      _onHint,
      onError: (Object _, StackTrace _) => _onHint(SyncNetworkHint.unknown),
      onDone: () => _onHint(SyncNetworkHint.unknown),
    );
    _lifecycle = AppLifecycleListener(
      binding: _binding,
      onStateChange: _onLifecycle,
    );
    _onLifecycle(_binding.lifecycleState ?? AppLifecycleState.detached);
  }

  void _onLifecycle(AppLifecycleState state) {
    if (_closed) return;
    _generation++;
    _resumed = state == AppLifecycleState.resumed;
    if (!_resumed) {
      scheduler.setForeground(false);
      return;
    }
    unawaited(_refreshConnectivity(_generation));
  }

  void _onHint(SyncNetworkHint hint) {
    if (_closed) return;
    _generation++;
    scheduler.setNetworkHint(hint);
    if (_resumed) scheduler.setForeground(true);
  }

  Future<void> _refreshConnectivity(int generation) async {
    SyncNetworkHint hint;
    try {
      hint = await _source.current().timeout(connectivityTimeout);
    } catch (_) {
      hint = SyncNetworkHint.unknown;
    }
    if (_closed || !_resumed || generation != _generation) return;
    scheduler.setNetworkHint(hint);
    scheduler.setForeground(true);
    scheduler.requestSync();
  }

  Future<void> close() => _closing ??= _close();
  Future<void> _close() async {
    _closed = true;
    _generation++;
    _lifecycle.dispose();
    scheduler.setForeground(false);
    await _subscription.cancel();
    await scheduler.close();
  }
}
