part of '../gada_sync_gadainfo.dart';

/// One authenticated app login, with an account-scoped durable installation.
/// Retire this client on logout, account switch or a replaced server session.
final class GadaInfoEnrollmentClient {
  final GadaInfoSessionIdentity identity;
  final GadaInfoInstallationStore store;
  final GadaInfoSessionProvider _session;
  final bool Function() _isSessionCurrent;
  final DateTime Function() _clock;
  final Duration enrollmentTimeout;
  final Duration renewBefore;
  final bool _allowInsecureLoopback;
  late final SyncHttpConnection _http;
  bool _closed = false;
  bool _revoking = false;
  GadaInfoSyncConnection? _connection;
  Future<GadaInfoSyncConnection>? _opening;
  Future<void>? _revocation;

  GadaInfoEnrollmentClient({
    required this.identity,
    required this.store,
    required GadaInfoSessionProvider session,
    required bool Function() isSessionCurrent,
    DateTime Function()? clock,
    this.enrollmentTimeout = const Duration(seconds: 15),
    this.renewBefore = const Duration(seconds: 60),
    bool allowInsecureLoopback = false,
  })  : _session = session,
        _isSessionCurrent = isSessionCurrent,
        _clock = clock ?? DateTime.now,
        _allowInsecureLoopback = allowInsecureLoopback {
    if (enrollmentTimeout <= Duration.zero ||
        renewBefore.isNegative ||
        renewBefore >= const Duration(minutes: 15)) {
      throw ArgumentError('Invalid GadaInfo credential timing');
    }
    _http = SyncHttpConnection(
        baseUri: identity.account.coreUri,
        authorization: _normalToken,
        isCurrent: _current,
        allowInsecureLoopback: allowInsecureLoopback,
        maxRequestBytes: 4096,
        maxResponseBytes: 32768);
  }

  DateTime _now() => _clock().toUtc();
  bool _current() {
    try {
      return !_closed && _isSessionCurrent();
    } catch (_) {
      return false;
    }
  }

  void _assertCurrent({bool opening = false}) {
    if (!_current() || (opening && _revoking)) {
      throw UploadTransportException(UploadFailureKind.authentication);
    }
  }

  Future<String?> _normalToken() async {
    _assertCurrent();
    final session = await _session();
    _assertCurrent();
    if (session == null || session.identity != identity) {
      throw UploadTransportException(UploadFailureKind.authentication);
    }
    try {
      if (!_verifyClaims(_claims(session.accessToken), identity)
          .isAfter(_now())) {
        throw const FormatException();
      }
    } on FormatException {
      throw UploadTransportException(UploadFailureKind.authentication);
    }
    return session.accessToken;
  }

  Future<T> _locked<T>(
      Future<T> Function(GadaInfoInstallationSlot slot) action) async {
    try {
      return await store.exclusive(identity.account.storageKey, action);
    } on GadaInfoInstallationException {
      rethrow;
    } on UploadTransportException {
      rethrow;
    } on FormatException {
      throw const FormatException('Invalid GadaInfo enrollment response');
    } catch (_) {
      throw const GadaInfoInstallationException(
          GadaInfoInstallationFailure.storageUnavailable);
    }
  }

  Future<_Installation?> _read(GadaInfoInstallationSlot slot) async {
    final String? raw;
    try {
      raw = await slot.read();
    } catch (_) {
      throw const GadaInfoInstallationException(
          GadaInfoInstallationFailure.storageUnavailable);
    }
    return raw == null
        ? null
        : _Installation.decode(raw, identity.account.storageKey);
  }

  Future<void> _write(
      GadaInfoInstallationSlot slot, _Installation record) async {
    final encoded = record.encode();
    try {
      await slot.write(encoded);
      if (await slot.read() != encoded) {
        throw const GadaInfoInstallationException(
            GadaInfoInstallationFailure.storageUnavailable);
      }
    } catch (_) {
      throw const GadaInfoInstallationException(
          GadaInfoInstallationFailure.storageUnavailable);
    }
  }

  void _requireReady(_Installation? record, String id) {
    if (record == null || record.id != id) {
      throw const GadaInfoInstallationException(
          GadaInfoInstallationFailure.invalidRecord);
    }
    if (record.state == _InstallationState.revoked) {
      throw const GadaInfoInstallationException(
          GadaInfoInstallationFailure.revoked);
    }
    if (record.state == _InstallationState.revoking) {
      throw const GadaInfoInstallationException(
          GadaInfoInstallationFailure.revocationPending);
    }
    if (record.state != _InstallationState.ready) {
      throw const GadaInfoInstallationException(
          GadaInfoInstallationFailure.invalidRecord);
    }
  }

  Future<_Lease> _exchange(_Installation record,
      {bool register = false}) async {
    // The normal user bearer token is resolved immediately before transmission.
    final started = _now();
    return _http.request('POST', ['installations'], (value) {
      if (value is! JsonObject ||
          value['installationId'] != record.id ||
          (value.containsKey('installationSecret') &&
              value['installationSecret'] != record.secret)) {
        throw const FormatException();
      }
      final token = value['accessToken'];
      final lifetime = value['expiresIn'];
      if (token is! String ||
          lifetime is! int ||
          lifetime < 1 ||
          lifetime > 3600) {
        throw const FormatException();
      }
      final caps = _capabilities(value['capabilities']);
      _requireCollection(caps);
      final tokenExpiry =
          _verifyClaims(_claims(token), identity, installationId: record.id);
      // Both limits must agree that the token is still usable. Measure duration
      // from the request's start to avoid counting transport delay as validity.
      final described = started.add(Duration(seconds: lifetime));
      final expiresAt =
          tokenExpiry.isBefore(described) ? tokenExpiry : described;
      if (!expiresAt.isAfter(_now())) throw const FormatException();
      return _Lease(token, expiresAt, caps);
    }, timeout: enrollmentTimeout, json: {
      'installationId': record.id,
      'installationSecret': record.secret,
      if (register) 'register': true
    });
  }

  /// Resume a confirmed installation without requiring network access. First
  /// enrollment stores a pending identity before the initial request.
  Future<GadaInfoSyncConnection> open() => _open(replaceRevoked: false);

  /// Explicitly enroll a replacement after confirmed revocation. Old local
  /// data remains in its previous installation's scope for host-managed recovery.
  Future<GadaInfoSyncConnection> openNewInstallation() =>
      _open(replaceRevoked: true);

  Future<GadaInfoSyncConnection> _open({required bool replaceRevoked}) async {
    _assertCurrent(opening: true);
    if (_connection != null && !_connection!._closed) {
      if (replaceRevoked) {
        throw const GadaInfoInstallationException(
            GadaInfoInstallationFailure.installationAlreadyExists);
      }
      return _connection!;
    }
    if (_opening != null) {
      if (replaceRevoked) {
        throw const GadaInfoInstallationException(
            GadaInfoInstallationFailure.installationAlreadyExists);
      }
      final connection = await _opening!;
      if (!connection._current()) {
        connection.close();
        throw UploadTransportException(UploadFailureKind.authentication);
      }
      return connection;
    }
    final operation = _locked((slot) async {
      _assertCurrent(opening: true);
      var record = await _read(slot);
      _assertCurrent(opening: true);
      if (replaceRevoked && record?.state != _InstallationState.revoked) {
        throw const GadaInfoInstallationException(
            GadaInfoInstallationFailure.installationAlreadyExists);
      }
      if (record == null || replaceRevoked) {
        record = _Installation.pending(identity.account);
        await _write(slot, record);
      }
      _assertCurrent(opening: true);
      if (record.state == _InstallationState.revoked) {
        throw const GadaInfoInstallationException(
            GadaInfoInstallationFailure.revoked);
      }
      if (record.state == _InstallationState.revoking) {
        throw const GadaInfoInstallationException(
            GadaInfoInstallationFailure.revocationPending);
      }
      _Lease? lease;
      if (record.state == _InstallationState.pending) {
        lease = await _exchange(record, register: true);
        _assertCurrent(opening: true);
        record = record.transition(_InstallationState.ready,
            capabilities: lease.capabilities);
        await _write(slot, record);
      }
      _assertCurrent(opening: true);
      return GadaInfoSyncConnection._(this, record, lease);
    });
    _opening = operation;
    try {
      final connection = await operation;
      if (!connection._current()) {
        connection.close();
        throw UploadTransportException(UploadFailureKind.authentication);
      }
      _connection = connection;
      return connection;
    } finally {
      _opening = null;
    }
  }

  Future<_Lease> _lease(GadaInfoSyncConnection connection,
          {required bool force}) =>
      _locked((slot) async {
        connection._assertCurrent();
        final record = await _read(slot);
        connection._assertCurrent();
        _requireReady(record, connection.scope.installationId);
        // Read the durable record even when a bearer token is cached. A different
        // isolate may already have initiated revocation or replaced the installation.
        if (!record!.capabilities.containsAll(connection.capabilities)) {
          connection.close();
          throw const GadaInfoInstallationException(
              GadaInfoInstallationFailure.capabilitiesChanged);
        }
        final cached = connection._leaseValue;
        if (!force &&
            cached != null &&
            cached.expiresAt.isAfter(_now().add(renewBefore))) {
          return cached;
        }
        final lease = await _exchange(record);
        connection._assertCurrent();
        if (!record.capabilities.containsAll(lease.capabilities) ||
            !lease.capabilities.containsAll(record.capabilities)) {
          await _write(
              slot,
              record.transition(_InstallationState.ready,
                  capabilities: lease.capabilities));
        }
        connection._assertCurrent();
        if (!lease.capabilities.containsAll(connection.capabilities)) {
          connection.close();
          throw const GadaInfoInstallationException(
              GadaInfoInstallationFailure.capabilitiesChanged);
        }
        return lease;
      });

  /// Persist revocation intent before sending it. A lost response can be
  /// retried under the same account; cached tokens cannot continue locally.
  /// An interrupted registration can also be durably revoked by its identity.
  Future<void> revoke() async {
    _assertCurrent();
    if (_revocation != null) return _revocation!;
    _revoking = true;
    final previous = _connection;
    previous?.close();
    final operation = _revoke(previous);
    _revocation = operation;
    try {
      await operation;
    } finally {
      _revocation = null;
      _revoking = false;
    }
  }

  Future<void> _revoke(GadaInfoSyncConnection? previous) async {
    // Let same-client operations release their secure-store lock before
    // revoking. Scope fencing above prevents any of them starting new data I/O.
    try {
      await _opening;
    } catch (_) {/* A pending record remains recoverable. */}
    try {
      await previous?._inFlight;
    } catch (_) {/* Revocation owns the next operation. */}
    await _locked((slot) async {
      _assertCurrent();
      var record = await _read(slot);
      if (record == null || record.state == _InstallationState.revoked) return;
      record = record.transition(_InstallationState.revoking);
      await _write(slot, record);
      _assertCurrent();
      await _http.request('DELETE', ['installations', record.id], (value) {
        if (value is! JsonObject || value['revoked'] != true) {
          throw const FormatException();
        }
        return true;
      },
          timeout: enrollmentTimeout,
          json: {'installationSecret': record.secret});
      _assertCurrent();
      await _write(slot, record.transition(_InstallationState.revoked));
    });
  }

  /// Cancel request I/O and retire all locally cached credentials. Closing
  /// preserves the secure installation record and all encrypted offline work.
  void close() {
    _closed = true;
    _connection?.close();
    _http.close();
  }
}

/// A connection for one confirmed installation. Optional transports are
/// exposed only if the most recently confirmed capability set supports them.
final class GadaInfoSyncConnection {
  final GadaInfoEnrollmentClient _owner;
  final SyncScope scope;
  final Set<GadaInfoCapability> capabilities;
  late final SyncHttpTransport _transport;
  _Lease? _leaseValue;
  Future<_Lease>? _inFlight;
  bool _closed = false;

  GadaInfoSyncConnection._(this._owner, _Installation record, this._leaseValue)
      : scope = _owner.identity.account._scope(record.id),
        capabilities = record.capabilities {
    _transport = SyncHttpTransport(
        baseUri: _owner.identity.account.coreUri,
        scope: scope,
        authorization: _authorization,
        isScopeCurrent: _current,
        allowInsecureLoopback: _owner._allowInsecureLoopback);
  }
  bool _current() => !_closed && !_owner._revoking && _owner._current();
  void _assertCurrent() {
    if (!_current()) {
      throw UploadTransportException(UploadFailureKind.authentication);
    }
  }

  FormDefinitionTransport get forms => _transport.forms;
  SubmissionUploadTransport get submissions => _transport.submissions;
  ReferenceDatasetTransport? get datasets =>
      capabilities.contains(GadaInfoCapability.datasets)
          ? _transport.datasets
          : null;
  ServerCommandTransport? get commands =>
      capabilities.contains(GadaInfoCapability.commands)
          ? _transport.commands
          : null;
  AttachmentTransferTransport? get attachments =>
      capabilities.contains(GadaInfoCapability.attachments)
          ? _transport.attachments
          : null;

  Future<_Lease> _access({bool force = false}) async {
    _assertCurrent();
    final active = _inFlight;
    if (active != null) return active;
    final operation = _owner._lease(this, force: force);
    _inFlight = operation;
    try {
      final lease = await operation;
      _assertCurrent();
      _leaseValue = lease;
      return lease;
    } finally {
      _inFlight = null;
    }
  }

  Future<SyncHttpAuthorization?> _authorization() async {
    try {
      final lease = await _access();
      _assertCurrent();
      return SyncHttpAuthorization(scope: scope, accessToken: lease.token);
    } on FormatException {
      throw UploadTransportException(UploadFailureKind.server);
    } on GadaInfoInstallationException catch (error) {
      // The scheduler must distinguish transient local storage problems from
      // an explicitly revoked or unavailable installation.
      throw UploadTransportException(
          error.failure == GadaInfoInstallationFailure.storageUnavailable
              ? UploadFailureKind.unknown
              : UploadFailureKind.authentication);
    }
  }

  /// Force a live renewal before clearing the host scheduler's authentication
  /// gate. Await any current renewal first, then request a fresh credential.
  Future<void> refreshCredentials() async {
    final active = _inFlight;
    if (active != null) {
      try {
        await active;
      } catch (_) {
        // A host may have refreshed its session since the earlier attempt.
        // The forced renewal below checks the current session again.
      }
    }
    await _access(force: true);
  }

  /// Retire this transport while keeping the installation and local responses.
  void close() {
    _closed = true;
    _leaseValue = null;
    _transport.close();
  }
}
