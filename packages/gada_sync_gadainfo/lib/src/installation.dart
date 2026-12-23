part of '../gada_sync_gadainfo.dart';

/// Holds an account-scoped exclusive lock across reading and durably writing
/// one opaque secure installation record. Implementations must serialize
/// across all processes and isolates that share the same credential storage.
abstract interface class GadaInfoInstallationStore {
  Future<T> exclusive<T>(String accountKey,
      Future<T> Function(GadaInfoInstallationSlot slot) action);
}

/// Store the complete opaque record in secure device credential storage.
/// A write must replace the old value atomically. A failed read must throw;
/// return null only when a record really does not exist.
abstract interface class GadaInfoInstallationSlot {
  Future<String?> read();
  Future<void> write(String value);
}

enum GadaInfoInstallationFailure {
  storageUnavailable,
  invalidRecord,
  revoked,
  revocationPending,
  capabilitiesChanged,
  installationAlreadyExists,
}

/// Value-free local installation errors. Network failures retain the common
/// Sync HTTP transport error type, including retry hints.
final class GadaInfoInstallationException implements Exception {
  final GadaInfoInstallationFailure failure;
  const GadaInfoInstallationException(this.failure);
  @override
  String toString() => 'GadaInfo installation unavailable (${failure.name})';
}

enum GadaInfoCapability { forms, datasets, submissions, commands, attachments }

enum _InstallationState { pending, ready, revoking, revoked }

Set<GadaInfoCapability> _capabilities(Object? value) {
  if (value is! List<Object?> ||
      value.length > 64 ||
      value.any(
          (item) => item is! String || item.isEmpty || item.length > 128) ||
      value.toSet().length != value.length) {
    throw const FormatException('Invalid GadaInfo capabilities');
  }
  return Set.unmodifiable(GadaInfoCapability.values
      .where((capability) => value.contains(capability.name)));
}

void _requireCollection(Set<GadaInfoCapability> capabilities) {
  if (!capabilities.containsAll(
      {GadaInfoCapability.forms, GadaInfoCapability.submissions})) {
    throw const FormatException(
        'GadaInfo collection capabilities are unavailable');
  }
}

final class _Installation {
  final String accountKey;
  final String id;
  final String? secret;
  final _InstallationState state;
  final Set<GadaInfoCapability> capabilities;
  const _Installation(
      {required this.accountKey,
      required this.id,
      required this.secret,
      required this.state,
      required this.capabilities});

  factory _Installation.pending(GadaInfoAccount account) {
    final random = Random.secure();
    final bytes = List.generate(16, (_) => random.nextInt(256));
    bytes[6] = (bytes[6] & 15) | 64;
    bytes[8] = (bytes[8] & 63) | 128;
    final hex =
        bytes.map((byte) => byte.toRadixString(16).padLeft(2, '0')).join();
    final id =
        '${hex.substring(0, 8)}-${hex.substring(8, 12)}-${hex.substring(12, 16)}-${hex.substring(16, 20)}-${hex.substring(20)}';
    return _Installation(
        accountKey: account.storageKey,
        id: id,
        secret: base64Url
            .encode(List.generate(32, (_) => random.nextInt(256)))
            .replaceAll('=', ''),
        state: _InstallationState.pending,
        capabilities: const {});
  }
  factory _Installation.decode(String raw, String accountKey) {
    try {
      if (raw.length > 4096) throw const FormatException();
      final value = jsonDecode(raw);
      if (value is! JsonObject ||
          value['version'] != 1 ||
          value['accountKey'] != accountKey ||
          value.keys.any((key) => !const {
                'version',
                'accountKey',
                'id',
                'secret',
                'state',
                'capabilities'
              }.contains(key))) {
        throw const FormatException();
      }
      final id = value['id'];
      final secret = value['secret'];
      final state = _InstallationState.values.byName(value['state'] as String);
      final capabilities = _capabilities(value['capabilities']);
      if (id is! String ||
          !_uuid.hasMatch(id) ||
          (state == _InstallationState.revoked
              ? secret != null
              : secret is! String || !_secret.hasMatch(secret))) {
        throw const FormatException();
      }
      if (state == _InstallationState.ready) _requireCollection(capabilities);
      if (state == _InstallationState.pending && capabilities.isNotEmpty) {
        throw const FormatException();
      }
      return _Installation(
          accountKey: accountKey,
          id: id,
          secret: secret as String?,
          state: state,
          capabilities: capabilities);
    } catch (_) {
      throw const GadaInfoInstallationException(
          GadaInfoInstallationFailure.invalidRecord);
    }
  }
  String encode() => jsonEncode({
        'version': 1,
        'accountKey': accountKey,
        'id': id,
        'secret': secret,
        'state': state.name,
        'capabilities': capabilities.map((c) => c.name).toList()..sort()
      });
  _Installation transition(_InstallationState state,
          {Set<GadaInfoCapability>? capabilities}) =>
      _Installation(
          accountKey: accountKey,
          id: id,
          secret: state == _InstallationState.revoked ? null : secret,
          state: state,
          capabilities: capabilities ?? this.capabilities);
}

final class _Lease {
  final String token;
  final DateTime expiresAt;
  final Set<GadaInfoCapability> capabilities;
  const _Lease(this.token, this.expiresAt, this.capabilities);
}
