part of '../gada_sync_gadainfo.dart';

final _uuid =
    RegExp(r'^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$');
final _secret = RegExp(r'^[A-Za-z0-9_-]{43}$');
final _jwt = RegExp(r'^[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$');

Uri _canonicalCoreUri(Uri uri) {
  final loopback = const ['127.0.0.1', '::1'].contains(uri.host);
  if (!uri.hasAuthority ||
      uri.host.isEmpty ||
      uri.userInfo.isNotEmpty ||
      uri.hasQuery ||
      uri.hasFragment ||
      (uri.scheme != 'https' && !(loopback && uri.scheme == 'http'))) {
    throw ArgumentError('Expected a GadaInfo HTTPS Core API root');
  }
  final segments = uri.pathSegments.toList();
  while (segments.isNotEmpty && segments.last.isEmpty) {
    segments.removeLast();
  }
  if (segments.any((segment) =>
      segment.isEmpty ||
      segment == '.' ||
      segment == '..' ||
      segment.contains('/') ||
      segment.contains('\\'))) {
    throw ArgumentError('Invalid GadaInfo Core API root');
  }
  return uri.replace(pathSegments: segments);
}

/// The host's authenticated account and exact Core API deployment. The
/// canonical root is included in the secure installation and database scopes.
final class GadaInfoAccount {
  final Uri coreUri;
  final String organizationId;
  final String userId;
  String get backendId => coreUri.toString();
  late final String storageKey = sha256
      .convert(utf8.encode(jsonEncode([
        backendId,
        organizationId,
        userId,
      ])))
      .toString();

  GadaInfoAccount(
      {required Uri coreUri,
      required this.organizationId,
      required this.userId})
      : coreUri = _canonicalCoreUri(coreUri) {
    if (!_uuid.hasMatch(organizationId) || !_uuid.hasMatch(userId)) {
      throw ArgumentError('GadaInfo account identifiers must be UUIDs');
    }
  }
  @override
  bool operator ==(Object other) =>
      other is GadaInfoAccount &&
      coreUri == other.coreUri &&
      organizationId == other.organizationId &&
      userId == other.userId;
  @override
  int get hashCode => Object.hash(coreUri, organizationId, userId);

  SyncScope _scope(String installationId) => SyncScope(
      backendId: backendId,
      organizationId: organizationId,
      principalId: userId,
      installationId: installationId);
}

/// A live or locally retained login identity. A refreshed user access token
/// must belong to this exact server session. A new login creates a new client.
final class GadaInfoSessionIdentity {
  final GadaInfoAccount account;
  final String sessionId;
  GadaInfoSessionIdentity({required this.account, required this.sessionId}) {
    if (!_uuid.hasMatch(sessionId)) {
      throw ArgumentError('Invalid GadaInfo session ID');
    }
  }
  @override
  bool operator ==(Object other) =>
      other is GadaInfoSessionIdentity &&
      account == other.account &&
      sessionId == other.sessionId;
  @override
  int get hashCode => Object.hash(account, sessionId);
}

/// The app owns sign-in, MFA, SSO, refresh and logout. The adapter accepts the
/// ordinary user bearer token through a host callback and never persists it.
final class GadaInfoSession {
  final GadaInfoSessionIdentity identity;
  final String accessToken;
  GadaInfoSession({required this.identity, required this.accessToken});

  /// Read the session identity from a GadaInfo user JWT, including an expired
  /// token retained by an offline app. Claims are only used for correlation.
  /// The authenticated server still verifies the signature and live session.
  factory GadaInfoSession.fromAccessToken(
      {required GadaInfoAccount account, required String accessToken}) {
    final claims = _claims(accessToken);
    final sessionId = claims['sessionId'];
    if (sessionId is! String || !_uuid.hasMatch(sessionId)) {
      throw const FormatException('Invalid GadaInfo user credential');
    }
    final identity =
        GadaInfoSessionIdentity(account: account, sessionId: sessionId);
    _verifyClaims(claims, identity);
    return GadaInfoSession(identity: identity, accessToken: accessToken);
  }
}

typedef GadaInfoSessionProvider = Future<GadaInfoSession?> Function();

JsonObject _claims(String token) {
  try {
    if (token.length > 16384 || !_jwt.hasMatch(token)) {
      throw const FormatException();
    }
    final parts = token.split('.');
    final header = jsonDecode(
        utf8.decode(base64Url.decode(base64Url.normalize(parts[0]))));
    final payload = jsonDecode(
        utf8.decode(base64Url.decode(base64Url.normalize(parts[1]))));
    if (header is! JsonObject ||
        header['alg'] != 'HS256' ||
        payload is! JsonObject) {
      throw const FormatException();
    }
    return payload;
  } catch (_) {
    // Never leak the token or decoded response in a FormatException.source.
    throw const FormatException('Invalid GadaInfo credential');
  }
}

DateTime _verifyClaims(JsonObject claims, GadaInfoSessionIdentity identity,
    {String? installationId}) {
  final expiry = claims['exp'];
  if (claims['sub'] != identity.account.userId ||
      claims['organizationId'] != identity.account.organizationId ||
      claims['sessionId'] != identity.sessionId ||
      claims['iss'] != 'gadainfo' ||
      claims['aud'] != 'gadainfo-api' ||
      claims.containsKey('agentExecution') ||
      (installationId == null
          ? claims.containsKey('syncInstallationId')
          : claims['syncInstallationId'] != installationId) ||
      expiry is! int ||
      expiry < 1 ||
      expiry > 253402300799) {
    throw const FormatException('GadaInfo credential does not match its scope');
  }
  return DateTime.fromMillisecondsSinceEpoch(expiry * 1000, isUtc: true);
}
