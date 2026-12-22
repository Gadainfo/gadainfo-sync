import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:gada_sync_core/gada_sync_core.dart';

/// The host provides a token that is authorized for exactly one scope.
/// A credential returned for a different installation is never transmitted.
final class SyncHttpAuthorization {
  final SyncScope scope;
  final String accessToken;

  const SyncHttpAuthorization({required this.scope, required this.accessToken});
}

typedef SyncAuthorizationProvider = Future<SyncHttpAuthorization?> Function();

/// Scoped native HTTP transport for the documented v1 endpoint contract.
///
/// Each bounded request owns its HTTP client. Closing that client forcibly
/// settles local network I/O, including an incomplete response body. The
/// authoritative server may still have committed an interrupted upload.
final class SyncHttpTransport {
  final Uri baseUri;
  final SyncScope scope;
  final SyncAuthorizationProvider _authorization;
  final bool Function() _isScopeCurrent;
  final int maxResponseBytes;
  final int maxRequestBytes;
  final Set<HttpClient> _active = {};
  bool _closed = false;

  late final SubmissionUploadTransport submissions = _Submissions(this);
  late final FormDefinitionTransport forms = _Forms(this);
  late final ReferenceDatasetTransport datasets = _Datasets(this);
  late final ServerCommandTransport commands = _Commands(this);
  late final AttachmentTransferTransport attachments = _Attachments(this);

  SyncHttpTransport({
    required this.baseUri,
    required this.scope,
    required SyncAuthorizationProvider authorization,
    required bool Function() isScopeCurrent,
    bool allowInsecureLoopback = false,
    this.maxResponseBytes = 16 * 1024 * 1024,
    this.maxRequestBytes = 16 * 1024 * 1024,
  })  : _authorization = authorization,
        _isScopeCurrent = isScopeCurrent {
    final loopback = const ['127.0.0.1', '::1'].contains(baseUri.host);
    if (!baseUri.hasAuthority ||
        baseUri.host.isEmpty ||
        baseUri.userInfo.isNotEmpty ||
        baseUri.hasQuery ||
        baseUri.hasFragment ||
        (baseUri.scheme != 'https' &&
            !(allowInsecureLoopback && loopback && baseUri.scheme == 'http'))) {
      throw ArgumentError(
        'Expected an HTTPS API root or explicit loopback HTTP',
      );
    }
    if (maxResponseBytes < 1 || maxRequestBytes < 1) {
      throw ArgumentError('Invalid HTTP byte limits');
    }
  }

  /// Retire the transport when a host session ends. Cancels active local I/O.
  void close() {
    _closed = true;
    for (final client in _active) {
      client.close(force: true);
    }
    _active.clear();
  }

  void _assertCurrent() {
    try {
      if (!_closed && _isScopeCurrent()) return;
    } catch (_) {
      // Host session errors may contain credential details.
    }
    throw UploadTransportException(UploadFailureKind.authentication);
  }

  Uri _uri(List<String> route, Map<String, String>? query) {
    final root = baseUri.pathSegments.toList();
    if (root.isNotEmpty && root.last.isEmpty) root.removeLast();
    return baseUri.replace(
      pathSegments: [...root, 'sync', 'v1', ...route],
      queryParameters: query,
    );
  }

  Duration? _retryAfter(HttpClientResponse response) {
    final values = response.headers[HttpHeaders.retryAfterHeader];
    if (values == null || values.length != 1) return null;
    final value = values.single.trim();
    final seconds = int.tryParse(value);
    try {
      if (seconds != null && seconds >= 0 && seconds <= 9223372036854) {
        final delay = Duration(seconds: seconds);
        DateTime.now().add(delay); // Reject deadlines outside DateTime's range.
        return delay;
      }
      final delay = HttpDate.parse(value).difference(DateTime.now().toUtc());
      return delay.isNegative ? Duration.zero : delay;
    } catch (_) {
      return null;
    }
  }

  UploadTransportException _httpFailure(HttpClientResponse response) {
    final status = response.statusCode;
    final kind = switch (status) {
      401 || 403 => UploadFailureKind.authentication,
      408 => UploadFailureKind.timeout,
      429 => UploadFailureKind.throttled,
      >= 500 && < 600 => UploadFailureKind.server,
      _ => UploadFailureKind.unknown,
    };
    return UploadTransportException(kind, retryAfter: _retryAfter(response));
  }

  Future<T> _request<T>(
    String method,
    List<String> route,
    T Function(Object?) decode, {
    required Duration timeout,
    Map<String, String>? query,
    JsonObject? json,
    Uint8List? binary,
    String? chunkHash,
  }) async {
    if (timeout <= Duration.zero) {
      throw ArgumentError('Request timeout must be positive');
    }
    _assertCurrent();
    final body =
        binary ?? (json == null ? null : utf8.encode(jsonEncode(json)));
    if (body != null && body.length > maxRequestBytes) {
      throw const FormatException('Synchronization request exceeds byte limit');
    }
    final client = HttpClient()
      ..connectionTimeout = timeout
      ..autoUncompress = true
      ..findProxy = (_) => 'DIRECT';
    _active.add(client);
    var expired = false;
    void check() {
      if (expired) {
        throw UploadTransportException(UploadFailureKind.timeout);
      }
      _assertCurrent();
    }

    Future<T> execute() async {
      final SyncHttpAuthorization? authorization;
      try {
        authorization = await _authorization();
      } catch (_) {
        throw UploadTransportException(UploadFailureKind.authentication);
      }
      check();
      if (authorization == null ||
          authorization.scope != scope ||
          !RegExp(r'^[A-Za-z0-9._~+/=-]+$')
              .hasMatch(authorization.accessToken)) {
        throw UploadTransportException(UploadFailureKind.authentication);
      }

      final request = await client.openUrl(method, _uri(route, query));
      check();
      request.followRedirects = false;
      request.headers.set(
        HttpHeaders.authorizationHeader,
        'Bearer ${authorization.accessToken}',
      );
      request.headers.set(HttpHeaders.acceptHeader, 'application/json');
      if (body != null) {
        request.headers.contentType =
            binary == null ? ContentType.json : ContentType.binary;
        if (chunkHash != null) request.headers.set('X-Chunk-SHA256', chunkHash);
        request.contentLength = body.length;
        request.add(body);
      }

      final response = await request.close();
      check();
      if (response.statusCode < 200 || response.statusCode >= 300) {
        throw _httpFailure(response);
      }
      final contentType = response.headers.contentType;
      if (contentType?.mimeType != 'application/json' ||
          response.contentLength > maxResponseBytes) {
        throw const FormatException('Invalid synchronization response');
      }
      final buffer = BytesBuilder(copy: false);
      await for (final bytes in response) {
        check();
        if (bytes.length > maxResponseBytes - buffer.length) {
          throw const FormatException(
            'Synchronization response exceeds byte limit',
          );
        }
        buffer.add(bytes);
      }
      check();
      try {
        return decode(jsonDecode(utf8.decode(buffer.takeBytes())));
      } catch (_) {
        // FormatException.source and raw server contents may contain records.
        throw const FormatException('Invalid synchronization response');
      }
    }

    try {
      return await execute().timeout(
        timeout,
        onTimeout: () {
          expired = true;
          client.close(force: true);
          throw UploadTransportException(UploadFailureKind.timeout);
        },
      );
    } on UploadTransportException {
      rethrow;
    } on FormatException {
      rethrow;
    } on SocketException {
      throw UploadTransportException(UploadFailureKind.network);
    } on HttpException {
      throw UploadTransportException(UploadFailureKind.network);
    } on TlsException {
      throw UploadTransportException(UploadFailureKind.network);
    } catch (_) {
      throw UploadTransportException(UploadFailureKind.unknown);
    } finally {
      client.close(force: true);
      _active.remove(client);
    }
  }
}

Map<String, String> _pageQuery(String? cursor, int limit) {
  if (limit < 1 || limit > maxBatchSize) {
    throw ArgumentError('Invalid synchronization page limit');
  }
  return {'limit': '$limit', if (cursor != null) 'cursor': cursor};
}

abstract class _ScopedTransport {
  final SyncHttpTransport transport;
  _ScopedTransport(this.transport);
  SyncScope get scope => transport.scope;
}

final class _Submissions extends _ScopedTransport
    implements SubmissionUploadTransport {
  _Submissions(super.transport);
  @override
  Future<SubmissionReceipts> upload(
    SubmissionBatch batch, {
    required Duration timeout,
  }) =>
      transport._request(
        'POST',
        ['submissions'],
        SubmissionReceipts.fromJson,
        timeout: timeout,
        json: batch.toJson(),
      );
}

final class _Forms extends _ScopedTransport implements FormDefinitionTransport {
  _Forms(super.transport);
  @override
  Future<FormChangePage> downloadChanges({
    required String? cursor,
    required int limit,
    required Duration timeout,
  }) =>
      transport._request(
        'GET',
        ['forms'],
        FormChangePage.fromJson,
        timeout: timeout,
        query: _pageQuery(cursor, limit),
      );
}

final class _Datasets extends _ScopedTransport
    implements ReferenceDatasetTransport {
  _Datasets(super.transport);
  @override
  Future<DatasetChangePage> downloadChanges({
    required String? cursor,
    required int limit,
    required Duration timeout,
  }) =>
      transport._request(
        'GET',
        ['datasets'],
        DatasetChangePage.fromJson,
        timeout: timeout,
        query: _pageQuery(cursor, limit),
      );

  @override
  Future<DatasetItemPage> downloadItems({
    required String datasetId,
    required int version,
    required String? cursor,
    required int limit,
    required Duration timeout,
  }) =>
      transport._request(
        'GET',
        ['datasets', 'items'],
        DatasetItemPage.fromJson,
        timeout: timeout,
        query: {
          ..._pageQuery(cursor, limit),
          'datasetId': datasetId,
          'version': '$version',
        },
      );
}

final class _Commands extends _ScopedTransport
    implements ServerCommandTransport {
  _Commands(super.transport);
  @override
  Future<CommandBatch> downloadCommands({
    required int limit,
    required Duration timeout,
  }) =>
      transport._request(
        'GET',
        ['commands'],
        CommandBatch.fromJson,
        timeout: timeout,
        query: _pageQuery(null, limit),
      );

  @override
  Future<CommandReceiptAcknowledgements> acknowledgeCommands(
    CommandReceipts receipts, {
    required Duration timeout,
  }) =>
      transport._request(
        'POST',
        ['commands', 'receipts'],
        CommandReceiptAcknowledgements.fromJson,
        timeout: timeout,
        json: receipts.toJson(),
      );
}

final class _Attachments extends _ScopedTransport
    implements AttachmentTransferTransport {
  _Attachments(super.transport);

  @override
  Future<AttachmentProgress> inspect(
    AttachmentManifest manifest, {
    required Duration timeout,
  }) =>
      transport._request(
        'PUT',
        ['attachments', manifest.attachmentId],
        AttachmentProgress.fromJson,
        timeout: timeout,
        json: manifest.toJson(),
      );

  @override
  Future<AttachmentProgress> uploadChunk(
    AttachmentManifest manifest, {
    required int offset,
    required Uint8List bytes,
    required String sha256,
    required Duration timeout,
  }) {
    if (offset < 0 ||
        offset % attachmentChunkBytes != 0 ||
        bytes.isEmpty ||
        bytes.length > attachmentChunkBytes ||
        offset + bytes.length > manifest.sizeBytes ||
        (offset + bytes.length != manifest.sizeBytes &&
            bytes.length != attachmentChunkBytes) ||
        !RegExp(r'^[a-f0-9]{64}$').hasMatch(sha256)) {
      throw ArgumentError('Invalid synchronization attachment chunk');
    }
    return transport._request(
      'PUT',
      ['attachments', manifest.attachmentId, 'chunks'],
      AttachmentProgress.fromJson,
      timeout: timeout,
      query: {'offset': '$offset'},
      binary: Uint8List.fromList(bytes),
      chunkHash: sha256,
    );
  }
}
