import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:gada_sync_core/gada_sync_core.dart';

/// Bounded native HTTP connection for endpoints under the sync/v1 prefix.
///
/// Each bounded request owns its HTTP client. Closing that client forcibly
/// settles local network I/O, including an incomplete response body. The
/// authoritative server may still have committed an interrupted upload.
final class SyncHttpConnection {
  final Uri baseUri;
  final Future<String?> Function() _authorization;
  final bool Function() _isScopeCurrent;
  final int maxResponseBytes;
  final int maxRequestBytes;
  final Set<HttpClient> _active = {};
  bool _closed = false;

  SyncHttpConnection({
    required this.baseUri,
    required Future<String?> Function() authorization,
    required bool Function() isCurrent,
    bool allowInsecureLoopback = false,
    this.maxResponseBytes = 16 * 1024 * 1024,
    this.maxRequestBytes = 16 * 1024 * 1024,
  })  : _authorization = authorization,
        _isScopeCurrent = isCurrent {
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

  Future<T> request<T>(
    String method,
    List<String> route,
    T Function(Object?) decode, {
    required Duration timeout,
    Map<String, String>? query,
    JsonObject? json,
    Uint8List? binary,
    String? chunkHash,
  }) async {
    if (timeout <= Duration.zero ||
        route.isEmpty ||
        route.any((segment) =>
            segment.isEmpty || segment == '.' || segment == '..')) {
      throw ArgumentError('Invalid synchronization request');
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
      final String? authorization;
      try {
        authorization = await _authorization();
      } on UploadTransportException {
        rethrow;
      } catch (_) {
        throw UploadTransportException(UploadFailureKind.authentication);
      }
      check();
      if (authorization == null ||
          !RegExp(r'^[A-Za-z0-9._~+/=-]+$').hasMatch(authorization)) {
        throw UploadTransportException(UploadFailureKind.authentication);
      }

      final request = await client.openUrl(method, _uri(route, query));
      check();
      request.followRedirects = false;
      request.headers.set(
        HttpHeaders.authorizationHeader,
        'Bearer $authorization',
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
