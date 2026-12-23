import 'dart:typed_data';

import 'package:gada_sync_core/gada_sync_core.dart';

import 'http_connection.dart';

/// The host provides a token that is authorized for exactly one scope.
/// A credential returned for a different installation is never transmitted.
final class SyncHttpAuthorization {
  final SyncScope scope;
  final String accessToken;

  const SyncHttpAuthorization({required this.scope, required this.accessToken});
}

typedef SyncAuthorizationProvider = Future<SyncHttpAuthorization?> Function();

/// Scoped native HTTP transport for the documented v1 endpoint contract.
final class SyncHttpTransport {
  final Uri baseUri;
  final SyncScope scope;
  final int maxResponseBytes;
  final int maxRequestBytes;
  final SyncHttpConnection _connection;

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
  }) : _connection = SyncHttpConnection(
          baseUri: baseUri,
          authorization: () async {
            final credential = await authorization();
            if (credential == null || credential.scope != scope) {
              throw UploadTransportException(UploadFailureKind.authentication);
            }
            return credential.accessToken;
          },
          isCurrent: isScopeCurrent,
          allowInsecureLoopback: allowInsecureLoopback,
          maxResponseBytes: maxResponseBytes,
          maxRequestBytes: maxRequestBytes,
        );

  /// Retire the transport and cancel active local I/O.
  void close() => _connection.close();

  Future<T> _request<T>(
    String method,
    List<String> route,
    T Function(Object?) decode, {
    required Duration timeout,
    Map<String, String>? query,
    JsonObject? json,
    Uint8List? binary,
    String? chunkHash,
  }) =>
      _connection.request(method, route, decode,
          timeout: timeout,
          query: query,
          json: json,
          binary: binary,
          chunkHash: chunkHash);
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
