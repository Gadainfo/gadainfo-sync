import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:gada_sync_core/gada_sync_core.dart';
import 'package:gada_sync_http/gada_sync_http.dart';
import 'package:test/test.dart';

import '../../gada_sync_core/test/support/disk_store.dart' as demo;

JsonObject fixture(String name) =>
    jsonDecode(File('../../protocol/v1/examples/$name.json').readAsStringSync())
        as JsonObject;

Future<void> sendJson(HttpResponse response, JsonObject body) async {
  response.headers.contentType = ContentType.json;
  response.write(jsonEncode(body));
  await response.close();
}

void main() {
  late HttpServer server;
  late SyncHttpTransport transport;
  late bool active;
  late SyncHttpAuthorization? credential;
  late Future<void> Function(HttpRequest) handle;
  late Directory directory;
  final scope = demo.scope;
  const deadline = Duration(seconds: 3);
  final bearer =
      SyncHttpAuthorization(scope: scope, accessToken: 'fictional-token');

  SyncHttpTransport create({
    Uri? root,
    int maxResponseBytes = 16 * 1024 * 1024,
    int maxRequestBytes = 16 * 1024 * 1024,
    SyncAuthorizationProvider? authorization,
    bool allowInsecureLoopback = true,
  }) =>
      SyncHttpTransport(
        baseUri: root ?? Uri.parse('http://127.0.0.1:${server.port}/gateway/'),
        scope: scope,
        authorization: authorization ?? () async => credential,
        isScopeCurrent: () => active,
        maxResponseBytes: maxResponseBytes,
        maxRequestBytes: maxRequestBytes,
        allowInsecureLoopback: allowInsecureLoopback,
      );

  TypeMatcher<UploadTransportException> failure(UploadFailureKind kind) =>
      isA<UploadTransportException>().having((e) => e.kind, 'kind', kind);

  setUp(() async {
    server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
    active = true;
    credential = bearer;
    directory = await Directory.systemTemp.createTemp('gada-http-');
    transport = create();
    handle = (_) async => fail('Unexpected HTTP request');
    server.listen((request) async {
      await handle(request);
    });
  });
  tearDown(() async {
    transport.close();
    await server.close(force: true);
    await directory.delete(recursive: true);
  });

  test('only HTTPS or explicitly enabled literal loopback HTTP is accepted',
      () {
    for (final root in [
      'http://example.test',
      'https://name:pass@example.test',
      'https://example.test?token=fictional',
      'https://example.test#fragment',
      'https:///missing',
      'file:///tmp/example'
    ]) {
      expect(() => create(root: Uri.parse(root)), throwsArgumentError);
    }
    expect(() => create(allowInsecureLoopback: false), throwsArgumentError);
    create(root: Uri.parse('https://example.test/api')).close();
  });

  test('all protocol routes, query encoding, JSON bodies and binary chunks',
      () async {
    const cursor = 'a+/=?&#% ☀';
    const datasetId = 'roster/a?b#c';
    final manifest =
        AttachmentManifest.fromJson(fixture('attachment-manifest'));
    final progress = fixture('attachment-progress');
    final calls = <String>[];
    handle = (request) async {
      expect(request.headers.value(HttpHeaders.authorizationHeader),
          'Bearer fictional-token');
      expect(
          request.headers.value(HttpHeaders.acceptHeader), 'application/json');
      final route = request.uri.pathSegments.skip(3).join('/');
      calls.add('${request.method} $route');
      switch (route) {
        case 'forms':
          expect(request.uri.queryParameters, {'limit': '7', 'cursor': cursor});
          await sendJson(request.response, fixture('form-changes'));
        case 'datasets':
          expect(request.uri.queryParameters, {'limit': '7'});
          await sendJson(request.response, fixture('dataset-changes'));
        case 'datasets/items':
          expect(request.uri.queryParameters, {
            'limit': '7',
            'cursor': cursor,
            'datasetId': datasetId,
            'version': '1',
          });
          await sendJson(request.response, fixture('dataset-items'));
        case 'submissions':
          expect(jsonDecode(await utf8.decoder.bind(request).join()),
              fixture('submission-batch'));
          await sendJson(request.response, fixture('submission-receipts'));
        case 'commands':
          expect(request.uri.queryParameters, {'limit': '7'});
          await sendJson(request.response, fixture('command-batch'));
        case 'commands/receipts':
          expect(jsonDecode(await utf8.decoder.bind(request).join()),
              fixture('command-receipts'));
          await sendJson(
              request.response, fixture('command-receipt-acknowledgements'));
        case 'attachments/00000030-1111-4111-8111-000000000030':
          expect(jsonDecode(await utf8.decoder.bind(request).join()),
              manifest.toJson());
          await sendJson(request.response, progress);
        case 'attachments/00000030-1111-4111-8111-000000000030/chunks':
          expect(request.uri.queryParameters, {'offset': '0'});
          expect(request.headers.value('X-Chunk-SHA256'), manifest.sha256);
          expect(request.headers.contentType?.mimeType,
              'application/octet-stream');
          expect(await request.expand((bytes) => bytes).toList(),
              List.filled(28, 42));
          await sendJson(request.response, progress);
        default:
          fail('Unexpected route');
      }
    };
    expect(
        (await transport.forms
                .downloadChanges(cursor: cursor, limit: 7, timeout: deadline))
            .toJson(),
        fixture('form-changes'));
    expect(
        (await transport.datasets
                .downloadChanges(cursor: null, limit: 7, timeout: deadline))
            .toJson(),
        fixture('dataset-changes'));
    expect(
        (await transport.datasets.downloadItems(
                datasetId: datasetId,
                version: 1,
                cursor: cursor,
                limit: 7,
                timeout: deadline))
            .toJson(),
        fixture('dataset-items'));
    expect(
        (await transport.submissions.upload(
                SubmissionBatch.fromJson(fixture('submission-batch')),
                timeout: deadline))
            .toJson(),
        fixture('submission-receipts'));
    expect(
        (await transport.commands.downloadCommands(limit: 7, timeout: deadline))
            .toJson(),
        fixture('command-batch'));
    expect(
        (await transport.commands.acknowledgeCommands(
                CommandReceipts.fromJson(fixture('command-receipts')),
                timeout: deadline))
            .toJson(),
        fixture('command-receipt-acknowledgements'));
    expect(
        (await transport.attachments.inspect(manifest, timeout: deadline))
            .toJson(),
        progress);
    expect(
        (await transport.attachments.uploadChunk(manifest,
                offset: 0,
                bytes: Uint8List.fromList(List.filled(28, 42)),
                sha256: manifest.sha256,
                timeout: deadline))
            .toJson(),
        progress);
    expect(calls, [
      'GET forms',
      'GET datasets',
      'GET datasets/items',
      'POST submissions',
      'GET commands',
      'POST commands/receipts',
      'PUT attachments/${manifest.attachmentId}',
      'PUT attachments/${manifest.attachmentId}/chunks',
    ]);
  });

  test('different credentials, missing session and scope change fail closed',
      () async {
    credential = SyncHttpAuthorization(
        scope: SyncScope(
          backendId: scope.backendId,
          organizationId: 'other',
          principalId: scope.principalId,
          installationId: scope.installationId,
        ),
        accessToken: 'fictional-other');
    Future<FormChangePage> get() => transport.forms
        .downloadChanges(cursor: null, limit: 1, timeout: deadline);
    await expectLater(
        get(), throwsA(failure(UploadFailureKind.authentication)));
    credential = null;
    await expectLater(
        get(), throwsA(failure(UploadFailureKind.authentication)));
    credential = bearer;
    handle = (request) async {
      active = false;
      await sendJson(request.response, fixture('form-changes'));
    };
    await expectLater(
        get(), throwsA(failure(UploadFailureKind.authentication)));
    await expectLater(
        get(), throwsA(failure(UploadFailureKind.authentication)));
  });

  test('redirects never forward credentials or bodies', () async {
    var calls = 0;
    handle = (request) async {
      calls++;
      request.response.statusCode = 307;
      request.response.headers.set(HttpHeaders.locationHeader, '/redirected');
      await request.response.close();
    };
    await expectLater(
        transport.forms
            .downloadChanges(cursor: null, limit: 1, timeout: deadline),
        throwsA(failure(UploadFailureKind.unknown)));
    expect(calls, 1);
  });

  test('authentication and retry hints are typed without response payloads',
      () async {
    var status = 429;
    var retry = '5';
    handle = (request) async {
      request.response.statusCode = status;
      request.response.headers.set(HttpHeaders.retryAfterHeader, retry);
      await sendJson(
          request.response, {'privateMessage': 'FICTIONAL-PRIVATE-MARKER'});
    };
    Future<FormChangePage> get() => transport.forms
        .downloadChanges(cursor: null, limit: 1, timeout: deadline);
    await expectLater(
        get(),
        throwsA(failure(UploadFailureKind.throttled).having(
            (e) => e.retryAfter, 'retryAfter', const Duration(seconds: 5))));
    status = 503;
    retry = HttpDate.format(
        DateTime.now().toUtc().add(const Duration(seconds: 10)));
    await expectLater(
        get(),
        throwsA(isA<UploadTransportException>()
            .having((e) => e.kind, 'kind', UploadFailureKind.server)
            .having((e) => e.retryAfter?.inSeconds, 'retryAfter',
                inInclusiveRange(7, 10))));
    status = 401;
    await expectLater(
        get(), throwsA(failure(UploadFailureKind.authentication)));
  });

  test(
      'malformed and oversized streaming responses fail without leaking bodies',
      () async {
    transport.close();
    transport = create(maxResponseBytes: 128);
    final errors = ['{"secret":"FICTIONAL-PRIVATE-MARKER"', 'x' * 256];
    handle = (request) async {
      request.response.headers.contentType = ContentType.json;
      request.response.bufferOutput = false;
      request.response.write(errors.removeAt(0));
      await request.response.close();
    };
    for (var i = 0; i < 2; i++) {
      await expectLater(
          transport.forms
              .downloadChanges(cursor: null, limit: 1, timeout: deadline),
          throwsA(isA<FormatException>()
              .having((e) => e.source, 'source', isNull)));
    }
  });

  test('request limits and malformed binary coordinates fail before I/O',
      () async {
    transport.close();
    transport = create(maxRequestBytes: 128);
    await expectLater(
        transport.submissions.upload(
            SubmissionBatch.fromJson(fixture('submission-batch')),
            timeout: deadline),
        throwsFormatException);
    final manifest =
        AttachmentManifest.fromJson(fixture('attachment-manifest'));
    expect(
        () => transport.attachments.uploadChunk(manifest,
            offset: 1,
            bytes: Uint8List(27),
            sha256: manifest.sha256,
            timeout: deadline),
        throwsArgumentError);
  });

  test('compressed response is bounded by decoded bytes', () async {
    transport.close();
    transport = create(maxResponseBytes: 128);
    final compressed = gzip.encode(utf8.encode('{"data":"${'x' * 4096}"}'));
    expect(compressed.length, lessThan(128));
    handle = (request) async {
      request.response.headers.contentType = ContentType.json;
      request.response.headers.set(HttpHeaders.contentEncodingHeader, 'gzip');
      request.response.contentLength = compressed.length;
      request.response.add(compressed);
      await request.response.close();
    };
    await expectLater(
        transport.forms
            .downloadChanges(cursor: null, limit: 1, timeout: deadline),
        throwsA(isA<FormatException>().having((e) => e.message, 'message',
            'Synchronization response exceeds byte limit')));
  });

  test('timeout includes slow credential resolution and prevents late sends',
      () async {
    transport.close();
    final authorization = Completer<SyncHttpAuthorization?>();
    transport = create(authorization: () => authorization.future);
    await expectLater(
        transport.forms.downloadChanges(
            cursor: null, limit: 1, timeout: const Duration(milliseconds: 50)),
        throwsA(failure(UploadFailureKind.timeout)));
    authorization.complete(bearer);
    await Future<void>.delayed(const Duration(milliseconds: 50));
  });

  test('deadline aborts an unfinished response body', () async {
    final started = Completer<void>();
    final release = Completer<void>();
    handle = (request) async {
      request.response.headers.contentType = ContentType.json;
      request.response.bufferOutput = false;
      request.response.write('{"type":');
      await request.response.flush();
      started.complete();
      await release.future;
      try {
        await request.response.close();
      } catch (_) {
        // The peer has already abandoned this incomplete response.
      }
    };
    final pending = transport.forms.downloadChanges(
        cursor: null, limit: 1, timeout: const Duration(milliseconds: 200));
    try {
      await started.future.timeout(deadline);
      await expectLater(pending, throwsA(failure(UploadFailureKind.timeout)));
    } finally {
      release.complete();
    }
  });

  test('lost upload reply leaves operation pending and replay accepts same ID',
      () async {
    final store =
        demo.DiskTestStore(scope, File('${directory.path}/queue.json'));
    final clock = demo.TestClock();
    final outbox =
        PersistentSubmissionOutbox(persistence: store, clock: () => clock.now);
    await OfflineFormCatalog(persistence: store)
        .syncOnce(demo.DefinitionTransport(
      scope,
      (cursor) => demo.formPage(cursor, 'initial', [
        demo.publishDefinition(demo.demoDefinition('demo-attendance')),
      ]),
    ));
    final original = demo.upload(1);
    await outbox.enqueue(original);
    final seen = <String>[];
    handle = (request) async {
      final batch = SubmissionBatch.fromJson(
          jsonDecode(await utf8.decoder.bind(request).join()));
      expect(batch.submissions.single.toJson(), original.toJson());
      seen.add(batch.submissions.single.operationId);
      if (seen.length == 1) {
        // The fictional server commits the operation but drops the response.
        final socket = await request.response.detachSocket(writeHeaders: false);
        socket.destroy();
        return;
      }
      await sendJson(request.response,
          demo.reply([demo.accept(original, replay: true)]).toJson());
    };
    final coordinator = SubmissionSyncCoordinator(
        outbox: outbox, transport: transport.submissions);
    addTearDown(coordinator.close);
    expect((await coordinator.syncOnce()).status,
        SubmissionSyncStatus.transportFailed);
    expect((await outbox.readStatus()).acceptedCount, 0);
    clock.advance(const Duration(days: 1));
    expect((await coordinator.syncOnce()).acceptedCount, 1);
    expect(seen, [original.operationId, original.operationId]);
  });
}
