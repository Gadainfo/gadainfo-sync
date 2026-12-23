import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:gada_sync_gadainfo/gada_sync_gadainfo.dart';
import 'package:test/test.dart';

const org = '11111111-1111-4111-8111-111111111111';
const user = '22222222-2222-4222-8222-222222222222';
const sessionId = '33333333-3333-4333-8333-333333333333';
const secondSession = '44444444-4444-4444-8444-444444444444';
const fullCapabilities = [
  'forms',
  'datasets',
  'submissions',
  'commands',
  'attachments'
];
const deadline = Duration(seconds: 3);

String jwt(DateTime now,
    {String organization = org,
    String principal = user,
    String session = sessionId,
    String? installation,
    String? overrideSession}) {
  String encode(JsonObject value) =>
      base64Url.encode(utf8.encode(jsonEncode(value))).replaceAll('=', '');
  return '${encode({'alg': 'HS256', 'typ': 'JWT'})}.${encode({
        'sub': principal,
        'organizationId': organization,
        'sessionId': overrideSession ?? session,
        'iss': 'gadainfo',
        'aud': 'gadainfo-api',
        'exp':
            now.add(const Duration(minutes: 15)).millisecondsSinceEpoch ~/ 1000,
        if (installation != null) 'syncInstallationId': installation
      })}.fictional-signature';
}

JsonObject claims(String token) => jsonDecode(
        utf8.decode(base64Url.decode(base64Url.normalize(token.split('.')[1]))))
    as JsonObject;

final class MemoryStore implements GadaInfoInstallationStore {
  final records = <String, String>{};
  Future<void> _tail = Future.value();
  bool failReady = false;
  bool failAfterAction = false;
  @override
  Future<T> exclusive<T>(String accountKey,
      Future<T> Function(GadaInfoInstallationSlot) action) async {
    final previous = _tail;
    final release = Completer<void>();
    _tail = release.future;
    await previous;
    try {
      final result = await action(_Slot(this, accountKey));
      if (failAfterAction) {
        failAfterAction = false;
        throw StateError('Fictional transaction commit interruption');
      }
      return result;
    } finally {
      release.complete();
    }
  }

  JsonObject record(String key) => jsonDecode(records[key]!) as JsonObject;
}

final class _Slot implements GadaInfoInstallationSlot {
  final MemoryStore store;
  final String key;
  _Slot(this.store, this.key);
  @override
  Future<String?> read() async => store.records[key];
  @override
  Future<void> write(String value) async {
    if (store.failReady &&
        (jsonDecode(value) as JsonObject)['state'] == 'ready') {
      store.failReady = false;
      throw StateError('Fictional storage write interruption');
    }
    store.records[key] = value;
  }
}

final class Fixture {
  late HttpServer server;
  late GadaInfoAccount account;
  late GadaInfoSessionIdentity identity;
  final store = MemoryStore();
  final registered = <String, String>{};
  final revoked = <String>{};
  final requests = <JsonObject>[];
  DateTime now = DateTime.utc(2026, 12, 23, 9);
  bool active = true,
      networkAvailable = true,
      dropRegister = false,
      dropRevoke = false;
  bool wrongScope = false, renewalUnavailable = false, wrongId = false;
  List<String> capabilities = List.of(fullCapabilities);
  String? activeSessionOverride;
  Completer<void>? holdRegister, registrationArrived;
  int get registrations => requests
      .where((r) =>
          r['method'] == 'POST' &&
          (r['body'] as JsonObject)['register'] == true)
      .length;
  int get renewals => requests
      .where((r) =>
          r['method'] == 'POST' &&
          (r['body'] as JsonObject)['register'] != true)
      .length;
  int get formRequests => requests.where((r) => r['method'] == 'GET').length;
  final clients = <GadaInfoEnrollmentClient>[];

  Future<void> start() async {
    server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
    account = GadaInfoAccount(
        coreUri: Uri.parse('http://127.0.0.1:${server.port}/core/'),
        organizationId: org,
        userId: user);
    identity = GadaInfoSessionIdentity(account: account, sessionId: sessionId);
    server.listen((request) async {
      final token =
          request.headers.value(HttpHeaders.authorizationHeader)!.substring(7);
      final decoded = claims(token);
      final body = request.method == 'GET'
          ? <String, Object?>{}
          : jsonDecode(await utf8.decoder.bind(request).join()) as JsonObject;
      requests.add({
        'method': request.method,
        'path': request.uri.path,
        'body': body,
        'claims': decoded
      });
      Future<void> reply(JsonObject value, {int status = 200}) async {
        request.response.statusCode = status;
        request.response.headers.contentType = ContentType.json;
        request.response.write(jsonEncode(value));
        await request.response.close();
      }

      Future<void> drop() async {
        final socket = await request.response.detachSocket(writeHeaders: false);
        socket.destroy();
      }

      if (request.uri.path == '/core/sync/v1/installations' &&
          request.method == 'POST') {
        expect(decoded.containsKey('syncInstallationId'), isFalse);
        final id = body['installationId']! as String,
            secret = body['installationSecret']! as String;
        if (body['register'] == true) {
          expect(store.record(account.storageKey)['id'], id);
          if (revoked.contains(id) ||
              (registered.containsKey(id) && registered[id] != secret)) {
            await reply({}, status: 401);
            return;
          }
          registered[id] = secret;
          registrationArrived?.complete();
          if (holdRegister != null) await holdRegister!.future;
          if (dropRegister) {
            dropRegister = false;
            await drop();
            return;
          }
        } else if (renewalUnavailable) {
          request.response.headers.set(HttpHeaders.retryAfterHeader, '4');
          await reply({'message': 'Fictional provider error'}, status: 429);
          return;
        }
        if (!registered.containsKey(id) ||
            registered[id] != secret ||
            revoked.contains(id)) {
          await reply({}, status: 401);
          return;
        }
        await reply({
          'installationId':
              wrongId ? '55555555-5555-4555-8555-555555555555' : id,
          'accessToken': jwt(now,
              session: decoded['sessionId']! as String,
              installation: id,
              overrideSession: wrongScope ? secondSession : null),
          'expiresIn': 900,
          'capabilities': capabilities
        }, status: 201);
      } else if (request.method == 'DELETE' &&
          request.uri.path.startsWith('/core/sync/v1/installations/')) {
        expect(decoded.containsKey('syncInstallationId'), isFalse);
        final id = request.uri.pathSegments.last,
            secret = body['installationSecret']! as String;
        if (registered.containsKey(id) && registered[id] != secret) {
          await reply({}, status: 404);
          return;
        }
        registered[id] = secret;
        revoked.add(id);
        if (dropRevoke) {
          dropRevoke = false;
          await drop();
          return;
        }
        await reply({'revoked': true});
      } else if (request.method == 'GET' &&
          request.uri.path == '/core/sync/v1/forms') {
        final id = decoded['syncInstallationId'];
        if (id is! String ||
            !registered.containsKey(id) ||
            revoked.contains(id)) {
          await reply({}, status: 401);
          return;
        }
        await reply({
          'type': 'form_changes',
          'protocolVersion': '1.0',
          'fromCursor': null,
          'nextCursor': 'fictional-cursor',
          'hasMore': false,
          'changes': []
        });
      } else {
        fail('Unexpected fixture request');
      }
    });
  }

  GadaInfoEnrollmentClient client(
      {GadaInfoSessionIdentity? asIdentity,
      GadaInfoSessionProvider? provider,
      Duration timeout = deadline}) {
    final bound = asIdentity ?? identity;
    final client = GadaInfoEnrollmentClient(
        identity: bound,
        store: store,
        session: provider ??
            () async => networkAvailable
                ? GadaInfoSession(
                    identity: bound,
                    accessToken: jwt(now,
                        session: activeSessionOverride ?? bound.sessionId))
                : null,
        isSessionCurrent: () => active,
        clock: () => now,
        enrollmentTimeout: timeout,
        allowInsecureLoopback: true);
    clients.add(client);
    return client;
  }

  Future<FormChangePage> forms(GadaInfoSyncConnection c) =>
      c.forms.downloadChanges(cursor: null, limit: 1, timeout: deadline);
  Future<void> close() async {
    for (final client in clients) {
      client.close();
    }
    await server.close(force: true);
  }
}

Matcher transportFailure(UploadFailureKind kind) =>
    isA<UploadTransportException>().having((e) => e.kind, 'kind', kind);
Matcher localFailure(GadaInfoInstallationFailure kind) =>
    isA<GadaInfoInstallationException>()
        .having((e) => e.failure, 'failure', kind);

void main() {
  late Fixture fixture;
  setUp(() async {
    fixture = Fixture();
    await fixture.start();
  });
  tearDown(() async {
    await fixture.close();
  });

  test(
      'enrolls once, separates user and scoped tokens, and reopens offline with a stable identity',
      () async {
    final client = fixture.client();
    final results = await Future.wait([client.open(), client.open()]);
    final connection = results.first;
    expect(identical(connection, results.last), isTrue);
    expect(connection.capabilities, Set.of(GadaInfoCapability.values));
    expect(connection.scope.organizationId, org);
    expect(connection.scope.principalId, user);
    expect(fixture.registrations, 1);
    expect(fixture.store.record(fixture.account.storageKey)['state'], 'ready');
    expect(
        fixture.store
            .record(fixture.account.storageKey)
            .containsKey('accessToken'),
        isFalse);
    await fixture.forms(connection);
    expect(fixture.requests.last['claims'],
        containsPair('syncInstallationId', connection.scope.installationId));
    expect(fixture.renewals, 0);
    client.close();
    fixture.networkAvailable = false;
    final nextIdentity = GadaInfoSessionIdentity(
        account: fixture.account, sessionId: secondSession);
    final reopenedClient = fixture.client(asIdentity: nextIdentity);
    final reopened = await reopenedClient.open();
    expect(reopened.scope, connection.scope);
    expect(fixture.renewals, 0);
    await expectLater(fixture.forms(reopened),
        throwsA(transportFailure(UploadFailureKind.authentication)));
    expect(fixture.renewals, 0);
    fixture.networkAvailable = true;
    await fixture.forms(reopened);
    expect(fixture.renewals, 1);
    expect((fixture.requests.last['claims'] as JsonObject)['sessionId'],
        secondSession);
  });
  test('lost enrollment response replays the same pending identity and secret',
      () async {
    fixture.dropRegister = true;
    final first = fixture.client();
    await expectLater(first.open(), throwsA(isA<UploadTransportException>()));
    final pending = fixture.store.record(fixture.account.storageKey);
    expect(pending['state'], 'pending');
    first.close();
    final recovered = await fixture.client().open();
    expect(recovered.scope.installationId, pending['id']);
    expect(fixture.registrations, 2);
    expect(fixture.registered.length, 1);
    expect(fixture.requests.first['body'], fixture.requests.last['body']);
  });
  test('failed ready commit leaves an exact durable enrollment retry',
      () async {
    fixture.store.failReady = true;
    await expectLater(fixture.client().open(),
        throwsA(localFailure(GadaInfoInstallationFailure.storageUnavailable)));
    final pending = fixture.store.record(fixture.account.storageKey);
    expect(pending['state'], 'pending');
    final restored = await fixture.client().open();
    expect(restored.scope.installationId, pending['id']);
    expect(fixture.registered.length, 1);
  });
  test('failed store transaction cannot expose an unconfirmed connection',
      () async {
    fixture.store.failAfterAction = true;
    final client = fixture.client();
    await expectLater(client.open(),
        throwsA(localFailure(GadaInfoInstallationFailure.storageUnavailable)));
    final saved = fixture.store.record(fixture.account.storageKey);
    final restored = await client.open();
    expect(restored.scope.installationId, saved['id']);
    expect(fixture.registrations, 1);
    await fixture.forms(restored);
    expect(fixture.renewals, 1);
  });
  test(
      'renews ahead of expiry, coalesces concurrent callers and preserves rate-limit failures',
      () async {
    final c = await fixture.client().open();
    fixture.now = fixture.now.add(const Duration(minutes: 14, seconds: 5));
    await Future.wait([fixture.forms(c), fixture.forms(c), fixture.forms(c)]);
    expect(fixture.renewals, 1);
    expect(fixture.formRequests, 3);
    fixture.now = fixture.now.add(const Duration(minutes: 15));
    fixture.renewalUnavailable = true;
    await expectLater(
        fixture.forms(c),
        throwsA(isA<UploadTransportException>()
            .having((e) => e.kind, 'kind', UploadFailureKind.throttled)
            .having((e) => e.retryAfter, 'retryAfter',
                const Duration(seconds: 4))));
    expect(fixture.formRequests, 3);
    fixture.renewalUnavailable = false;
    await c.refreshCredentials();
    await fixture.forms(c);
    expect(fixture.formRequests, 4);
    expect(fixture.renewals, 3);
  });
  test('does not send credentials from another account or login session',
      () async {
    fixture.activeSessionOverride = secondSession;
    await expectLater(fixture.client().open(),
        throwsA(transportFailure(UploadFailureKind.authentication)));
    expect(fixture.requests, isEmpty);
    final foreign = GadaInfoSessionIdentity(
        account: fixture.account, sessionId: secondSession);
    await expectLater(
        fixture
            .client(
                provider: () async => GadaInfoSession(
                    identity: foreign,
                    accessToken: jwt(fixture.now, session: secondSession)))
            .open(),
        throwsA(transportFailure(UploadFailureKind.authentication)));
    expect(fixture.requests, isEmpty);
  });
  test(
      'invalid response scope or ID leaves pending credentials and never exposes a transport',
      () async {
    fixture.wrongScope = true;
    await expectLater(
        fixture.client().open(),
        throwsA(
            isA<FormatException>().having((e) => e.source, 'source', isNull)));
    expect(
        fixture.store.record(fixture.account.storageKey)['state'], 'pending');
    fixture.wrongScope = false;
    fixture.wrongId = true;
    await expectLater(fixture.client().open(), throwsFormatException);
    fixture.wrongId = false;
    final c = await fixture.client().open();
    expect(fixture.registered.length, 1);
    await fixture.forms(c);
  });
  test(
      'revocation persists intent, retries an unconfirmed response, and requires explicit replacement',
      () async {
    final client = fixture.client(), c = await client.open();
    fixture.dropRevoke = true;
    await expectLater(
        client.revoke(), throwsA(isA<UploadTransportException>()));
    expect(
        fixture.store.record(fixture.account.storageKey)['state'], 'revoking');
    await expectLater(fixture.forms(c),
        throwsA(transportFailure(UploadFailureKind.authentication)));
    final next = fixture.client();
    await expectLater(next.open(),
        throwsA(localFailure(GadaInfoInstallationFailure.revocationPending)));
    await next.revoke();
    final record = fixture.store.record(fixture.account.storageKey);
    expect(record['state'], 'revoked');
    expect(record['secret'], isNull);
    await expectLater(next.open(),
        throwsA(localFailure(GadaInfoInstallationFailure.revoked)));
    final replacement = await next.openNewInstallation();
    expect(replacement.scope.installationId, isNot(c.scope.installationId));
    expect(fixture.revoked, contains(c.scope.installationId));
  });
  test(
      'a pending registration can be revoked even if no enrollment reached the server',
      () async {
    fixture.networkAvailable = false;
    final client = fixture.client();
    await expectLater(client.open(),
        throwsA(transportFailure(UploadFailureKind.authentication)));
    final id = fixture.store.record(fixture.account.storageKey)['id'];
    expect(fixture.registered, isEmpty);
    fixture.networkAvailable = true;
    await client.revoke();
    expect(fixture.revoked, contains(id));
    expect(
        fixture.store.record(fixture.account.storageKey)['state'], 'revoked');
    await expectLater(client.open(),
        throwsA(localFailure(GadaInfoInstallationFailure.revoked)));
  });
  test('a scope change during enrollment fences a late reply', () async {
    fixture.holdRegister = Completer<void>();
    fixture.registrationArrived = Completer<void>();
    final client = fixture.client();
    final opening = client.open();
    final failure =
        expectLater(opening, throwsA(isA<UploadTransportException>()));
    await fixture.registrationArrived!.future;
    fixture.active = false;
    fixture.holdRegister!.complete();
    await failure;
    expect(
        fixture.store.record(fixture.account.storageKey)['state'], 'pending');
    expect(fixture.formRequests, 0);
  });
  test(
      'revocation racing registration fences the open and preserves the revoked identity',
      () async {
    fixture.holdRegister = Completer<void>();
    fixture.registrationArrived = Completer<void>();
    final client = fixture.client();
    final opening = client.open();
    final failure = expectLater(
        opening, throwsA(transportFailure(UploadFailureKind.authentication)));
    await fixture.registrationArrived!.future;
    final revocation = client.revoke();
    fixture.holdRegister!.complete();
    await failure;
    await revocation;
    expect(
        fixture.store.record(fixture.account.storageKey)['state'], 'revoked');
    expect(fixture.registered.length, 1);
    expect(fixture.revoked.length, 1);
  });
  test(
      'capability downgrade retires the old connection and reopens the same installation',
      () async {
    final client = fixture.client(), c = await client.open();
    fixture.capabilities = ['forms', 'submissions'];
    await expectLater(c.refreshCredentials(),
        throwsA(localFailure(GadaInfoInstallationFailure.capabilitiesChanged)));
    await expectLater(fixture.forms(c),
        throwsA(transportFailure(UploadFailureKind.authentication)));
    final reopened = await client.open();
    expect(reopened.scope, c.scope);
    expect(reopened.attachments, isNull);
    expect(reopened.datasets, isNull);
    expect(reopened.commands, isNull);
    await fixture.forms(reopened);
  });
  test(
      'corrupt secure records fail closed and canonical deployment roots isolate accounts',
      () async {
    final canonical = GadaInfoAccount(
        coreUri: Uri.parse('${fixture.account.coreUri}/'),
        organizationId: org,
        userId: user);
    expect(canonical.storageKey, fixture.account.storageKey);
    final foreign = GadaInfoAccount(
        coreUri: Uri.parse('https://other.example/core'),
        organizationId: org,
        userId: user);
    expect(foreign.storageKey, isNot(fixture.account.storageKey));
    fixture.store.records[fixture.account.storageKey] = 'corrupt';
    await expectLater(fixture.client().open(),
        throwsA(localFailure(GadaInfoInstallationFailure.invalidRecord)));
    expect(fixture.requests, isEmpty);
    expect(
        () => GadaInfoAccount(
            coreUri: Uri.parse('https://example.test/core?token=fictional'),
            organizationId: org,
            userId: user),
        throwsArgumentError);
    expect(
        () => GadaInfoSession.fromAccessToken(
            account: fixture.account,
            accessToken: jwt(fixture.now, principal: org)),
        throwsFormatException);
  });
}
