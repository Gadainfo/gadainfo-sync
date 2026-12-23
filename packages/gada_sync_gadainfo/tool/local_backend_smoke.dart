/// Local integration harness used with a disposable GadaInfo backend.
/// Reads fictional fixture credentials from stdin; never prints credentials.
library;

import 'dart:convert';
import 'dart:io';

import 'package:gada_sync_gadainfo/gada_sync_gadainfo.dart';

final class _FixtureStore
    implements GadaInfoInstallationStore, GadaInfoInstallationSlot {
  String? _record;
  bool _locked = false;
  @override
  Future<T> exclusive<T>(String accountKey,
      Future<T> Function(GadaInfoInstallationSlot) action) async {
    if (_locked) {
      throw StateError('Concurrent fixture access');
    }
    _locked = true;
    try {
      return await action(this);
    } finally {
      _locked = false;
    }
  }

  @override
  Future<String?> read() async => _record;
  @override
  Future<void> write(String value) async {
    _record = value;
  }
}

void _require(bool condition) {
  if (!condition) throw StateError('Local backend verification failed');
}

Future<void> main() async {
  GadaInfoEnrollmentClient? client;
  try {
    final input =
        jsonDecode(await stdin.transform(utf8.decoder).join()) as JsonObject;
    final root = Uri.parse(input['coreUri']! as String);
    _require(root.scheme == 'http' &&
        const ['127.0.0.1', '::1'].contains(root.host));
    final account = GadaInfoAccount(
        coreUri: root,
        organizationId: input['organizationId']! as String,
        userId: input['userId']! as String);
    final session = GadaInfoSession.fromAccessToken(
        account: account, accessToken: input['accessToken']! as String);
    final store = _FixtureStore();
    bool online = true;
    GadaInfoEnrollmentClient openClient() => GadaInfoEnrollmentClient(
        identity: session.identity,
        store: store,
        session: () async => online ? session : null,
        isSessionCurrent: () => true,
        allowInsecureLoopback: true);
    client = openClient();
    final connected = await client.open();
    _require(connected.capabilities.containsAll(GadaInfoCapability.values));
    const timeout = Duration(seconds: 15);
    String? cursor;
    FormDefinition? definition;
    for (var pageNumber = 0; pageNumber < 10; pageNumber++) {
      final page = await connected.forms
          .downloadChanges(cursor: cursor, limit: 100, timeout: timeout);
      for (final change in page.changes) {
        if (change.formId == input['formId']) {
          definition = change.definition;
          break;
        }
      }
      if (definition != null || !page.hasMore) {
        break;
      }
      cursor = page.nextCursor;
    }
    _require(definition != null);
    final upload = SubmissionUpload.fromJson({
      'operationId': input['operationId'],
      'clientId': input['clientId'],
      'formId': definition!.formId,
      'formVersion': definition.version,
      'collectedAt': DateTime.now().toUtc().toIso8601String(),
      'data': input['data']
    });
    final batch = SubmissionBatch.fromSubmissions([upload]);
    final first = (await connected.submissions.upload(batch, timeout: timeout))
        .results
        .single;
    _require(first.status == SubmissionReceiptStatus.accepted &&
        first.revision == 1);
    final replay = (await connected.submissions.upload(batch, timeout: timeout))
        .results
        .single;
    _require(replay.status == SubmissionReceiptStatus.alreadyAccepted &&
        replay.submissionId == first.submissionId);
    client.close();
    online = false;
    client = openClient();
    final reopened = await client.open();
    _require(reopened.scope == connected.scope);
    online = true;
    await reopened.refreshCredentials();
    final renewed = (await reopened.submissions.upload(batch, timeout: timeout))
        .results
        .single;
    _require(renewed.status == SubmissionReceiptStatus.alreadyAccepted &&
        renewed.submissionId == first.submissionId);
    await client.revoke();
    try {
      await client.open();
      throw StateError('Revoked installation reopened');
    } on GadaInfoInstallationException catch (error) {
      _require(error.failure == GadaInfoInstallationFailure.revoked);
    }
    stdout.writeln(jsonEncode({
      'installationId': connected.scope.installationId,
      'submissionId': first.submissionId,
      'verified': true
    }));
  } catch (error) {
    stderr.writeln(
        'Local GadaInfo adapter verification failed (${error.runtimeType})');
    exitCode = 1;
  } finally {
    client?.close();
  }
}
