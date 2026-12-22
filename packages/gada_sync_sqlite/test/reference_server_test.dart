import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:gada_sync_core/gada_sync_core.dart';
import 'package:gada_sync_http/gada_sync_http.dart';
import 'package:gada_sync_sqlite/gada_sync_sqlite.dart';
import 'package:test/test.dart';

import '../../gada_sync_core/test/support/disk_store.dart' as demo;
import 'support/fictional_keys.dart';

void main() {
  test(
    'offline encrypted capture, restart, real HTTP submission and purge',
    () async {
      final directory = await Directory.systemTemp.createTemp(
        'gada-native-http-',
      );
      final root = Directory('../..').absolute.path;
      final database = '${directory.path}/reference.sqlite';
      final device = Directory('${directory.path}/device');
      final keys = Keys();
      final scope = demo.scope;
      final clock = demo.TestClock();
      Process? server;
      EncryptedSqliteStore? store;
      SyncHttpTransport? http;
      SyncPassCoordinator? pass;

      Future<Object?> cli(List<String> args) async {
        final result = await Process.run('python3', [
          '-m',
          'reference_server',
          '--database',
          database,
          ...args,
        ], workingDirectory: root);
        expect(result.exitCode, 0, reason: 'Reference server CLI failed');
        return jsonDecode(result.stdout as String);
      }

      Future<Uri> startServer() async {
        final process = await Process.start('python3', [
          '-m',
          'reference_server',
          '--database',
          database,
          'serve',
          '--port',
          '0',
        ], workingDirectory: root);
        server = process;
        unawaited(process.stderr.drain<void>());
        final line = await process.stdout
            .transform(utf8.decoder)
            .transform(const LineSplitter())
            .first
            .timeout(const Duration(seconds: 10));
        return Uri.parse(line.split(' ').last);
      }

      Future<void> stopServer() async {
        final process = server;
        server = null;
        if (process != null) {
          process.kill();
          await process.exitCode.timeout(const Duration(seconds: 5));
        }
      }

      Future<void> closeDevice() async {
        await pass?.close();
        http?.close();
        await store?.close();
        pass = null;
        http = null;
        store = null;
      }

      try {
        final enrolled =
            await cli([
                  'enroll',
                  '--organization',
                  scope.organizationId,
                  '--principal',
                  scope.principalId,
                  '--installation',
                  scope.installationId,
                ])
                as JsonObject;
        final scopeId = enrolled['scopeId'].toString();
        final token = enrolled['accessToken'] as String;
        final examples = '$root/protocol/v1/examples';
        final changes = DatasetChangePage.fromJson(
          jsonDecode(File('$examples/dataset-changes.json').readAsStringSync()),
        );
        final items = DatasetItemPage.fromJson(
          jsonDecode(File('$examples/dataset-items.json').readAsStringSync()),
        );
        final manifestFile = File('${directory.path}/manifest.json')
          ..writeAsStringSync(
            jsonEncode(changes.changes.single.manifest!.toJson()),
          );
        final itemsFile = File('${directory.path}/items.json')
          ..writeAsStringSync(
            jsonEncode(items.items.map((item) => item.toJson()).toList()),
          );
        await cli([
          'publish-dataset',
          '--scope',
          scopeId,
          manifestFile.path,
          itemsFile.path,
        ]);
        await cli([
          'publish-form',
          '--scope',
          scopeId,
          '$examples/dataset-bound-form.json',
        ]);

        Future<SyncPassCoordinator> openDevice(Uri uri) async {
          final opened = await EncryptedSqliteStore.open(
            directory: device,
            scope: scope,
            keys: keys,
          );
          store = opened;
          final transport = SyncHttpTransport(
            baseUri: uri,
            scope: scope,
            allowInsecureLoopback: true,
            authorization: () async =>
                SyncHttpAuthorization(scope: scope, accessToken: token),
            isScopeCurrent: () => true,
          );
          http = transport;
          final result = SyncPassCoordinator(
            persistence: opened,
            clock: () => clock.now,
            submissionTransport: transport.submissions,
            formTransport: transport.forms,
            datasetTransport: transport.datasets,
          );
          pass = result;
          return result;
        }

        final first = await openDevice(await startServer());
        expect((await first.runOnce()).hasFailures, isFalse);
        final form = (await first.forms.listAvailable()).single;
        expect(form.formId, 'roster-attendance');
        expect((await first.datasets.search('demo-roster', 1)).length, 2);

        await stopServer();
        final draft = await first.outbox.createDraft(
          formId: form.formId,
          formVersion: form.version,
          data: {'employeeId': 'DEMO-001', 'attendance': 'present'},
        );
        await first.outbox.submitDraft(draft);
        expect((await first.runOnce(refreshRemote: false)).hasFailures, isTrue);
        expect((await first.outbox.readStatus()).pendingCount, 1);
        await closeDevice();

        clock.advance(const Duration(days: 1));
        final restarted = await openDevice(await startServer());
        expect((await restarted.outbox.readStatus()).pendingCount, 1);
        expect((await restarted.runOnce()).hasFailures, isFalse);
        final accepted = (await restarted.outbox.findOperation(
          draft.operationId,
        ))!;
        expect(accepted.state, QueuedSubmissionState.accepted);
        expect(accepted.payloadPurged, isTrue);
        expect(accepted.retainedUpload, isNull);
        expect((await restarted.runOnce()).hasFailures, isFalse);
        final records =
            await cli(['submissions', '--scope', scopeId]) as List<Object?>;
        expect(records, hasLength(1));
        final record = records.single as JsonObject;
        final saved = record['submission'] as JsonObject;
        expect(saved['operationId'], draft.operationId);
        expect(saved['data'], {
          'employeeId': 'DEMO-001',
          'attendance': 'present',
        });
      } finally {
        await closeDevice();
        await stopServer();
        await directory.delete(recursive: true);
      }
    },
    timeout: const Timeout(Duration(seconds: 60)),
  );
}
