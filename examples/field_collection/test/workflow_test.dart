import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:ui' as ui;

import 'package:field_collection_example/field_session.dart';
import 'package:field_collection_example/main.dart';
import 'package:flutter/material.dart';
import 'package:flutter/rendering.dart';
import 'package:flutter/services.dart';
import 'package:flutter_secure_storage/flutter_secure_storage.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:gada_sync_flutter/gada_sync_flutter.dart';

const capture = bool.fromEnvironment('CAPTURE_SCREENSHOTS');

void main() {
  testWidgets(
    'offline collection, reconnect, review and correction via the reference API',
    (tester) async {
      tester.view.physicalSize = const Size(390, 900);
      tester.view.devicePixelRatio = 1;
      addTearDown(tester.view.resetPhysicalSize);
      addTearDown(tester.view.resetDevicePixelRatio);

      final temp = Directory.systemTemp.createTempSync(
        'field-collection-example-',
      );
      final root = Directory('../..').absolute;
      final db = '${temp.path}/server.sqlite';
      final device = Directory('${temp.path}/device');
      final scope = SyncScope(
        backendId: 'local-demo',
        organizationId: 'fictional-org',
        principalId: 'collector',
        installationId: 'demo-device',
      );
      Process? server;
      FieldSession? session;
      late String token;
      late String scopeId;
      late Uri endpoint;
      final originalOverrides = HttpOverrides.current;
      HttpOverrides.global = null;
      FlutterSecureStorage.setMockInitialValues({});

      Future<dynamic> cli(List<String> args) async {
        final result = await Process.run('python3', [
          '-m',
          'reference_server',
          '--database',
          db,
          ...args,
        ], workingDirectory: root.path);
        expect(result.exitCode, 0, reason: 'Reference API command failed');
        return jsonDecode(result.stdout as String);
      }

      Future<Uri> start(int port) async {
        server = await Process.start('python3', [
          '-m',
          'reference_server',
          '--database',
          db,
          'serve',
          '--port',
          '$port',
        ], workingDirectory: root.path);
        unawaited(server!.stderr.drain<void>());
        final line = await server!.stdout
            .transform(utf8.decoder)
            .transform(const LineSplitter())
            .first
            .timeout(const Duration(seconds: 10));
        return Uri.parse(line.split(' ').last);
      }

      Future<void> stop() async {
        final process = server;
        server = null;
        if (process != null) {
          process.kill();
          await process.exitCode;
        }
      }

      Future<FieldSession> open() async {
        final store = await openFlutterSyncStore(
          scope: scope,
          directory: device,
        );
        final result = FieldSession(
          store: store,
          endpoint: endpoint,
          token: token,
        );
        await result.reload();
        return result;
      }

      final boundary = GlobalKey();
      Future<void> render() async {
        await tester.pumpWidget(
          RepaintBoundary(
            key: boundary,
            child: FieldCollectionApp(session: session!),
          ),
        );
        await tester.pumpAndSettle();
      }

      Future<void> screenshot(String name) async {
        if (!capture) return;
        await tester.runAsync(() async {
          final image =
              await (boundary.currentContext!.findRenderObject()
                      as RenderRepaintBoundary)
                  .toImage(pixelRatio: 2);
          final bytes = await image.toByteData(format: ui.ImageByteFormat.png);
          final file = File('${root.path}/docs/screenshots/$name.png');
          await file.parent.create(recursive: true);
          await file.writeAsBytes(bytes!.buffer.asUint8List());
          image.dispose();
        });
      }

      Future<void> press(Finder finder) async {
        await tester.ensureVisible(finder);
        await tester.pumpAndSettle();
        await tester.runAsync(() async {
          await tester.tap(finder);
          final deadline = DateTime.now().add(const Duration(seconds: 20));
          while (session!.busy && DateTime.now().isBefore(deadline)) {
            await Future<void>.delayed(const Duration(milliseconds: 20));
          }
          expect(session!.busy, isFalse);
        });
        await tester.pumpAndSettle();
      }

      try {
        await tester.runAsync(() async {
          final sdkRoot = Platform.environment['FLUTTER_ROOT'];
          if (capture && sdkRoot == null) {
            throw StateError('FLUTTER_ROOT is required to capture screenshots');
          }
          if (sdkRoot != null) {
            for (final entry in {
              'Roboto': [
                'Roboto-Regular.ttf',
                'Roboto-Medium.ttf',
                'Roboto-Bold.ttf',
              ],
              'MaterialIcons': ['MaterialIcons-Regular.otf'],
            }.entries) {
              final loader = FontLoader(entry.key);
              for (final file in entry.value) {
                loader.addFont(
                  Future.value(
                    ByteData.sublistView(
                      File(
                        '$sdkRoot/bin/cache/artifacts/material_fonts/$file',
                      ).readAsBytesSync(),
                    ),
                  ),
                );
              }
              await loader.load();
            }
          }
          final enrollment =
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
          token = enrollment['accessToken'] as String;
          scopeId = enrollment['scopeId'].toString();
          await cli([
            'publish-form',
            '--scope',
            scopeId,
            '${Directory.current.path}/fixtures/water-point.json',
          ]);
          endpoint = await start(0);
          session = await open();
          expect(await session!.sync(), isTrue);
          expect(session!.forms.single.title, 'Water point inspection');
          await stop();
          session!.setOffline(true);
        });
        await render();
        await tester.tap(find.text('Collect'));
        await tester.pumpAndSettle();
        await tester.enterText(find.byKey(const ValueKey('siteId')), 'WP-014');
        await tester.tap(find.text('Needs repair'));
        await tester.enterText(
          find.byKey(const ValueKey('notes')),
          'Pump handle is loose.',
        );
        await tester.testTextInput.receiveAction(TextInputAction.done);
        await tester.pumpAndSettle();
        await screenshot('01-offline-collection');
        await press(find.text('Save to outbox'));
        expect(session!.status!.pendingCount, 1);
        expect(
          find.text('Saved locally · Awaiting server receipt'),
          findsOneWidget,
        );
        await screenshot('02-pending-sync');

        await tester.pumpWidget(const SizedBox.shrink());
        await tester.runAsync(() async {
          await session!.close();
          endpoint = await start(endpoint.port);
          session = await open();
          expect(session!.status!.pendingCount, 1);
        });
        await render();
        await press(find.text('Sync now'));
        expect(session!.status!.pendingCount, 0);
        expect(session!.records.single.receipt!.revision, 1);
        final original = session!.records.single;
        await screenshot('03-accepted-receipt');

        await tester.runAsync(() async {
          await cli([
            'issue-command',
            '--scope',
            scopeId,
            'return_to_draft',
            '--client-id',
            original.clientId,
            '--reason',
            'Please confirm whether the pump is still usable.',
            '--field',
            '/condition',
          ]);
        });
        await press(find.text('Sync now'));
        expect(
          session!.drafts.single.review!.reason,
          'Please confirm whether the pump is still usable.',
        );
        await press(find.text('Open draft'));
        expect(find.text('Returned for correction'), findsOneWidget);
        await screenshot('04-review-request');
        await tester.tap(find.text('Operational'));
        await tester.pumpAndSettle();
        await press(find.text('Queue correction'));
        expect(session!.status!.pendingCount, 1);
        await press(find.text('Sync now'));
        final corrected = session!.records.single;
        expect(corrected.receipt!.submissionId, original.receipt!.submissionId);
        expect(corrected.receipt!.revision, 2);
        expect(corrected.retainedUpload!.data['condition'], 'Operational');
        await screenshot('05-correction-accepted');
        await tester.runAsync(() async {
          final history =
              await cli(['submissions', '--scope', scopeId]) as List<Object?>;
          expect(history, hasLength(2));
        });
        expect(tester.takeException(), isNull);
      } finally {
        await tester.pumpWidget(const SizedBox.shrink());
        await tester.runAsync(() async {
          await session?.close();
          await stop();
          await temp.delete(recursive: true);
        });
        HttpOverrides.global = originalOverrides;
      }
    },
    timeout: const Timeout(Duration(minutes: 2)),
  );
}
