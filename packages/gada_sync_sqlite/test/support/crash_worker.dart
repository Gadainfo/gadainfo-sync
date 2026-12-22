import 'dart:convert';
import 'dart:io';

import 'package:gada_sync_core/gada_sync_core.dart';
import 'package:gada_sync_sqlite/gada_sync_sqlite.dart';

import '../../../gada_sync_core/test/support/disk_store.dart' as demo;
import 'fictional_keys.dart';

/// Child process for crash recovery. Key material is passed over stdin and
/// belongs only to the disposable fictional fixture in the parent test.
Future<void> main(List<String> arguments) async {
  final record = jsonDecode(stdin.readLineSync()!) as Map<String, dynamic>;
  final keys = Keys()..values.addAll(record.cast<String, String>());
  final store = await EncryptedSqliteStore.open(
    directory: Directory(arguments.single),
    scope: demo.scope,
    keys: keys,
  );
  final outbox = PersistentSubmissionOutbox(
    persistence: store,
    clock: () => demo.TestClock().now,
  );
  await outbox.withUploadSession((session) async {
    final pending = await session.readPending(limit: 1);
    if (pending.length != 1) {
      throw StateError('Expected one fictional operation');
    }
    await store.transaction((tx) async {
      await tx.writeFormCursor('interrupted-transaction');
      stdout.writeln('ready:$pid');
      await stdout.flush();
      // Parent terminates the process while the SQLite transaction is open.
      await Future<void>.delayed(const Duration(days: 1));
    });
  });
}
