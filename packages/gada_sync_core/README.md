# gada_sync_core

Pure Dart models and receipt reconciliation for the draft [GadaInfo Sync protocol](../../docs/PROTOCOL.md). This package is in pre-release development. Durable storage, transport orchestration, full response-schema validation and command execution are upcoming work.

```dart
import 'package:gada_sync_core/gada_sync_core.dart';

final batch = SubmissionBatch.fromJson(requestJson);
final receipts = SubmissionReceipts.fromJson(responseJson);
final result = receipts.reconcile(batch);
// Persist verified receipts before marking accepted records synced.
// Keep result.unacknowledgedOperationIds queued.
```

Run `dart pub get`, `dart analyze`, `dart test` from this directory.
