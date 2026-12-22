import 'dart:convert';
import 'dart:io';

import 'package:gada_sync_core/gada_sync_core.dart';
import 'package:test/test.dart';

JsonObject fixture(String name) => jsonDecode(File(
      '../../protocol/v1/examples/$name.json',
    ).readAsStringSync()) as JsonObject;

JsonObject firstEntry(JsonObject message, String key) =>
    (message[key] as List<Object?>).first as JsonObject;

void main() {
  test('rejects all shared negative protocol fixtures', () {
    final files = Directory('../../protocol/v1/invalid-examples')
        .listSync()
        .whereType<File>()
        .where((file) => file.path.endsWith('.json'));
    expect(files, isNotEmpty);
    for (final file in files) {
      final json = jsonDecode(file.readAsStringSync()) as JsonObject;
      expect(() {
        switch (json['type']) {
          case 'dataset_changes':
            DatasetChangePage.fromJson(json);
          case 'dataset_items':
            DatasetItemPage.fromJson(json);
          case 'form_changes':
            FormChangePage.fromJson(json);
          case 'form_definition':
            FormDefinition.fromJson(json);
          case 'submission_batch':
            SubmissionBatch.fromJson(json);
          case 'submission_receipts':
            SubmissionReceipts.fromJson(json);
          case 'command_batch':
            CommandBatch.fromJson(json);
          case 'attachment_manifest':
            AttachmentManifest.fromJson(json);
          case 'attachment_progress':
            AttachmentProgress.fromJson(json);
          case 'command_receipts':
            CommandReceipts.fromJson(json);
          case 'command_receipt_acknowledgements':
            CommandReceiptAcknowledgements.fromJson(json);
          default:
            fail('Unknown fixture type: ${file.path}');
        }
      }, throwsFormatException, reason: file.path);
    }
  });
  test('attachment wire fixtures and bounds', () {
    final manifest = fixture('attachment-manifest');
    final progress = fixture('attachment-progress');
    expect(AttachmentManifest.fromJson(manifest).toJson(), manifest);
    expect(AttachmentProgress.fromJson(progress).toJson(), progress);
    final submission = fixture('submission-with-attachments');
    expect(SubmissionBatch.fromJson(submission).toJson(), submission);
    progress['receivedBytes'] = 1;
    expect(() => AttachmentProgress.fromJson(progress), throwsFormatException);
    manifest['sizeBytes'] = maxAttachmentBytes + 1;
    expect(() => AttachmentManifest.fromJson(manifest), throwsFormatException);
  });

  test('cancellation wire fixture preserves the intended record and command',
      () {
    final json = fixture('command-cancellation');
    final batch = CommandBatch.fromJson(json);
    final command = batch.commands.single;
    expect(batch.toJson(), json);
    expect(command.action, ServerCommandAction.cancelCommand);
    expect(
        command.cancellationTarget?.action, ServerCommandAction.returnToDraft);
    expect(command.targetCommandId, isNot(command.commandId));
    firstEntry(json, 'commands')['targetCommandId'] = command.commandId;
    expect(() => CommandBatch.fromJson(json), throwsFormatException);
  });

  group('versioned form definitions', () {
    test('preserves a custom JSON Schema and presentation metadata', () {
      final json = fixture('form-definition');
      final definition = FormDefinition.fromJson(json);
      expect(definition.formId, 'attendance-demo');
      expect(definition.version, 1);
      expect(definition.purgeAfterAcknowledgement, isTrue);
      expect(definition.toJson(), json);
    });

    test('requires the agreed dialect and object schema', () {
      final json = fixture('form-definition');
      (json['dataSchema'] as JsonObject)[r'$schema'] = 'unknown';
      expect(() => FormDefinition.fromJson(json), throwsFormatException);
    });
  });

  test(
      'form feed round-trips and rejects unrelated identity and stagnant cursors',
      () {
    final json = fixture('form-changes');
    final page = FormChangePage.fromJson(json);
    expect(page.toJson(), json);
    expect(page.changes.last.availability, FormAvailability.revoked);
    json['fromCursor'] = page.nextCursor;
    expect(() => FormChangePage.fromJson(json), throwsFormatException);
    json['fromCursor'] = null;
    firstEntry(json, 'changes')['formId'] = 'another-form';
    expect(() => FormChangePage.fromJson(json), throwsFormatException);
  });

  test('dataset wire fixtures, binding pointers and item cursor invariants',
      () {
    final feed = fixture('dataset-changes');
    final rows = fixture('dataset-items');
    final bound = fixture('dataset-bound-form');
    expect(DatasetChangePage.fromJson(feed).toJson(), feed);
    expect(DatasetItemPage.fromJson(rows).toJson(), rows);
    expect(FormDefinition.fromJson(bound).datasetBindings.single.path,
        '/employeeId');
    final duplicate = (rows['items'] as List<Object?>);
    duplicate.add(duplicate.first);
    expect(() => DatasetItemPage.fromJson(rows), throwsFormatException);
    firstEntry(bound, 'datasetBindings')['path'] = '/bad~2pointer';
    expect(() => FormDefinition.fromJson(bound), throwsFormatException);
  });

  test('Dart validator agrees with shared fictional response fixtures', () {
    final validator = FormResponseValidator(
        FormDefinition.fromJson(fixture('form-definition')));
    for (final name in ['submission-batch', 'correction-batch']) {
      for (final submission
          in SubmissionBatch.fromJson(fixture(name)).submissions) {
        expect(validator.validate(submission.data), isEmpty);
      }
    }
    expect(
        validator.validate({'employeeId': 'DEMO-001', 'attendance': 'unknown'}),
        isNotEmpty);
  });

  group('submission operations', () {
    test('preserves operation identity and freezes nested JSON', () {
      final json = fixture('submission-batch');
      final batch = SubmissionBatch.fromJson(json);
      expect(batch.toJson(), json);
      final first = batch.submissions.first;
      (firstEntry(json, 'submissions')['data'] as JsonObject)['attendance'] =
          'changed';
      expect(first.data['attendance'], 'present');
      expect(
          () => first.data['attendance'] = 'changed', throwsUnsupportedError);
    });

    test('rejects cyclic application data', () {
      final json = fixture('submission-batch');
      final data = firstEntry(json, 'submissions')['data'] as JsonObject;
      data['self'] = data;
      expect(() => SubmissionBatch.fromJson(json), throwsFormatException);
    });

    test('rejects duplicate client and operation identities', () {
      final json = fixture('submission-batch');
      final submissions = json['submissions'] as List<Object?>;
      submissions.add(submissions.first);
      expect(() => SubmissionBatch.fromJson(json), throwsFormatException);
    });

    test('rejects unsupported protocol versions and unexpected fields', () {
      final json = fixture('submission-batch');
      json['protocolVersion'] = '2.0';
      expect(() => SubmissionBatch.fromJson(json), throwsFormatException);
      json['protocolVersion'] = '1.0';
      firstEntry(json, 'submissions')['unexpected'] = 1;
      expect(() => SubmissionBatch.fromJson(json), throwsFormatException);
    });

    test('rejects invalid dates and non-JSON data', () {
      final json = fixture('submission-batch');
      final submission = firstEntry(json, 'submissions');
      submission['collectedAt'] = '2026-02-30T00:00:00Z';
      expect(() => SubmissionBatch.fromJson(json), throwsFormatException);
      submission['collectedAt'] = '2026-12-21T00:00:00Z';
      (submission['data'] as JsonObject)['value'] = double.nan;
      expect(() => SubmissionBatch.fromJson(json), throwsFormatException);
    });
  });

  group('submission receipt reconciliation', () {
    late SubmissionBatch batch;
    setUp(() => batch = SubmissionBatch.fromJson(fixture('submission-batch')));

    test('correlates partial and replay receipts out of order', () {
      final json = fixture('submission-receipts');
      final receipts = SubmissionReceipts.fromJson(json);
      final result = receipts.reconcile(batch);
      expect(receipts.toJson(), json);
      expect(result.accepted.keys, [batch.submissions.first.operationId]);
      expect(result.accepted.values.single.status,
          SubmissionReceiptStatus.alreadyAccepted);
      expect(result.rejected.values.single.error?.retryable, isFalse);
      expect(result.unacknowledgedOperationIds, isEmpty);
    });

    test('keeps a missing receipt pending', () {
      final json = fixture('submission-receipts');
      (json['results'] as List<Object?>).removeAt(0);
      final result = SubmissionReceipts.fromJson(json).reconcile(batch);
      expect(result.accepted.length, 1);
      expect(result.rejected, isEmpty);
      expect(result.unacknowledgedOperationIds,
          {batch.submissions.last.operationId});
    });

    test('rejects duplicate receipt IDs before reconciliation', () {
      final json = fixture('submission-receipts');
      final results = json['results'] as List<Object?>;
      results.add(results.first);
      expect(() => SubmissionReceipts.fromJson(json), throwsFormatException);
    });

    test('rejects a receipt with an operation ID tied to a different record',
        () {
      final json = fixture('submission-receipts');
      firstEntry(json, 'results')['clientId'] =
          batch.submissions.first.clientId;
      expect(() => SubmissionReceipts.fromJson(json).reconcile(batch),
          throwsFormatException);
    });

    test('rejects a foreign operation', () {
      final json = fixture('submission-receipts');
      firstEntry(json, 'results')['operationId'] =
          'ffffffff-ffff-4fff-8fff-ffffffffffff';
      expect(() => SubmissionReceipts.fromJson(json).reconcile(batch),
          throwsFormatException);
    });

    test('rejects incomplete accepted receipt and wrong revision', () {
      final json = fixture('submission-receipts');
      final accepted = (json['results'] as List<Object?>).last as JsonObject;
      accepted.remove('submissionId');
      expect(() => SubmissionReceipts.fromJson(json), throwsFormatException);
      accepted['submissionId'] = 'demo-record-001';
      accepted['revision'] = 2;
      expect(() => SubmissionReceipts.fromJson(json).reconcile(batch),
          throwsFormatException);
    });

    test('correction uploads keep the client ID and require the next revision',
        () {
      final correction = SubmissionBatch.fromJson(fixture('correction-batch'));
      final operation = correction.submissions.single;
      expect(operation.clientId, batch.submissions.first.clientId);
      expect(operation.operationId, isNot(batch.submissions.first.operationId));
      expect(operation.correction?.baseRevision, 1);
      final json = <String, Object?>{
        'type': 'submission_receipts',
        'protocolVersion': '1.0',
        'results': [
          <String, Object?>{
            'operationId': operation.operationId,
            'clientId': operation.clientId,
            'status': 'accepted',
            'submissionId': 'demo-record-001',
            'revision': 2,
          }
        ],
      };
      expect(
          SubmissionReceipts.fromJson(json)
              .reconcile(correction)
              .accepted
              .length,
          1);
      firstEntry(json, 'results')['revision'] = 1;
      expect(() => SubmissionReceipts.fromJson(json).reconcile(correction),
          throwsFormatException);
    });
  });

  test(
      'command receipt acknowledgements preserve exact outcomes and reject duplicate IDs',
      () {
    final json = fixture('command-receipt-acknowledgements');
    expect(CommandReceiptAcknowledgements.fromJson(json).toJson(), json);
    final results = json['results'] as List<Object?>;
    results.add(results.first);
    expect(() => CommandReceiptAcknowledgements.fromJson(json),
        throwsFormatException);
  });

  group('server commands', () {
    test('parses targeted correction snapshots and local-only deletion', () {
      final json = fixture('command-batch');
      final commands = CommandBatch.fromJson(json).commands;
      final correction = commands.first;
      expect(correction.action, ServerCommandAction.returnToDraft);
      expect(correction.reason, 'Confirm the attendance response.');
      expect(correction.fields, ['/attendance']);
      expect(correction.snapshot?.data['employeeId'], 'DEMO-001');
      expect(commands.last.action, ServerCommandAction.deleteSubmission);
      expect(CommandBatch.fromJson(json).toJson(), json);
    });

    test('rejects arbitrary commands and correction without a reason', () {
      final json = fixture('command-batch');
      final command = firstEntry(json, 'commands');
      command['reason'] = '   ';
      expect(() => CommandBatch.fromJson(json), throwsFormatException);
      command['action'] = 'arbitrary_code';
      expect(() => CommandBatch.fromJson(json), throwsFormatException);
    });

    test('rejects invalid correction field pointers and repeated command IDs',
        () {
      final json = fixture('command-batch');
      final command = firstEntry(json, 'commands');
      command['fields'] = ['attendance'];
      expect(() => CommandBatch.fromJson(json), throwsFormatException);
      command['fields'] = ['/attendance'];
      (json['commands'] as List<Object?>).add(command);
      expect(() => CommandBatch.fromJson(json), throwsFormatException);
    });

    test('command receipts preserve deferred outcomes with a reason code', () {
      final json = fixture('command-receipts');
      final receipts = CommandReceipts.fromJson(json);
      expect(receipts.results.first.status, CommandReceiptStatus.applied);
      expect(receipts.results.last.status, CommandReceiptStatus.deferred);
      expect(receipts.results.last.code, 'unconfirmed_revision');
      expect(receipts.toJson(), json);
      ((json['results'] as List<Object?>).last as JsonObject).remove('code');
      expect(() => CommandReceipts.fromJson(json), throwsFormatException);
    });
  });
}
