import 'dart:async';
import 'dart:io';
import 'dart:typed_data';

import 'package:crypto/crypto.dart';
import 'package:gada_sync_core/gada_sync_core.dart';
import 'package:test/test.dart';

import 'support/disk_store.dart';

/// Fictional, in-memory transport implementing server offset and scan semantics.
final class AttachmentTestTransport implements AttachmentTransferTransport {
  @override
  SyncScope scope;
  final uploaded = <String, BytesBuilder>{};
  bool loseNextChunkResponse = false;
  bool scanApproved = false;
  bool reject = false;
  bool foreignManifest = false;
  Completer<void>? inspectStarted;
  Completer<AttachmentProgress>? inspectGate;
  int inspectCalls = 0;
  final offsets = <int>[];
  AttachmentTestTransport(this.scope);

  AttachmentProgress progress(AttachmentManifest manifest) {
    final data = uploaded[manifest.attachmentId] ?? BytesBuilder();
    final full = data.length == manifest.sizeBytes;
    if (full) {
      expect(sha256.convert(data.toBytes()).toString(), manifest.sha256);
    }
    final state = reject
        ? 'rejected'
        : full
            ? (scanApproved ? 'accepted' : 'scanning')
            : 'receiving';
    return AttachmentProgress.fromJson({
      'type': 'attachment_progress',
      'protocolVersion': protocolVersion,
      'manifest': foreignManifest
          ? {...manifest.toJson(), 'attachmentId': uuid(9999)}
          : manifest.toJson(),
      'receivedBytes': data.length,
      'state': state,
      if (state == 'accepted')
        'serverAttachmentId': 'media-${manifest.attachmentId}',
      if (state == 'rejected') 'rejectionCode': 'scan_rejected',
    });
  }

  @override
  Future<AttachmentProgress> inspect(AttachmentManifest manifest,
      {required Duration timeout}) async {
    inspectCalls++;
    inspectStarted?.complete();
    return inspectGate == null ? progress(manifest) : await inspectGate!.future;
  }

  @override
  Future<AttachmentProgress> uploadChunk(AttachmentManifest manifest,
      {required int offset,
      required Uint8List bytes,
      required String sha256,
      required Duration timeout}) async {
    final builder =
        uploaded.putIfAbsent(manifest.attachmentId, BytesBuilder.new);
    expect(offset, builder.length);
    expect(sha256, digestBytes(bytes));
    offsets.add(offset);
    builder.add(bytes);
    if (loseNextChunkResponse) {
      loseNextChunkResponse = false;
      throw const SocketException('fictional lost acknowledgement');
    }
    return progress(manifest);
  }
}

String digestBytes(List<int> bytes) => sha256.convert(bytes).toString();

void main() {
  late Directory dir;
  late DiskTestStore store;
  late PersistentSubmissionOutbox outbox;
  late TestClock clock;
  void reopen() {
    store = DiskTestStore(scope, File('${dir.path}/queue.json'));
    outbox = PersistentSubmissionOutbox(
        persistence: store,
        clock: () => clock.now,
        retryPolicy: SubmissionRetryPolicy(jitter: 0));
  }

  setUp(() async {
    dir = await Directory.systemTemp.createTemp('gada-attachments-');
    clock = TestClock();
    reopen();
    await OfflineFormCatalog(persistence: store).syncOnce(DefinitionTransport(
        scope,
        (cursor) => formPage(cursor, 'forms-1', [
              publishDefinition(demoDefinition('demo-attendance')),
              publishDefinition(
                  demoDefinition('purge', purgeAfterAcknowledgement: true))
            ])));
  });
  tearDown(() => dir.delete(recursive: true));

  Future<AttachmentSyncResult> transfer(AttachmentTestTransport transport,
      {int chunks = 8}) async {
    final coordinator = AttachmentSyncCoordinator(
        outbox: outbox, transport: transport, maxChunksPerPass: chunks);
    try {
      return await coordinator.syncOnce();
    } finally {
      await coordinator.close();
    }
  }

  Future<SubmissionSyncResult> submitPending() async {
    final coordinator = SubmissionSyncCoordinator(
        outbox: outbox,
        transport:
            Transport(scope, (batch) => reply(batch.submissions.map(accept))));
    try {
      return await coordinator.syncOnce();
    } finally {
      await coordinator.close();
    }
  }

  test(
      'resume lost chunk, await scanner approval, then atomically purge accepted file content',
      () async {
    final file = Uint8List.fromList(
        List<int>.generate(attachmentChunkBytes * 2 + 17, (i) => i % 251));
    final draft = await outbox.createDraft(formId: 'purge', formVersion: 1);
    final imported = await outbox.importAttachment(
        draft, Stream.fromIterable([file.sublist(0, 123), file.sublist(123)]),
        contentType: 'image/jpeg');
    expect(imported.manifest.sha256, digestBytes(file));
    final transport = AttachmentTestTransport(scope)
      ..loseNextChunkResponse = true;
    expect((await transfer(transport)).status, AttachmentSyncStatus.idle);
    expect(transport.inspectCalls, 0);
    final edited = await outbox.saveDraft(
        draft, {'photo': imported.attachmentId},
        attachmentIds: [imported.attachmentId]);
    final queued = await outbox.submitDraft(edited);
    expect((await outbox.readStatus()).blockedCount, 1);
    expect((await outbox.findOperationStatus(queued.operationId))?.blockedBy,
        QueueBlockReason.attachmentUnavailable);
    expect((await submitPending()).attemptedCount, 0);
    expect((await transfer(transport, chunks: 1)).status,
        AttachmentSyncStatus.transportFailed);
    expect(
        (await outbox.findAttachment(imported.attachmentId))?.receivedBytes, 0);
    expect(transport.offsets, [0]);
    expect(await outbox.nextAttachmentAttemptAt(), isNotNull);
    reopen();
    clock.advance(const Duration(minutes: 1));
    expect((await transfer(transport, chunks: 1)).status,
        AttachmentSyncStatus.progressed);
    expect(transport.offsets, [0, attachmentChunkBytes]);
    expect((await transfer(transport)).status, AttachmentSyncStatus.scanning);
    expect(
        transport.offsets, [0, attachmentChunkBytes, attachmentChunkBytes * 2]);
    expect((await submitPending()).attemptedCount, 0);
    clock.advance(const Duration(seconds: 6));
    transport.scanApproved = true;
    expect((await transfer(transport)).status, AttachmentSyncStatus.accepted);
    expect((await outbox.readStatus()).readyCount, 1);
    expect((await submitPending()).acceptedCount, 1);
    reopen();
    final saved = (await outbox.findAttachment(imported.attachmentId))!;
    expect(saved.accepted, isTrue);
    expect(saved.payloadPurged, isTrue);
    expect((await outbox.findOperation(queued.operationId))?.attachmentIds,
        [imported.attachmentId]);
    await expectLater(
        outbox.readAttachmentContent(imported.attachmentId).drain<void>(),
        throwsA(isA<AttachmentUnavailable>()));
    expect(
        await store.transaction(
            (tx) => tx.readAttachmentChunk(imported.attachmentId, 0)),
        isNull);
  });

  test(
      'permanent scanner rejection blocks submission and permits a deliberate unsent edit',
      () async {
    final draft =
        await outbox.createDraft(formId: 'demo-attendance', formVersion: 1);
    final imported = await outbox.importAttachment(
        draft, Stream.value([1, 2, 3]),
        contentType: 'application/pdf');
    final edited = await outbox.saveDraft(
        draft, {'document': imported.attachmentId},
        attachmentIds: [imported.attachmentId]);
    final queued = await outbox.submitDraft(edited);
    final transport = AttachmentTestTransport(scope)..reject = true;
    expect((await transfer(transport)).status, AttachmentSyncStatus.rejected);
    expect(
        (await outbox.findAttachment(imported.attachmentId))
            ?.progress
            ?.rejectionCode,
        'scan_rejected');
    expect((await submitPending()).attemptedCount, 0);
    await expectLater(outbox.discardUnlinkedAttachment(imported.attachmentId),
        throwsStateError);
    final reopened = await outbox.reopenUnsent(queued.operationId);
    expect(reopened.clientId, queued.clientId);
    expect(reopened.operationId, isNot(queued.operationId));
    final fixed = await outbox.saveDraft(reopened, {}, attachmentIds: []);
    await outbox.discardUnlinkedAttachment(imported.attachmentId);
    expect(await outbox.findAttachment(imported.attachmentId), isNull);
    await outbox.submitDraft(fixed);
    expect((await submitPending()).acceptedCount, 1);
  });

  test(
      'failed import rolls back chunks, and unrelated drafts cannot claim attachment IDs',
      () async {
    final draft =
        await outbox.createDraft(formId: 'demo-attendance', formVersion: 1);
    Stream<List<int>> broken() async* {
      yield Uint8List(attachmentChunkBytes);
      throw const FileSystemException('fictional read failed');
    }

    await expectLater(
        outbox.importAttachment(draft, broken(), contentType: 'text/plain'),
        throwsA(isA<FileSystemException>()));
    expect(await outbox.listAttachments(draft.clientId), isEmpty);
    final file = await outbox.importAttachment(draft, Stream.value([3, 1, 4]),
        contentType: 'text/plain');
    final other =
        await outbox.createDraft(formId: 'demo-attendance', formVersion: 1);
    await expectLater(
        outbox.saveDraft(other, {'file': file.attachmentId},
            attachmentIds: [file.attachmentId]),
        throwsA(isA<AttachmentUnavailable>()));
    final buffer = BytesBuilder();
    await for (final chunk in outbox.readAttachmentContent(file.attachmentId)) {
      buffer.add(chunk);
    }
    expect(buffer.toBytes(), [3, 1, 4]);
  });

  test(
      'foreign progress is never accepted and a revoked form withholds attachment transfers',
      () async {
    final draft =
        await outbox.createDraft(formId: 'demo-attendance', formVersion: 1);
    final imported = await outbox.importAttachment(draft, Stream.value([7]),
        contentType: 'text/plain');
    await outbox.submitDraft(await outbox
        .saveDraft(draft, {}, attachmentIds: [imported.attachmentId]));
    final server = AttachmentTestTransport(scope)..foreignManifest = true;
    expect(
        (await transfer(server)).status, AttachmentSyncStatus.invalidResponse);
    expect((await outbox.findAttachment(imported.attachmentId))?.accepted,
        isFalse);
    clock.advance(const Duration(minutes: 1));
    await OfflineFormCatalog(persistence: store).syncOnce(DefinitionTransport(
        scope,
        (cursor) => formPage(cursor, 'forms-2', [
              {'formId': 'demo-attendance', 'availability': 'revoked'}
            ])));
    expect((await transfer(server)).status, AttachmentSyncStatus.idle);
    expect(server.inspectCalls, 1);
  });

  test('an in-flight inspection cannot commit after a transport scope switch',
      () async {
    final draft =
        await outbox.createDraft(formId: 'demo-attendance', formVersion: 1);
    final file = await outbox.importAttachment(draft, Stream.value([1, 2]),
        contentType: 'image/png');
    await outbox.submitDraft(
        await outbox.saveDraft(draft, {}, attachmentIds: [file.attachmentId]));
    final transport = AttachmentTestTransport(scope)
      ..inspectStarted = Completer<void>()
      ..inspectGate = Completer<AttachmentProgress>();
    final coordinator =
        AttachmentSyncCoordinator(outbox: outbox, transport: transport);
    final run = coordinator.syncOnce();
    await transport.inspectStarted!.future;
    transport.scope = SyncScope(
        backendId: 'different',
        organizationId: scope.organizationId,
        principalId: scope.principalId,
        installationId: scope.installationId);
    transport.inspectGate!.complete(transport.progress(file.manifest));
    expect((await run).status, AttachmentSyncStatus.scopeChanged);
    expect((await outbox.findAttachment(file.attachmentId))?.progress, isNull);
    expect(transport.offsets, isEmpty);
    await coordinator.close();
  });

  test('discarding the only draft removes linked and unlinked imported content',
      () async {
    final draft =
        await outbox.createDraft(formId: 'demo-attendance', formVersion: 1);
    final imported = await outbox.importAttachment(draft, Stream.value([6, 2]),
        contentType: 'text/plain');
    final edited = await outbox
        .saveDraft(draft, {}, attachmentIds: [imported.attachmentId]);
    final orphan = await outbox.importAttachment(edited, Stream.value([8, 3]),
        contentType: 'text/plain');
    await outbox.discardDraft(edited);
    expect(await outbox.findAttachment(imported.attachmentId), isNull);
    expect(await outbox.findAttachment(orphan.attachmentId), isNull);
    expect(
        await store.transaction(
            (tx) => tx.readAttachmentChunk(orphan.attachmentId, 0)),
        isNull);
  });
}
