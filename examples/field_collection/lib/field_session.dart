import 'package:flutter/foundation.dart';
import 'package:gada_sync_flutter/gada_sync_flutter.dart';
import 'package:gada_sync_http/gada_sync_http.dart';

/// The UI observes the SDK's committed state. Network and persistence remain
/// the responsibility of the SDK and its public HTTP transport.
class FieldSession extends ChangeNotifier {
  FieldSession({
    required this.store,
    required Uri endpoint,
    required String token,
  }) {
    transport = SyncHttpTransport(
      baseUri: endpoint,
      scope: store.scope,
      allowInsecureLoopback: true,
      authorization: () async =>
          SyncHttpAuthorization(scope: store.scope, accessToken: token),
      isScopeCurrent: () => true,
    );
    pass = SyncPassCoordinator(
      persistence: store,
      submissionTransport: transport.submissions,
      formTransport: transport.forms,
      commandTransport: transport.commands,
    );
  }

  final EncryptedSqliteStore store;
  late final SyncHttpTransport transport;
  late final SyncPassCoordinator pass;
  List<FormDefinition> forms = [];
  List<SubmissionDraft> drafts = [];
  final draftForms = <String, FormDefinition>{};
  List<QueuedSubmission> records = [];
  SubmissionQueueStatus? status;
  bool offline = false;
  bool busy = false;
  String? error;

  void setOffline(bool value) {
    offline = value;
    notifyListeners();
  }

  Future<void> reload() async {
    forms = await pass.forms.listAvailable();
    drafts = await pass.outbox.listDrafts();
    draftForms.clear();
    for (final draft in drafts) {
      if (!forms.any((form) => form.formId == draft.formId)) continue;
      final pinned = await pass.forms.findVersion(
        draft.formId,
        draft.formVersion,
      );
      if (pinned != null) draftForms[draft.operationId] = pinned;
    }
    final operations = await pass.outbox.listOperationStatuses();
    records = [];
    for (final operation in operations) {
      final item = await pass.outbox.findOperation(operation.operationId);
      if (item != null) records.add(item);
    }
    status = await pass.outbox.readStatus();
    notifyListeners();
  }

  Future<bool> _run(Future<void> Function() action) async {
    if (busy) return false;
    busy = true;
    error = null;
    notifyListeners();
    try {
      await action();
      await reload();
      return true;
    } catch (_) {
      error =
          'Unable to complete the action. Check your connection and try again.';
      return false;
    } finally {
      busy = false;
      notifyListeners();
    }
  }

  Future<bool> sync() async {
    if (offline) return false;
    return _run(() async {
      final result = await pass.runOnce();
      if (result.hasFailures || result.authenticationRequired) {
        error = 'Sync incomplete. Your saved records are still on this device.';
      }
    });
  }

  Future<bool> save(
    FormDefinition form,
    JsonObject data, {
    SubmissionDraft? draft,
  }) => _run(() async {
    final edited = draft == null
        ? await pass.outbox.createDraft(
            formId: form.formId,
            formVersion: form.version,
            data: data,
          )
        : await pass.outbox.saveDraft(draft, data);
    await pass.outbox.submitDraft(edited);
  });

  Future<void> close() async {
    await pass.close();
    transport.close();
    await store.close();
    dispose();
  }
}
