import 'persistent_outbox.dart';
import 'json_equality.dart';
import 'protocol.dart';
import 'submission_sync.dart';

/// A credential-bound transport for one incremental page of definitions.
abstract interface class FormDefinitionTransport {
  SyncScope get scope;

  /// The adapter enforces the deadline, response byte limits and authentication.
  /// Cursors are opaque, scoped server tokens. Decode the response with
  /// [FormChangePage.fromJson] before returning it.
  Future<FormChangePage> downloadChanges({
    required String? cursor,
    required int limit,
    required Duration timeout,
  });
}

/// Confirmed local outcome of a definition sync pass. Read authorized form
/// definitions through the catalog itself after the commit.
final class FormCatalogSyncResult {
  final int appliedChanges;
  final bool hasMore;

  const FormCatalogSyncResult(
      {required this.appliedChanges, required this.hasMore});
}

/// Versioned form definitions stored alongside editable and queued responses.
/// No network request runs inside a storage transaction.
final class OfflineFormCatalog {
  final SubmissionQueuePersistence _store;
  final SyncScope scope;

  OfflineFormCatalog({required SubmissionQueuePersistence persistence})
      : _store = persistence,
        scope = persistence.scope;

  void _assertScope() {
    if (_store.scope != scope) throw StateError('Form catalog scope changed');
  }

  Future<T> _transaction<T>(
      Future<T> Function(SubmissionQueueTransaction) action) async {
    _assertScope();
    return _store.transaction((tx) async {
      _assertScope();
      final result = await action(tx);
      _assertScope();
      return result;
    });
  }

  Future<String?> cursor() => _transaction((tx) => tx.readFormCursor());

  Future<FormAvailability?> availability(String formId) =>
      _transaction((tx) => tx.findFormAvailability(formId));

  /// Read an exact pinned version of an available or archived form. Deleted
  /// and revoked definitions are retained internally for later recovery policy
  /// but cannot be displayed through the catalog.
  Future<FormDefinition?> findVersion(String formId, int version) =>
      _transaction((tx) async {
        final status = await tx.findFormAvailability(formId);
        if (status != FormAvailability.available &&
            status != FormAvailability.archived) {
          return null;
        }
        return tx.findFormDefinition(formId, version);
      });

  Future<List<FormDefinition>> listAvailable(
      {int limit = 100, String? afterFormId}) {
    if (limit < 1 || limit > maxBatchSize) {
      throw RangeError.range(limit, 1, maxBatchSize);
    }
    return _transaction((tx) async => List.unmodifiable(
        await tx.readAvailableForms(limit, afterFormId: afterFormId)));
  }

  /// Download and durably apply one page, including availability changes and
  /// the next cursor. Competing sync calls use a cursor compare-and-swap, so an
  /// old response cannot resurrect a form revoked by a newer committed page.
  Future<FormCatalogSyncResult> syncOnce(FormDefinitionTransport transport,
      {int limit = 100, Duration timeout = const Duration(seconds: 30)}) async {
    if (limit < 1 || limit > maxBatchSize) {
      throw RangeError.range(limit, 1, maxBatchSize);
    }
    if (timeout <= Duration.zero) throw ArgumentError.value(timeout, 'timeout');
    _assertTransport(transport);
    final previous = await cursor();
    _assertTransport(transport);
    final page = await transport.downloadChanges(
        cursor: previous, limit: limit, timeout: timeout);
    _assertTransport(transport);
    if (page.fromCursor != previous || page.changes.length > limit) {
      throw const FormatException(
          'Form change response does not match request');
    }
    return _transaction((tx) async {
      if (await tx.readFormCursor() != previous) {
        throw StateError(
            'Form cursor changed; restart from the committed cursor');
      }
      for (final change in page.changes) {
        final definition = change.definition;
        if (definition != null) {
          final latest = await tx.findLatestFormDefinition(change.formId);
          final existing =
              await tx.findFormDefinition(change.formId, definition.version);
          if ((latest != null && latest.version > definition.version) ||
              (existing != null &&
                  !sameJson(existing.toJson(), definition.toJson()))) {
            throw const FormatException(
                'Form definition version is immutable and cannot move backwards');
          }
          if (existing == null) await tx.putFormDefinition(definition);
        }
        await tx.putFormAvailability(change.formId, change.availability);
      }
      _assertTransport(transport);
      await tx.writeFormCursor(page.nextCursor);
      _assertTransport(transport);
      return FormCatalogSyncResult(
          appliedChanges: page.changes.length, hasMore: page.hasMore);
    });
  }

  void _assertTransport(FormDefinitionTransport transport) {
    _assertScope();
    if (transport.scope != scope) {
      throw StateError('Form transport scope changed');
    }
  }
}
