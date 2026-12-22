import 'dataset_store.dart';
import 'json_equality.dart';
import 'persistent_outbox.dart';
import 'protocol.dart';
import 'submission_sync.dart';

/// Authenticated, bounded reads of dataset metadata and exact version rows.
/// Transport adapters enforce deadlines, response byte limits and scope.
abstract interface class ReferenceDatasetTransport {
  SyncScope get scope;
  Future<DatasetChangePage> downloadChanges(
      {required String? cursor, required int limit, required Duration timeout});
  Future<DatasetItemPage> downloadItems(
      {required String datasetId,
      required int version,
      required String? cursor,
      required int limit,
      required Duration timeout});
}

final class DatasetCatalogSyncResult {
  final int appliedChanges;
  final bool hasMore;
  const DatasetCatalogSyncResult(
      {required this.appliedChanges, required this.hasMore});
}

final class OfflineReferenceDatasets {
  final SubmissionQueuePersistence _store;
  final SyncScope scope;

  OfflineReferenceDatasets({required SubmissionQueuePersistence persistence})
      : _store = persistence,
        scope = persistence.scope;

  void _assertScope() {
    if (_store.scope != scope) {
      throw StateError('Dataset storage scope changed');
    }
  }

  void _assertTransport(ReferenceDatasetTransport transport) {
    _assertScope();
    if (transport.scope != scope) {
      throw StateError('Dataset transport scope changed');
    }
  }

  Future<T> _transaction<T>(
      Future<T> Function(DatasetTransaction) action) async {
    _assertScope();
    return _store.transaction((tx) async {
      _assertScope();
      final result = await action(tx);
      _assertScope();
      return result;
    });
  }

  void _checkLimit(int limit) {
    if (limit < 1 || limit > maxBatchSize) {
      throw RangeError.range(limit, 1, maxBatchSize);
    }
  }

  Future<String?> cursor() => _transaction((tx) => tx.readDatasetCursor());

  Future<DatasetAvailability?> availability(String datasetId) =>
      _transaction((tx) => tx.findDatasetAvailability(datasetId));

  /// Metadata and resumable progress for an authorized pinned version.
  Future<CachedDatasetVersion?> findVersion(String datasetId, int version) =>
      _transaction((tx) async {
        if (!datasetAccessible(await tx.findDatasetAvailability(datasetId))) {
          return null;
        }
        return tx.findDatasetVersion(datasetId, version);
      });

  Future<List<CachedDatasetVersion>> listRequiredIncomplete({int limit = 100}) {
    _checkLimit(limit);
    return _transaction((tx) async {
      final versions = await tx.readRequiredIncompleteVersions(limit);
      if (versions.length > limit ||
          versions.any((version) => version.complete)) {
        throw StateError('Invalid required dataset version page');
      }
      return List.unmodifiable(versions);
    });
  }

  /// Apply one manifest page. Older manifests may be supplied for forms pinned
  /// to historical versions. A manifest never replaces another version.
  Future<DatasetCatalogSyncResult> syncChangesOnce(
      ReferenceDatasetTransport transport,
      {int limit = 100,
      Duration timeout = const Duration(seconds: 30)}) async {
    _checkLimit(limit);
    if (timeout <= Duration.zero) throw ArgumentError.value(timeout, 'timeout');
    _assertTransport(transport);
    final previous = await cursor();
    _assertTransport(transport);
    final page = await transport.downloadChanges(
        cursor: previous, limit: limit, timeout: timeout);
    _assertTransport(transport);
    if (page.fromCursor != previous || page.changes.length > limit) {
      throw const FormatException(
          'Dataset change response does not match request');
    }
    return _transaction((tx) async {
      if (await tx.readDatasetCursor() != previous) {
        throw StateError(
            'Dataset catalog changed; retry with the committed cursor');
      }
      for (final change in page.changes) {
        final manifest = change.manifest;
        if (manifest != null) {
          final existing =
              await tx.findDatasetVersion(manifest.datasetId, manifest.version);
          if (existing != null &&
              !sameJson(existing.manifest.toJson(), manifest.toJson())) {
            throw const FormatException(
                'Dataset manifest version is immutable');
          }
          if (existing == null) {
            await tx.putDatasetVersion(CachedDatasetVersion.start(manifest));
          }
        }
        await tx.putDatasetAvailability(change.datasetId, change.availability);
      }
      _assertTransport(transport);
      await tx.writeDatasetCursor(page.nextCursor);
      _assertTransport(transport);
      return DatasetCatalogSyncResult(
          appliedChanges: page.changes.length, hasMore: page.hasMore);
    });
  }

  /// Download one page for a pinned dataset version. Retry from persisted
  /// progress after any interrupted request or uncertain local commit.
  Future<CachedDatasetVersion> syncVersionOnce(
      ReferenceDatasetTransport transport, String datasetId, int version,
      {int limit = 100, Duration timeout = const Duration(seconds: 30)}) async {
    _checkLimit(limit);
    if (timeout <= Duration.zero) throw ArgumentError.value(timeout, 'timeout');
    _assertTransport(transport);
    final previous = await _transaction(
        (tx) => requireDatasetVersion(tx, datasetId, version, complete: false));
    _assertTransport(transport);
    if (previous.complete) return previous;
    final page = await transport.downloadItems(
        datasetId: datasetId,
        version: version,
        cursor: previous.cursor,
        limit: limit,
        timeout: timeout);
    _assertTransport(transport);
    if (page.items.length > limit) {
      throw const FormatException('Dataset page exceeds requested limit');
    }
    final next = previous.advance(page);
    return _transaction((tx) async {
      final current =
          await requireDatasetVersion(tx, datasetId, version, complete: false);
      if (!sameJson(current.toJson(), previous.toJson())) {
        throw StateError(
            'Dataset version progress changed; retry from the committed cursor');
      }
      for (final item in page.items) {
        if (await tx.findDatasetItem(datasetId, version, item.itemId) != null) {
          throw const FormatException('Dataset item repeated across pages');
        }
        await tx.insertDatasetItem(datasetId, version, item);
      }
      _assertTransport(transport);
      await tx.putDatasetVersion(next);
      _assertTransport(transport);
      return next;
    });
  }

  /// Search only a complete, authorized snapshot. The cursor is an item ID,
  /// separate from the opaque server download cursors.
  Future<List<DatasetItem>> search(String datasetId, int version,
      {String query = '', int limit = 50, String? afterItemId}) {
    _checkLimit(limit);
    return _transaction((tx) async {
      await requireDatasetVersion(tx, datasetId, version);
      return List.unmodifiable(await tx.searchDatasetItems(datasetId, version,
          query: query.trim().toLowerCase(),
          limit: limit,
          afterItemId: afterItemId));
    });
  }

  Future<DatasetItem?> findItem(String datasetId, int version, String itemId) =>
      _transaction((tx) async {
        await requireDatasetVersion(tx, datasetId, version);
        return tx.findDatasetItem(datasetId, version, itemId);
      });

  /// Validate pinned memberships before the user submits. The outbox repeats
  /// these checks in the same transaction as queue promotion.
  Future<void> validateSelections(FormDefinition form, JsonObject data) =>
      _transaction((tx) => validateDatasetSelections(tx, form, data));
}
