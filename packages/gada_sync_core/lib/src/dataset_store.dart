import 'protocol.dart';

/// Durable progress for one immutable dataset version. Partial versions are
/// never exposed to search or used to validate selections.
final class CachedDatasetVersion {
  final DatasetManifest manifest;
  final int receivedCount;
  final String? cursor;
  final bool complete;

  CachedDatasetVersion._(
      this.manifest, this.receivedCount, this.cursor, this.complete);

  factory CachedDatasetVersion.start(DatasetManifest manifest) =>
      CachedDatasetVersion._(manifest, 0, null, manifest.itemCount == 0);

  factory CachedDatasetVersion.fromJson(JsonObject json) {
    const fields = {
      'formatVersion',
      'manifest',
      'receivedCount',
      'cursor',
      'complete'
    };
    final manifest = DatasetManifest.fromJson(json['manifest']);
    final count = json['receivedCount'];
    final cursor = json['cursor'];
    final complete = json['complete'];
    if (json['formatVersion'] != 1 ||
        json.length != fields.length ||
        !json.keys.toSet().containsAll(fields) ||
        count is! int ||
        count < 0 ||
        count > manifest.itemCount ||
        complete is! bool ||
        complete != (count == manifest.itemCount) ||
        (cursor != null &&
            (cursor is! String ||
                cursor.trim().isEmpty ||
                cursor.runes.length > 2048)) ||
        (cursor != null) != (!complete && count > 0)) {
      throw const FormatException('Invalid dataset cache state');
    }
    return CachedDatasetVersion._(manifest, count, cursor as String?, complete);
  }

  JsonObject toJson() => {
        'formatVersion': 1,
        'manifest': manifest.toJson(),
        'receivedCount': receivedCount,
        'cursor': cursor,
        'complete': complete
      };

  CachedDatasetVersion advance(DatasetItemPage page) {
    if (complete ||
        page.datasetId != manifest.datasetId ||
        page.version != manifest.version ||
        page.fromCursor != cursor) {
      throw const FormatException(
          'Dataset item response does not match request');
    }
    final count = receivedCount + page.items.length;
    final terminal = page.nextCursor == null;
    if (count > manifest.itemCount ||
        terminal != (count == manifest.itemCount)) {
      throw const FormatException('Dataset item count does not match manifest');
    }
    return CachedDatasetVersion._(manifest, count, page.nextCursor, terminal);
  }
}

/// Dataset records must share the scoped transaction used by drafts, forms and
/// the upload queue. Commit each page of new items and its progress atomically.
abstract interface class DatasetTransaction {
  Future<String?> readDatasetCursor();
  Future<void> writeDatasetCursor(String cursor);
  Future<DatasetAvailability?> findDatasetAvailability(String datasetId);
  Future<void> putDatasetAvailability(
      String datasetId, DatasetAvailability availability);
  Future<CachedDatasetVersion?> findDatasetVersion(
      String datasetId, int version);
  Future<void> putDatasetVersion(CachedDatasetVersion version);

  /// Bounded incomplete, accessible dataset versions needed by available
  /// latest forms or pinned versions of editable/current unsent records.
  /// Return deterministic order and exclude unrelated manifests.
  Future<List<CachedDatasetVersion>> readRequiredIncompleteVersions(int limit);
  Future<DatasetItem?> findDatasetItem(
      String datasetId, int version, String itemId);

  /// Insert a new item; enforce unique (dataset, version, item ID).
  Future<void> insertDatasetItem(
      String datasetId, int version, DatasetItem item);

  /// Case-insensitive substring search by label or item ID, in ascending item
  /// ID order (Dart String.compareTo), strictly after [afterItemId].
  Future<List<DatasetItem>> searchDatasetItems(String datasetId, int version,
      {required String query, required int limit, String? afterItemId});
}

final class DatasetNotReady implements Exception {
  final String datasetId;
  final int version;
  const DatasetNotReady(this.datasetId, this.version);
  @override
  String toString() =>
      'Required reference dataset version is unavailable or incomplete';
}

final class InvalidDatasetSelection implements Exception {
  final String path;
  const InvalidDatasetSelection(this.path);
  @override
  String toString() =>
      'Response contains an invalid reference dataset selection';
}

bool datasetAccessible(DatasetAvailability? availability) =>
    availability == DatasetAvailability.available ||
    availability == DatasetAvailability.archived;

Future<CachedDatasetVersion> requireDatasetVersion(
    DatasetTransaction tx, String datasetId, int version,
    {bool complete = true}) async {
  final availability = await tx.findDatasetAvailability(datasetId);
  final cached = await tx.findDatasetVersion(datasetId, version);
  if (!datasetAccessible(availability) ||
      cached == null ||
      (complete && !cached.complete)) {
    throw DatasetNotReady(datasetId, version);
  }
  return cached;
}

Future<void> requireFormDatasets(
    DatasetTransaction tx, FormDefinition form) async {
  final versions = <(String, int)>{};
  for (final binding in form.datasetBindings) {
    if (versions.add((binding.datasetId, binding.version))) {
      await requireDatasetVersion(tx, binding.datasetId, binding.version);
    }
  }
}

// Resolve a nonempty RFC 6901 JSON Pointer. Missing or null values are left to
// the response schema, including its required and nullable constraints.
Object? _responseValue(JsonObject data, String path) {
  Object? value = data;
  for (final token in path.substring(1).split('/')) {
    final key = token.replaceAll('~1', '/').replaceAll('~0', '~');
    if (value is Map<String, Object?>) {
      value = value[key];
    } else if (value is List<Object?> &&
        RegExp(r'^(0|[1-9][0-9]*)$').hasMatch(key)) {
      final index = int.tryParse(key);
      if (index == null || index >= value.length) return null;
      value = value[index];
    } else {
      return null;
    }
  }
  return value;
}

Future<void> validateDatasetSelections(
    DatasetTransaction tx, FormDefinition form, JsonObject data) async {
  await requireFormDatasets(tx, form);
  for (final binding in form.datasetBindings) {
    final value = _responseValue(data, binding.path);
    if (value == null) continue;
    final List<Object?> selections;
    if (binding.selection == DatasetSelection.single) {
      selections = [value];
    } else if (value is List<Object?>) {
      selections = value;
    } else {
      throw InvalidDatasetSelection(binding.path);
    }
    final seen = <String>{};
    for (final item in selections) {
      if (item is! String ||
          !seen.add(item) ||
          await tx.findDatasetItem(binding.datasetId, binding.version, item) ==
              null) {
        throw InvalidDatasetSelection(binding.path);
      }
    }
  }
}
