/// A JSON object with recursively immutable values when decoded by this library.
typedef JsonObject = Map<String, Object?>;

const protocolVersion = '1.0';
const jsonSchemaDialect = 'https://json-schema.org/draft/2020-12/schema';
const maxBatchSize = 500;
const _maxVersion = 2147483647;
final _uuidPattern = RegExp(
  r'^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$',
);
final _timestampPattern = RegExp(
  r'^(?!0000)\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z$',
);
final _pointerPattern = RegExp(r'^(?:/(?:[^~/]|~[01])*)*$');

/// Freeze a JSON tree so callers cannot modify an operation after queueing it.
Object? _freeze(Object? value, [Set<Object>? ancestors]) {
  if (value == null || value is String || value is bool) return value;
  if (value is num && value.isFinite) return value;
  final seen = ancestors ?? Set<Object>.identity();
  if (!seen.add(value)) throw const FormatException('Cyclic JSON value');
  try {
    if (value is List<Object?>) {
      return List<Object?>.unmodifiable(
          value.map((item) => _freeze(item, seen)));
    }
    if (value is Map<String, Object?>) {
      return Map<String, Object?>.unmodifiable(
        value.map((key, item) => MapEntry(key, _freeze(item, seen))),
      );
    }
    throw const FormatException('Value must be valid JSON');
  } finally {
    seen.remove(value);
  }
}

class _Reader {
  final JsonObject json;

  _Reader(Object? input) : json = _object(input);

  static JsonObject _object(Object? input) {
    if (input is! Map<String, Object?>) {
      throw const FormatException('Expected a JSON object');
    }
    return _freeze(input) as JsonObject;
  }

  void keys(Set<String> required, [Set<String> optional = const {}]) {
    if (!json.keys.toSet().containsAll(required) ||
        json.keys.any(
          (key) => !required.contains(key) && !optional.contains(key),
        )) {
      throw const FormatException('Missing or unexpected protocol property');
    }
  }

  String text(String key, {int maxLength = 256}) {
    final value = json[key];
    if (value is! String ||
        value.trim().isEmpty ||
        value.runes.length > maxLength) {
      throw FormatException('Invalid $key');
    }
    return value;
  }

  String uuid(String key) {
    final value = text(key);
    if (!_uuidPattern.hasMatch(value)) {
      throw FormatException('Invalid $key UUID');
    }
    return value;
  }

  int version(String key) {
    final value = json[key];
    if (value is! num || value < 1 || value > _maxVersion || value % 1 != 0) {
      throw FormatException('Invalid $key');
    }
    return value.toInt();
  }

  int count(String key) {
    final value = json[key];
    if (value is! num || value < 0 || value > _maxVersion || value % 1 != 0) {
      throw FormatException('Invalid $key');
    }
    return value.toInt();
  }

  String timestamp(String key) {
    final value = text(key, maxLength: 256);
    final parsed = DateTime.tryParse(value);
    // DateTime.parse normalizes invalid calendar dates. Compare the calendar
    // portion after parsing to reject those instead of accepting them silently.
    if (!_timestampPattern.hasMatch(value) ||
        parsed == null ||
        parsed.toIso8601String().substring(0, 19) != value.substring(0, 19)) {
      throw FormatException('Invalid UTC timestamp for $key');
    }
    return value;
  }

  bool boolean(String key) {
    final value = json[key];
    if (value is! bool) throw FormatException('Invalid $key');
    return value;
  }

  JsonObject object(String key) => _object(json[key]);

  List<Object?> list(String key, {int min = 0, int max = maxBatchSize}) {
    final value = json[key];
    if (value is! List<Object?> || value.length < min || value.length > max) {
      throw FormatException('Invalid $key list');
    }
    return value;
  }

  void message(
    String kind,
    Set<String> required, [
    Set<String> optional = const {},
  ]) {
    keys({'type', 'protocolVersion', ...required}, optional);
    if (json['type'] != kind || json['protocolVersion'] != protocolVersion) {
      throw const FormatException('Unsupported protocol message or version');
    }
  }
}

enum DatasetSelection { single, multiple }

/// Binds a response location to an immutable reference dataset version. The
/// response stores item IDs, with labels and additional metadata in the dataset.
final class DatasetBinding {
  final String path;
  final String datasetId;
  final int version;
  final DatasetSelection selection;

  DatasetBinding._(this.path, this.datasetId, this.version, this.selection);

  factory DatasetBinding.fromJson(Object? value) {
    final reader = _Reader(value)
      ..keys({'path', 'datasetId', 'version', 'selection'});
    final path = reader.text('path', maxLength: 4096);
    if (!_pointerPattern.hasMatch(path)) {
      throw const FormatException('Invalid dataset binding path');
    }
    return DatasetBinding._(
        path,
        reader.text('datasetId'),
        reader.version('version'),
        DatasetSelection.values.firstWhere(
            (item) => item.name == reader.json['selection'],
            orElse: () =>
                throw const FormatException('Invalid dataset selection type')));
  }

  JsonObject toJson() => {
        'path': path,
        'datasetId': datasetId,
        'version': version,
        'selection': selection.name
      };
}

/// Versioned definition of an application's JSON response and UI metadata.
final class FormDefinition {
  final JsonObject _json;
  final String formId;
  final int version;
  final String title;
  final JsonObject dataSchema;
  final JsonObject? uiSchema;
  final bool purgeAfterAcknowledgement;
  final List<DatasetBinding> datasetBindings;

  FormDefinition._(
    this._json,
    this.formId,
    this.version,
    this.title,
    this.dataSchema,
    this.uiSchema,
    this.purgeAfterAcknowledgement,
    this.datasetBindings,
  );

  factory FormDefinition.fromJson(Object? value) {
    final reader = _Reader(value);
    reader.message(
      'form_definition',
      {'formId', 'version', 'title', 'dataSchema', 'retention'},
      {'uiSchema', 'datasetBindings'},
    );
    final schema = reader.object('dataSchema');
    if (schema[r'$schema'] != jsonSchemaDialect || schema['type'] != 'object') {
      throw const FormatException(
        'Expected a JSON Schema 2020-12 object schema',
      );
    }
    final retention = reader.json['retention'];
    if (retention != 'retain' && retention != 'purge_after_ack') {
      throw const FormatException('Invalid form retention policy');
    }
    final bindings = reader.json.containsKey('datasetBindings')
        ? reader.list('datasetBindings').map(DatasetBinding.fromJson).toList()
        : <DatasetBinding>[];
    if (bindings.map((binding) => binding.path).toSet().length !=
        bindings.length) {
      throw const FormatException('Duplicate dataset binding path');
    }
    return FormDefinition._(
      reader.json,
      reader.text('formId'),
      reader.version('version'),
      reader.text('title', maxLength: 512),
      schema,
      reader.json.containsKey('uiSchema') ? reader.object('uiSchema') : null,
      retention == 'purge_after_ack',
      List.unmodifiable(bindings),
    );
  }

  JsonObject toJson() => _json;
}

/// Server-authorized collection status in the scoped definition catalog.
enum FormAvailability { available, archived, deleted, revoked }

/// One ordered form catalog change. Availability changes carry only identity;
/// publishing or restoring a form carries its complete immutable definition.
final class FormChange {
  final String formId;
  final FormAvailability availability;
  final FormDefinition? definition;

  FormChange._(this.formId, this.availability, this.definition);

  factory FormChange.fromJson(Object? value) {
    final reader = _Reader(value)
      ..keys({'formId', 'availability'}, {'definition'});
    final status = FormAvailability.values.firstWhere(
      (item) => item.name == reader.json['availability'],
      orElse: () => throw const FormatException('Invalid form availability'),
    );
    final formId = reader.text('formId');
    final definition = reader.json.containsKey('definition')
        ? FormDefinition.fromJson(reader.json['definition'])
        : null;
    if ((status == FormAvailability.available) != (definition != null) ||
        (definition != null && definition.formId != formId)) {
      throw const FormatException('Form change and definition disagree');
    }
    return FormChange._(formId, status, definition);
  }

  JsonObject toJson() => {
        'formId': formId,
        'availability': availability.name,
        if (definition != null) 'definition': definition!.toJson(),
      };
}

/// One bounded page of ordered changes since an opaque committed cursor.
final class FormChangePage {
  final String? fromCursor;
  final String nextCursor;
  final bool hasMore;
  final List<FormChange> changes;

  FormChangePage._(
      this.fromCursor, this.nextCursor, this.hasMore, this.changes);

  factory FormChangePage.fromJson(Object? value) {
    final reader = _Reader(value)
      ..message(
          'form_changes', {'fromCursor', 'nextCursor', 'hasMore', 'changes'});
    final from = reader.json['fromCursor'] == null
        ? null
        : reader.text('fromCursor', maxLength: 2048);
    final next = reader.text('nextCursor', maxLength: 2048);
    final more = reader.boolean('hasMore');
    final changes = reader.list('changes').map(FormChange.fromJson).toList();
    if (next == from && (more || changes.isNotEmpty)) {
      throw const FormatException('Form change page must advance its cursor');
    }
    return FormChangePage._(from, next, more, List.unmodifiable(changes));
  }

  JsonObject toJson() => {
        'type': 'form_changes',
        'protocolVersion': protocolVersion,
        'fromCursor': fromCursor,
        'nextCursor': nextCursor,
        'hasMore': hasMore,
        'changes': changes.map((change) => change.toJson()).toList(),
      };
}

/// Metadata for an immutable version, including its expected total item count.
final class DatasetManifest {
  final String datasetId;
  final int version;
  final String title;
  final int itemCount;

  DatasetManifest._(this.datasetId, this.version, this.title, this.itemCount);

  factory DatasetManifest.fromJson(Object? value) {
    final reader = _Reader(value)
      ..keys({'datasetId', 'version', 'title', 'itemCount'});
    return DatasetManifest._(
        reader.text('datasetId'),
        reader.version('version'),
        reader.text('title', maxLength: 512),
        reader.count('itemCount'));
  }

  JsonObject toJson() => {
        'datasetId': datasetId,
        'version': version,
        'title': title,
        'itemCount': itemCount
      };
}

enum DatasetAvailability { available, archived, deleted, revoked }

final class DatasetChange {
  final String datasetId;
  final DatasetAvailability availability;
  final DatasetManifest? manifest;

  DatasetChange._(this.datasetId, this.availability, this.manifest);

  factory DatasetChange.fromJson(Object? value) {
    final reader = _Reader(value)
      ..keys({'datasetId', 'availability'}, {'manifest'});
    final id = reader.text('datasetId');
    final status = DatasetAvailability.values.firstWhere(
        (item) => item.name == reader.json['availability'],
        orElse: () =>
            throw const FormatException('Invalid dataset availability'));
    final manifest = reader.json.containsKey('manifest')
        ? DatasetManifest.fromJson(reader.json['manifest'])
        : null;
    if ((status == DatasetAvailability.available) != (manifest != null) ||
        (manifest != null && manifest.datasetId != id)) {
      throw const FormatException('Dataset change and manifest disagree');
    }
    return DatasetChange._(id, status, manifest);
  }

  JsonObject toJson() => {
        'datasetId': datasetId,
        'availability': availability.name,
        if (manifest != null) 'manifest': manifest!.toJson()
      };
}

final class DatasetChangePage {
  final String? fromCursor;
  final String nextCursor;
  final bool hasMore;
  final List<DatasetChange> changes;

  DatasetChangePage._(
      this.fromCursor, this.nextCursor, this.hasMore, this.changes);

  factory DatasetChangePage.fromJson(Object? value) {
    final reader = _Reader(value)
      ..message('dataset_changes',
          {'fromCursor', 'nextCursor', 'hasMore', 'changes'});
    final from = reader.json['fromCursor'] == null
        ? null
        : reader.text('fromCursor', maxLength: 2048);
    final next = reader.text('nextCursor', maxLength: 2048);
    final more = reader.boolean('hasMore');
    final changes = reader.list('changes').map(DatasetChange.fromJson).toList();
    if (next == from && (more || changes.isNotEmpty)) {
      throw const FormatException(
          'Dataset change page must advance its cursor');
    }
    return DatasetChangePage._(from, next, more, List.unmodifiable(changes));
  }

  JsonObject toJson() => {
        'type': 'dataset_changes',
        'protocolVersion': protocolVersion,
        'fromCursor': fromCursor,
        'nextCursor': nextCursor,
        'hasMore': hasMore,
        'changes': changes.map((change) => change.toJson()).toList()
      };
}

/// One stable reference item in a dataset version. Attributes are ordinary
/// JSON metadata, separate from the stable ID submitted in a response.
final class DatasetItem {
  final JsonObject _json;
  final String itemId;
  final String label;
  final JsonObject? attributes;

  DatasetItem._(this._json, this.itemId, this.label, this.attributes);

  factory DatasetItem.fromJson(Object? value) {
    final reader = _Reader(value)..keys({'itemId', 'label'}, {'attributes'});
    return DatasetItem._(
        reader.json,
        reader.text('itemId'),
        reader.text('label', maxLength: 512),
        reader.json.containsKey('attributes')
            ? reader.object('attributes')
            : null);
  }

  JsonObject toJson() => _json;
}

/// One bounded page for an exact dataset version. A null next cursor denotes
/// the terminal page, which must agree with the manifest's total item count.
final class DatasetItemPage {
  final String datasetId;
  final int version;
  final String? fromCursor;
  final String? nextCursor;
  final List<DatasetItem> items;

  DatasetItemPage._(this.datasetId, this.version, this.fromCursor,
      this.nextCursor, this.items);

  factory DatasetItemPage.fromJson(Object? value) {
    final reader = _Reader(value)
      ..message('dataset_items',
          {'datasetId', 'version', 'fromCursor', 'nextCursor', 'items'});
    final from = reader.json['fromCursor'] == null
        ? null
        : reader.text('fromCursor', maxLength: 2048);
    final next = reader.json['nextCursor'] == null
        ? null
        : reader.text('nextCursor', maxLength: 2048);
    final items = reader.list('items').map(DatasetItem.fromJson).toList();
    if (items.map((item) => item.itemId).toSet().length != items.length ||
        (next != null && (next == from || items.isEmpty))) {
      throw const FormatException(
          'Dataset item page contains duplicate IDs or cannot advance');
    }
    return DatasetItemPage._(reader.text('datasetId'),
        reader.version('version'), from, next, List.unmodifiable(items));
  }

  JsonObject toJson() => {
        'type': 'dataset_items',
        'protocolVersion': protocolVersion,
        'datasetId': datasetId,
        'version': version,
        'fromCursor': fromCursor,
        'nextCursor': nextCursor,
        'items': items.map((item) => item.toJson()).toList()
      };
}

/// Links a revised upload to the reviewed server revision and return command.
final class Correction {
  final String commandId;
  final int baseRevision;

  Correction._(this.commandId, this.baseRevision);

  factory Correction.fromJson(Object? value) {
    final reader = _Reader(value)..keys({'commandId', 'baseRevision'});
    return Correction._(
      reader.uuid('commandId'),
      reader.version('baseRevision'),
    );
  }

  JsonObject toJson() => {'commandId': commandId, 'baseRevision': baseRevision};
}

/// Attachment bytes are transferred in independently retryable bounded chunks.
const attachmentChunkBytes = 256 * 1024;
const maxAttachmentBytes = 100 * 1024 * 1024;
const maxSubmissionAttachments = 100;
final _sha256Pattern = RegExp(r'^[0-9a-f]{64}$');
final _mimePattern = RegExp(r'^[a-z0-9][a-z0-9.+-]*/[a-z0-9][a-z0-9.+-]*$');

List<String> _attachmentIds(_Reader reader) {
  if (!reader.json.containsKey('attachmentIds')) return const [];
  final items = reader.list('attachmentIds', max: maxSubmissionAttachments);
  if (items.any((value) => value is! String || !_uuidPattern.hasMatch(value)) ||
      items.toSet().length != items.length) {
    throw const FormatException('Invalid or duplicate attachment ID');
  }
  return List.unmodifiable(items.cast<String>());
}

/// Immutable registration for one file within an authenticated logical record.
/// The media type is supplied by the application and must be checked by the server.
final class AttachmentManifest {
  final String attachmentId;
  final String clientId;
  final String formId;
  final int sizeBytes;
  final String sha256;
  final String contentType;
  const AttachmentManifest._(this.attachmentId, this.clientId, this.formId,
      this.sizeBytes, this.sha256, this.contentType);

  factory AttachmentManifest.fromJson(Object? value) {
    final reader = _Reader(value)
      ..message('attachment_manifest', {
        'attachmentId',
        'clientId',
        'formId',
        'sizeBytes',
        'sha256',
        'contentType'
      });
    final size = reader.version('sizeBytes');
    final digest = reader.text('sha256');
    final contentType = reader.text('contentType', maxLength: 127);
    if (size > maxAttachmentBytes ||
        !_sha256Pattern.hasMatch(digest) ||
        !_mimePattern.hasMatch(contentType)) {
      throw const FormatException('Invalid attachment manifest');
    }
    return AttachmentManifest._(
        reader.uuid('attachmentId'),
        reader.uuid('clientId'),
        reader.text('formId'),
        size,
        digest,
        contentType);
  }

  JsonObject toJson() => {
        'type': 'attachment_manifest',
        'protocolVersion': protocolVersion,
        'attachmentId': attachmentId,
        'clientId': clientId,
        'formId': formId,
        'sizeBytes': sizeBytes,
        'sha256': sha256,
        'contentType': contentType
      };
}

enum AttachmentTransferState { receiving, scanning, accepted, rejected }

/// Durable server progress. Accepted means the entire content hash was checked
/// and required malware scanning passed. The SDK validates the echoed manifest.
final class AttachmentProgress {
  final AttachmentManifest manifest;
  final int receivedBytes;
  final AttachmentTransferState state;
  final String? serverAttachmentId;
  final String? rejectionCode;
  const AttachmentProgress._(this.manifest, this.receivedBytes, this.state,
      this.serverAttachmentId, this.rejectionCode);

  factory AttachmentProgress.fromJson(Object? value) {
    final reader = _Reader(value)
      ..message('attachment_progress', {'manifest', 'receivedBytes', 'state'},
          {'serverAttachmentId', 'rejectionCode'});
    final manifest = AttachmentManifest.fromJson(reader.json['manifest']);
    final received = reader.count('receivedBytes');
    final state = AttachmentTransferState.values.firstWhere(
        (state) => state.name == reader.json['state'],
        orElse: () =>
            throw const FormatException('Invalid attachment progress state'));
    final serverId = reader.json.containsKey('serverAttachmentId')
        ? reader.text('serverAttachmentId')
        : null;
    final code = reader.json.containsKey('rejectionCode')
        ? reader.text('rejectionCode', maxLength: 128)
        : null;
    if (received > manifest.sizeBytes ||
        (received != manifest.sizeBytes &&
            received % attachmentChunkBytes != 0) ||
        (state == AttachmentTransferState.receiving &&
            received == manifest.sizeBytes) ||
        ((state == AttachmentTransferState.scanning ||
                state == AttachmentTransferState.accepted) &&
            received != manifest.sizeBytes) ||
        (state == AttachmentTransferState.accepted) != (serverId != null) ||
        (state == AttachmentTransferState.rejected) != (code != null)) {
      throw const FormatException('Inconsistent attachment progress');
    }
    return AttachmentProgress._(manifest, received, state, serverId, code);
  }

  JsonObject toJson() => {
        'type': 'attachment_progress',
        'protocolVersion': protocolVersion,
        'manifest': manifest.toJson(),
        'receivedBytes': receivedBytes,
        'state': state.name,
        if (serverAttachmentId != null)
          'serverAttachmentId': serverAttachmentId,
        if (rejectionCode != null) 'rejectionCode': rejectionCode
      };
}

/// One immutable upload operation. `clientId` survives future corrections;
/// `operationId` is reused only for retries of this specific operation.
final class SubmissionUpload {
  final JsonObject _json;
  final String operationId;
  final String clientId;
  final String formId;
  final int formVersion;
  final String collectedAt;
  final JsonObject data;
  final Correction? correction;
  final List<String> attachmentIds;

  SubmissionUpload._(
    this._json,
    this.operationId,
    this.clientId,
    this.formId,
    this.formVersion,
    this.collectedAt,
    this.data,
    this.correction,
    this.attachmentIds,
  );

  factory SubmissionUpload.fromJson(Object? value) {
    final reader = _Reader(value)
      ..keys(
        {
          'operationId',
          'clientId',
          'formId',
          'formVersion',
          'collectedAt',
          'data',
        },
        {'correction', 'attachmentIds'},
      );
    return SubmissionUpload._(
      reader.json,
      reader.uuid('operationId'),
      reader.uuid('clientId'),
      reader.text('formId'),
      reader.version('formVersion'),
      reader.timestamp('collectedAt'),
      reader.object('data'),
      reader.json.containsKey('correction')
          ? Correction.fromJson(reader.json['correction'])
          : null,
      _attachmentIds(reader),
    );
  }

  JsonObject toJson() => _json;
}

final class SubmissionBatch {
  final List<SubmissionUpload> submissions;

  SubmissionBatch._(this.submissions);

  factory SubmissionBatch.fromJson(Object? value) {
    final reader = _Reader(value)..message('submission_batch', {'submissions'});
    return SubmissionBatch.fromSubmissions(
      reader.list('submissions', min: 1).map(SubmissionUpload.fromJson),
    );
  }

  /// Construct a batch from already validated, immutable queued operations.
  factory SubmissionBatch.fromSubmissions(Iterable<SubmissionUpload> items) {
    final submissions = items.take(maxBatchSize + 1).toList();
    if (submissions.isEmpty || submissions.length > maxBatchSize) {
      throw const FormatException('Invalid submission batch size');
    }
    if (submissions.map((item) => item.operationId).toSet().length !=
            submissions.length ||
        submissions.map((item) => item.clientId).toSet().length !=
            submissions.length) {
      throw const FormatException(
        'Duplicate operation or record in submission batch',
      );
    }
    return SubmissionBatch._(List.unmodifiable(submissions));
  }

  JsonObject toJson() => {
        'type': 'submission_batch',
        'protocolVersion': protocolVersion,
        'submissions': submissions.map((item) => item.toJson()).toList(),
      };
}

final class SubmissionFailure {
  final String code;
  final String message;
  final bool retryable;

  SubmissionFailure._(this.code, this.message, this.retryable);

  factory SubmissionFailure.fromJson(Object? value) {
    final reader = _Reader(value)..keys({'code', 'message', 'retryable'});
    return SubmissionFailure._(
      reader.text('code', maxLength: 128),
      reader.text('message', maxLength: 4096),
      reader.boolean('retryable'),
    );
  }
}

enum SubmissionReceiptStatus { accepted, alreadyAccepted, rejected }

final class SubmissionReceipt {
  final JsonObject _json;
  final String operationId;
  final String clientId;
  final SubmissionReceiptStatus status;
  final String? submissionId;
  final int? revision;
  final SubmissionFailure? error;

  SubmissionReceipt._(
    this._json,
    this.operationId,
    this.clientId,
    this.status, {
    this.submissionId,
    this.revision,
    this.error,
  });

  factory SubmissionReceipt.fromJson(Object? value) {
    final reader = _Reader(value);
    final operationId = reader.uuid('operationId');
    final clientId = reader.uuid('clientId');
    const common = {'operationId', 'clientId', 'status'};
    switch (reader.json['status']) {
      case 'accepted':
      case 'already_accepted':
        reader.keys({...common, 'submissionId', 'revision'});
        return SubmissionReceipt._(
          reader.json,
          operationId,
          clientId,
          reader.json['status'] == 'accepted'
              ? SubmissionReceiptStatus.accepted
              : SubmissionReceiptStatus.alreadyAccepted,
          submissionId: reader.text('submissionId'),
          revision: reader.version('revision'),
        );
      case 'rejected':
        reader.keys({...common, 'error'});
        return SubmissionReceipt._(
          reader.json,
          operationId,
          clientId,
          SubmissionReceiptStatus.rejected,
          error: SubmissionFailure.fromJson(reader.json['error']),
        );
      default:
        throw const FormatException('Unknown submission receipt status');
    }
  }

  JsonObject toJson() => _json;
}

/// Verified outcomes keyed by operation ID. The application must persist the
/// accepted receipts atomically before advancing or deleting queued data.
final class ReconciledReceipts {
  final Map<String, SubmissionReceipt> accepted;
  final Map<String, SubmissionReceipt> rejected;
  final Set<String> unacknowledgedOperationIds;

  ReconciledReceipts._(
    Map<String, SubmissionReceipt> accepted,
    Map<String, SubmissionReceipt> rejected,
    Set<String> unacknowledged,
  )   : accepted = Map.unmodifiable(accepted),
        rejected = Map.unmodifiable(rejected),
        unacknowledgedOperationIds = Set.unmodifiable(unacknowledged);
}

final class SubmissionReceipts {
  final List<SubmissionReceipt> results;

  SubmissionReceipts._(this.results);

  factory SubmissionReceipts.fromJson(Object? value) {
    final reader = _Reader(value)..message('submission_receipts', {'results'});
    final results =
        reader.list('results').map(SubmissionReceipt.fromJson).toList();
    if (results.map((item) => item.operationId).toSet().length !=
        results.length) {
      throw const FormatException('Duplicate submission receipt');
    }
    return SubmissionReceipts._(List.unmodifiable(results));
  }

  /// Validate the entire reply before returning any state changes. Missing
  /// receipts are retained as pending. Foreign or inconsistent receipts fail.
  ReconciledReceipts reconcile(SubmissionBatch request) {
    final pending = {
      for (final item in request.submissions) item.operationId: item,
    };
    final accepted = <String, SubmissionReceipt>{};
    final rejected = <String, SubmissionReceipt>{};
    final serverIds = <String>{};
    for (final receipt in results) {
      final submission = pending.remove(receipt.operationId);
      if (submission == null || submission.clientId != receipt.clientId) {
        throw const FormatException(
          'Receipt does not match the requested operation',
        );
      }
      if (receipt.status == SubmissionReceiptStatus.rejected) {
        rejected[receipt.operationId] = receipt;
        continue;
      }
      final expectedRevision = (submission.correction?.baseRevision ?? 0) + 1;
      if (receipt.revision != expectedRevision ||
          !serverIds.add(receipt.submissionId!)) {
        throw const FormatException('Inconsistent accepted submission receipt');
      }
      accepted[receipt.operationId] = receipt;
    }
    return ReconciledReceipts._(accepted, rejected, pending.keys.toSet());
  }

  JsonObject toJson() => {
        'type': 'submission_receipts',
        'protocolVersion': protocolVersion,
        'results': results.map((item) => item.toJson()).toList(),
      };
}

/// The prior record returned only to support a specific authorized correction.
final class CorrectionSnapshot {
  final String formId;
  final int formVersion;
  final String collectedAt;
  final JsonObject data;
  final List<String> attachmentIds;

  CorrectionSnapshot._(
    this.formId,
    this.formVersion,
    this.collectedAt,
    this.data,
    this.attachmentIds,
  );

  factory CorrectionSnapshot.fromJson(Object? value) {
    final reader = _Reader(value)
      ..keys(
          {'formId', 'formVersion', 'collectedAt', 'data'}, {'attachmentIds'});
    return CorrectionSnapshot._(
      reader.text('formId'),
      reader.version('formVersion'),
      reader.timestamp('collectedAt'),
      reader.object('data'),
      _attachmentIds(reader),
    );
  }
}

/// Review details shown to the collector while editing a returned draft.
final class CorrectionReview {
  final String reason;
  final List<String> fields;
  final String? dueAt;

  CorrectionReview._(this.reason, this.fields, this.dueAt);

  factory CorrectionReview.fromJson(Object? value) {
    final reader = _Reader(value)..keys({'reason'}, {'fields', 'dueAt'});
    final fields = <String>[];
    if (reader.json.containsKey('fields')) {
      for (final field in reader.list('fields', max: 200)) {
        if (field is! String || !_pointerPattern.hasMatch(field)) {
          throw const FormatException('Invalid correction field JSON Pointer');
        }
        fields.add(field);
      }
    }
    return CorrectionReview._(
        reader.text('reason', maxLength: 4096),
        List.unmodifiable(fields),
        reader.json.containsKey('dueAt') ? reader.timestamp('dueAt') : null);
  }

  JsonObject toJson() =>
      {'reason': reason, 'fields': fields, if (dueAt != null) 'dueAt': dueAt};
}

enum ServerCommandAction { deleteSubmission, returnToDraft, cancelCommand }

/// Record identity bound to a command, without review text or response data.
final class CommandAddress {
  final String clientId;
  final String submissionId;
  final int expectedRevision;
  final ServerCommandAction action;

  CommandAddress._(
      this.clientId, this.submissionId, this.expectedRevision, this.action);

  factory CommandAddress.fromJson(Object? value) {
    final reader = _Reader(value);
    reader.keys({'clientId', 'submissionId', 'expectedRevision', 'action'});
    final action = switch (reader.json['action']) {
      'delete_submission' => ServerCommandAction.deleteSubmission,
      'return_to_draft' => ServerCommandAction.returnToDraft,
      'cancel_command' => ServerCommandAction.cancelCommand,
      _ => throw const FormatException('Unsupported command address'),
    };
    return CommandAddress._(
        reader.uuid('clientId'),
        reader.text('submissionId'),
        reader.version('expectedRevision'),
        action);
  }

  JsonObject toJson() => {
        'clientId': clientId,
        'submissionId': submissionId,
        'expectedRevision': expectedRevision,
        'action': switch (action) {
          ServerCommandAction.deleteSubmission => 'delete_submission',
          ServerCommandAction.returnToDraft => 'return_to_draft',
          ServerCommandAction.cancelCommand => 'cancel_command',
        },
      };
}

/// A bounded command addressed to one specific accepted record revision.
final class ServerCommand {
  final JsonObject _json;
  final String commandId;
  final String clientId;
  final String submissionId;
  final int expectedRevision;
  final String issuedAt;
  final ServerCommandAction action;
  final String? reason;
  final List<String> fields;
  final String? dueAt;
  final CorrectionSnapshot? snapshot;
  final String? targetCommandId;
  final CommandAddress? cancellationTarget;

  CommandAddress get address =>
      CommandAddress._(clientId, submissionId, expectedRevision, action);

  ServerCommand._(
    this._json,
    this.commandId,
    this.clientId,
    this.submissionId,
    this.expectedRevision,
    this.issuedAt,
    this.action, {
    this.reason,
    this.fields = const [],
    this.dueAt,
    this.snapshot,
    this.targetCommandId,
    this.cancellationTarget,
  });

  CorrectionReview? get review =>
      reason == null ? null : CorrectionReview._(reason!, fields, dueAt);

  factory ServerCommand.fromJson(Object? value) {
    final reader = _Reader(value);
    const common = {
      'commandId',
      'clientId',
      'submissionId',
      'expectedRevision',
      'issuedAt',
      'action',
    };
    final commandId = reader.uuid('commandId');
    final clientId = reader.uuid('clientId');
    final submissionId = reader.text('submissionId');
    final revision = reader.version('expectedRevision');
    final issuedAt = reader.timestamp('issuedAt');
    switch (reader.json['action']) {
      case 'delete_submission':
        reader.keys(common);
        return ServerCommand._(
          reader.json,
          commandId,
          clientId,
          submissionId,
          revision,
          issuedAt,
          ServerCommandAction.deleteSubmission,
        );
      case 'return_to_draft':
        reader.keys({...common, 'reason'}, {'fields', 'dueAt', 'snapshot'});
        final review = CorrectionReview.fromJson({
          'reason': reader.json['reason'],
          if (reader.json.containsKey('fields'))
            'fields': reader.json['fields'],
          if (reader.json.containsKey('dueAt')) 'dueAt': reader.json['dueAt'],
        });
        return ServerCommand._(
          reader.json,
          commandId,
          clientId,
          submissionId,
          revision,
          issuedAt,
          ServerCommandAction.returnToDraft,
          reason: review.reason,
          fields: review.fields,
          dueAt: review.dueAt,
          snapshot: reader.json.containsKey('snapshot')
              ? CorrectionSnapshot.fromJson(reader.json['snapshot'])
              : null,
        );
      case 'cancel_command':
        reader.keys({...common, 'targetCommandId', 'targetAction'});
        final targetId = reader.uuid('targetCommandId');
        final target = CommandAddress.fromJson({
          'clientId': clientId,
          'submissionId': submissionId,
          'expectedRevision': revision,
          'action': reader.json['targetAction'],
        });
        if (targetId == commandId ||
            target.action == ServerCommandAction.cancelCommand) {
          throw const FormatException('Invalid cancellation target');
        }
        return ServerCommand._(reader.json, commandId, clientId, submissionId,
            revision, issuedAt, ServerCommandAction.cancelCommand,
            targetCommandId: targetId, cancellationTarget: target);
      default:
        throw const FormatException('Unsupported server command');
    }
  }

  JsonObject toJson() => _json;
}

final class CommandBatch {
  final List<ServerCommand> commands;

  CommandBatch._(this.commands);

  factory CommandBatch.fromJson(Object? value) {
    final reader = _Reader(value)..message('command_batch', {'commands'});
    final commands =
        reader.list('commands').map(ServerCommand.fromJson).toList();
    if (commands.map((command) => command.commandId).toSet().length !=
        commands.length) {
      throw const FormatException('Duplicate command in batch');
    }
    return CommandBatch._(List.unmodifiable(commands));
  }

  JsonObject toJson() => {
        'type': 'command_batch',
        'protocolVersion': protocolVersion,
        'commands': commands.map((command) => command.toJson()).toList(),
      };
}

enum CommandReceiptStatus { applied, alreadyApplied, deferred, rejected }

final class CommandReceipt {
  final JsonObject _json;
  final String commandId;
  final CommandReceiptStatus status;
  final String? code;
  final String? message;

  CommandReceipt._(
    this._json,
    this.commandId,
    this.status, {
    this.code,
    this.message,
  });

  factory CommandReceipt.fromJson(Object? value) {
    final reader = _Reader(value);
    final commandId = reader.uuid('commandId');
    switch (reader.json['status']) {
      case 'applied':
      case 'already_applied':
        reader.keys({'commandId', 'status'});
        return CommandReceipt._(
          reader.json,
          commandId,
          reader.json['status'] == 'applied'
              ? CommandReceiptStatus.applied
              : CommandReceiptStatus.alreadyApplied,
        );
      case 'deferred':
      case 'rejected':
        reader.keys({'commandId', 'status', 'code'}, {'message'});
        return CommandReceipt._(
          reader.json,
          commandId,
          reader.json['status'] == 'deferred'
              ? CommandReceiptStatus.deferred
              : CommandReceiptStatus.rejected,
          code: reader.text('code', maxLength: 128),
          message: reader.json.containsKey('message')
              ? reader.text('message', maxLength: 4096)
              : null,
        );
      default:
        throw const FormatException('Unsupported command receipt status');
    }
  }

  JsonObject toJson() => _json;
}

final class CommandReceipts {
  final List<CommandReceipt> results;

  CommandReceipts._(this.results);

  factory CommandReceipts.fromJson(Object? value) {
    final reader = _Reader(value)..message('command_receipts', {'results'});
    final results =
        reader.list('results').map(CommandReceipt.fromJson).toList();
    if (results.map((item) => item.commandId).toSet().length !=
        results.length) {
      throw const FormatException('Duplicate command receipt');
    }
    return CommandReceipts._(List.unmodifiable(results));
  }

  JsonObject toJson() => {
        'type': 'command_receipts',
        'protocolVersion': protocolVersion,
        'results': results.map((item) => item.toJson()).toList(),
      };
}

/// Echo of command receipts durably recorded by the server. Partial results
/// are allowed; the coordinator correlates exact sent outcomes before clearing
/// its local acknowledgement outbox.
final class CommandReceiptAcknowledgements {
  final List<CommandReceipt> results;

  CommandReceiptAcknowledgements._(this.results);

  factory CommandReceiptAcknowledgements.fromJson(Object? value) {
    final reader = _Reader(value)
      ..message('command_receipt_acknowledgements', {'results'});
    final results =
        reader.list('results').map(CommandReceipt.fromJson).toList();
    if (results.map((item) => item.commandId).toSet().length !=
        results.length) {
      throw const FormatException('Duplicate command receipt acknowledgement');
    }
    return CommandReceiptAcknowledgements._(List.unmodifiable(results));
  }

  JsonObject toJson() => {
        'type': 'command_receipt_acknowledgements',
        'protocolVersion': protocolVersion,
        'results': results.map((item) => item.toJson()).toList()
      };
}
