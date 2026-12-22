part of '../gada_sync_sqlite.dart';

// SQLite BINARY sorts UTF-8 bytes, while the core cursor contract compares
// Dart UTF-16 code units. Store explicit big-endian keys for arbitrary IDs.
Uint8List _sortKey(String value) {
  final data = ByteData(value.length * 2);
  for (var i = 0; i < value.length; i++) {
    data.setUint16(i * 2, value.codeUnitAt(i));
  }
  return data.buffer.asUint8List();
}

int? _micros(DateTime? value) => value?.microsecondsSinceEpoch;
DateTime? _date(Object? value) => value == null
    ? null
    : DateTime.fromMicrosecondsSinceEpoch(value as int, isUtc: true);
JsonObject _body(Row row) => jsonDecode(row['body'] as String) as JsonObject;

final class _SqliteTransaction implements SubmissionQueueTransaction {
  final Database _db;
  bool active = true;
  bool dirty = false;
  _SqliteTransaction(this._db);

  ResultSet _select(String sql, [List<Object?> args = const []]) {
    if (!active) throw StateError('Storage transaction is closed');
    return _db.select(sql, args);
  }

  void _write(String sql, [List<Object?> args = const []]) {
    if (!active) throw StateError('Storage transaction is closed');
    _db.execute(sql, args);
    dirty = true;
  }

  T? _find<T>(String sql, List<Object?> args, T Function(JsonObject) decode) {
    final rows = _select(sql, args);
    return rows.isEmpty ? null : decode(_body(rows.single));
  }

  List<T> _list<T>(
    String sql,
    List<Object?> args,
    T Function(JsonObject) decode,
  ) => _select(
    sql,
    args,
  ).map((row) => decode(_body(row))).toList(growable: false);

  String? _meta(String name) {
    final rows = _select('SELECT value FROM metadata WHERE name=?', [name]);
    return rows.isEmpty ? null : rows.single['value'] as String;
  }

  void _setMeta(String name, String value) => _write(
    'INSERT INTO metadata(name,value) VALUES (?,?) ON CONFLICT(name) DO UPDATE SET value=excluded.value',
    [name, value],
  );

  @override
  Future<String?> readFormCursor() async => _meta('form_cursor');
  @override
  Future<void> writeFormCursor(String cursor) async =>
      _setMeta('form_cursor', cursor);
  @override
  Future<String?> readDatasetCursor() async => _meta('dataset_cursor');
  @override
  Future<void> writeDatasetCursor(String cursor) async =>
      _setMeta('dataset_cursor', cursor);
  @override
  Future<void> writeLastAcceptedAt(DateTime at) async =>
      _setMeta('last_accepted_at', at.toUtc().toIso8601String());

  @override
  Future<FormAvailability?> findFormAvailability(String formId) async {
    final rows = _select(
      'SELECT state FROM form_availability WHERE form_id=?',
      [formId],
    );
    return rows.isEmpty
        ? null
        : FormAvailability.values.byName(rows.single['state'] as String);
  }

  @override
  Future<void> putFormAvailability(
    String formId,
    FormAvailability availability,
  ) async => _write(
    '''INSERT INTO form_availability(form_id,sort_key,state) VALUES (?,?,?)
        ON CONFLICT(form_id) DO UPDATE SET state=excluded.state''',
    [formId, _sortKey(formId), availability.name],
  );

  @override
  Future<FormDefinition?> findFormDefinition(
    String formId,
    int version,
  ) async => _find('SELECT body FROM forms WHERE form_id=? AND version=?', [
    formId,
    version,
  ], FormDefinition.fromJson);

  @override
  Future<FormDefinition?> findLatestFormDefinition(String formId) async =>
      _find(
        'SELECT body FROM forms WHERE form_id=? ORDER BY version DESC LIMIT 1',
        [formId],
        FormDefinition.fromJson,
      );

  @override
  Future<void> putFormDefinition(FormDefinition definition) async {
    _write('INSERT INTO forms(form_id,version,body) VALUES (?,?,?)', [
      definition.formId,
      definition.version,
      jsonEncode(definition.toJson()),
    ]);
    for (final binding in definition.datasetBindings) {
      _write(
        '''INSERT INTO form_bindings(form_id,form_version,dataset_id,dataset_version)
        VALUES (?,?,?,?) ON CONFLICT(form_id,form_version,dataset_id,dataset_version) DO NOTHING''',
        [
          definition.formId,
          definition.version,
          binding.datasetId,
          binding.version,
        ],
      );
    }
  }

  @override
  Future<List<FormDefinition>> readAvailableForms(
    int limit, {
    String? afterFormId,
  }) async => _list(
    '''SELECT f.body FROM form_availability a JOIN forms f ON f.form_id=a.form_id
        AND f.version=(SELECT max(version) FROM forms WHERE form_id=a.form_id)
        WHERE a.state='available' ${afterFormId == null ? '' : 'AND a.sort_key>?'}
        ORDER BY a.sort_key LIMIT ?''',
    [if (afterFormId != null) _sortKey(afterFormId), limit],
    FormDefinition.fromJson,
  );

  @override
  Future<DatasetAvailability?> findDatasetAvailability(String datasetId) async {
    final rows = _select(
      'SELECT state FROM dataset_availability WHERE dataset_id=?',
      [datasetId],
    );
    return rows.isEmpty
        ? null
        : DatasetAvailability.values.byName(rows.single['state'] as String);
  }

  @override
  Future<void> putDatasetAvailability(
    String datasetId,
    DatasetAvailability availability,
  ) async => _write(
    '''INSERT INTO dataset_availability(dataset_id,state) VALUES (?,?)
        ON CONFLICT(dataset_id) DO UPDATE SET state=excluded.state''',
    [datasetId, availability.name],
  );

  @override
  Future<CachedDatasetVersion?> findDatasetVersion(
    String datasetId,
    int version,
  ) async => _find(
    'SELECT body FROM dataset_versions WHERE dataset_id=? AND version=?',
    [datasetId, version],
    CachedDatasetVersion.fromJson,
  );

  @override
  Future<void> putDatasetVersion(CachedDatasetVersion version) async => _write(
    '''INSERT INTO dataset_versions(dataset_id,version,complete,body) VALUES (?,?,?,?)
        ON CONFLICT(dataset_id,version) DO UPDATE SET complete=excluded.complete,body=excluded.body''',
    [
      version.manifest.datasetId,
      version.manifest.version,
      version.complete ? 1 : 0,
      jsonEncode(version.toJson()),
    ],
  );

  @override
  Future<List<CachedDatasetVersion>> readRequiredIncompleteVersions(
    int limit,
  ) async => _list(
    r'''SELECT d.body FROM dataset_versions d JOIN dataset_availability da ON da.dataset_id=d.dataset_id
      WHERE d.complete=0 AND da.state IN ('available','archived') AND EXISTS (
        SELECT 1 FROM form_bindings b JOIN form_availability fa ON fa.form_id=b.form_id
        WHERE b.dataset_id=d.dataset_id AND b.dataset_version=d.version
          AND fa.state IN ('available','archived') AND (
            (fa.state='available' AND b.form_version=(SELECT max(version) FROM forms WHERE form_id=b.form_id))
            OR EXISTS (SELECT 1 FROM drafts r WHERE r.form_id=b.form_id AND json_extract(r.body,'$.candidate.formVersion')=b.form_version)
            OR EXISTS (SELECT 1 FROM operations o WHERE o.form_id=b.form_id AND o.form_version=b.form_version AND o.is_current=1 AND o.state IN ('pending','failed'))
          )
      ) ORDER BY d.dataset_id,d.version LIMIT ?''',
    [limit],
    CachedDatasetVersion.fromJson,
  );

  @override
  Future<DatasetItem?> findDatasetItem(
    String datasetId,
    int version,
    String itemId,
  ) async => _find(
    'SELECT body FROM dataset_items WHERE dataset_id=? AND version=? AND item_id=?',
    [datasetId, version, itemId],
    DatasetItem.fromJson,
  );

  @override
  Future<void> insertDatasetItem(
    String datasetId,
    int version,
    DatasetItem item,
  ) async => _write(
    '''INSERT INTO dataset_items(dataset_id,version,item_id,sort_key,label_search,id_search,body)
        VALUES (?,?,?,?,?,?,?)''',
    [
      datasetId,
      version,
      item.itemId,
      _sortKey(item.itemId),
      item.label.toLowerCase(),
      item.itemId.toLowerCase(),
      jsonEncode(item.toJson()),
    ],
  );

  @override
  Future<List<DatasetItem>> searchDatasetItems(
    String datasetId,
    int version, {
    required String query,
    required int limit,
    String? afterItemId,
  }) async => _list(
    '''SELECT body FROM dataset_items WHERE dataset_id=? AND version=?
        AND (instr(label_search,?)>0 OR instr(id_search,?)>0)
        ${afterItemId == null ? '' : 'AND sort_key>?'} ORDER BY sort_key LIMIT ?''',
    [
      datasetId,
      version,
      query,
      query,
      if (afterItemId != null) _sortKey(afterItemId),
      limit,
    ],
    DatasetItem.fromJson,
  );

  @override
  Future<SubmissionDraft?> findDraft(String operationId) async => _find(
    'SELECT body FROM drafts WHERE operation_id=?',
    [operationId],
    SubmissionDraft.fromJson,
  );
  @override
  Future<SubmissionDraft?> findDraftForClient(String clientId) async => _find(
    'SELECT body FROM drafts WHERE client_id=?',
    [clientId],
    SubmissionDraft.fromJson,
  );
  @override
  Future<List<SubmissionDraft>> readDrafts(
    int limit, {
    String? afterOperationId,
    String? formId,
  }) async => _list(
    '''SELECT body FROM drafts WHERE 1=1 ${formId == null ? '' : 'AND form_id=?'}
        ${afterOperationId == null ? '' : 'AND operation_id>?'} ORDER BY operation_id LIMIT ?''',
    [?formId, ?afterOperationId, limit],
    SubmissionDraft.fromJson,
  );

  @override
  Future<void> putDraft(SubmissionDraft draft) async {
    if (_select('SELECT 1 FROM operations WHERE operation_id=?', [
      draft.operationId,
    ]).isNotEmpty) {
      throw StateError('Operation already queued');
    }
    _write(
      '''INSERT INTO drafts(operation_id,client_id,form_id,has_review,body) VALUES (?,?,?,?,?)
      ON CONFLICT(operation_id) DO UPDATE SET client_id=excluded.client_id,form_id=excluded.form_id,
      has_review=excluded.has_review,body=excluded.body''',
      [
        draft.operationId,
        draft.clientId,
        draft.formId,
        draft.review == null ? 0 : 1,
        jsonEncode(draft.toJson()),
      ],
    );
    _write('DELETE FROM draft_attachments WHERE operation_id=?', [
      draft.operationId,
    ]);
    for (final id in draft.attachmentIds) {
      _write(
        'INSERT INTO draft_attachments(operation_id,attachment_id) VALUES (?,?)',
        [draft.operationId, id],
      );
    }
  }

  @override
  Future<void> deleteDraft(String operationId) async =>
      _write('DELETE FROM drafts WHERE operation_id=?', [operationId]);

  @override
  Future<QueuedSubmission?> findOperation(String operationId) async => _find(
    'SELECT body FROM operations WHERE operation_id=?',
    [operationId],
    QueuedSubmission.fromJson,
  );
  @override
  Future<QueuedSubmission?> findCurrent(String clientId) async => _find(
    'SELECT body FROM operations WHERE client_id=? AND is_current=1',
    [clientId],
    QueuedSubmission.fromJson,
  );
  @override
  Future<List<QueuedSubmission>> readCurrentOperations(
    int limit, {
    QueuedSubmissionState? state,
    String? afterOperationId,
  }) async => _list(
    '''SELECT body FROM operations WHERE is_current=1 ${state == null ? '' : 'AND state=?'}
        ${afterOperationId == null ? '' : 'AND operation_id>?'} ORDER BY operation_id LIMIT ?''',
    [if (state != null) state.name, ?afterOperationId, limit],
    QueuedSubmission.fromJson,
  );

  @override
  Future<void> put(QueuedSubmission entry) async {
    if (_select('SELECT 1 FROM drafts WHERE operation_id=?', [
      entry.operationId,
    ]).isNotEmpty) {
      throw StateError('Operation still reserved by draft');
    }
    _write(
      '''INSERT INTO operations(operation_id,client_id,form_id,form_version,state,is_current,due_us,enqueued_us,body)
      VALUES (?,?,?,?,?,?,?,?,?) ON CONFLICT(operation_id) DO UPDATE SET client_id=excluded.client_id,
      form_id=excluded.form_id,form_version=excluded.form_version,state=excluded.state,is_current=excluded.is_current,
      due_us=excluded.due_us,enqueued_us=excluded.enqueued_us,body=excluded.body''',
      [
        entry.operationId,
        entry.clientId,
        entry.formId,
        entry.formVersion,
        entry.state.name,
        entry.isCurrent ? 1 : 0,
        _micros(entry.nextAttemptAt),
        _micros(entry.enqueuedAt),
        jsonEncode(entry.toJson()),
      ],
    );
    _write('DELETE FROM operation_attachments WHERE operation_id=?', [
      entry.operationId,
    ]);
    for (final id in entry.attachmentIds) {
      _write(
        'INSERT INTO operation_attachments(operation_id,attachment_id,retained) VALUES (?,?,?)',
        [entry.operationId, id, entry.payloadPurged ? 0 : 1],
      );
    }
  }

  @override
  Future<List<QueuedSubmission>> readReady(
    DateTime now,
    int limit,
  ) async => _list(
    '''SELECT o.body FROM operations o WHERE o.is_current=1 AND o.state='pending'
        AND o.due_us<=? AND ($_eligible) ORDER BY o.due_us,o.enqueued_us,o.operation_id LIMIT ?''',
    [_micros(now), limit],
    QueuedSubmission.fromJson,
  );

  @override
  Future<DateTime?> nextPendingAttemptAt() async => _date(
    _select(
      '''SELECT min(o.due_us) AS due FROM operations o
    WHERE o.is_current=1 AND o.state='pending' AND ($_eligible)''',
    ).single['due'],
  );

  @override
  Future<AttachmentRecord?> findAttachment(String attachmentId) async => _find(
    'SELECT body FROM attachments WHERE attachment_id=?',
    [attachmentId],
    AttachmentRecord.fromJson,
  );
  @override
  Future<void> putAttachment(AttachmentRecord record) async => _write(
    '''INSERT INTO attachments(attachment_id,client_id,state,due_us,body) VALUES (?,?,?,?,?)
      ON CONFLICT(attachment_id) DO UPDATE SET state=excluded.state,due_us=excluded.due_us,body=excluded.body''',
    [
      record.attachmentId,
      record.manifest.clientId,
      record.progress?.state.name ?? 'receiving',
      _micros(record.nextAttemptAt),
      jsonEncode(record.toJson()),
    ],
  );
  @override
  Future<void> insertAttachmentChunk(
    String attachmentId,
    int offset,
    Uint8List bytes,
  ) async => _write(
    'INSERT INTO attachment_chunks(attachment_id,offset_bytes,bytes) VALUES (?,?,?)',
    [attachmentId, offset, bytes],
  );
  @override
  Future<Uint8List?> readAttachmentChunk(
    String attachmentId,
    int offset,
  ) async {
    final rows = _select(
      'SELECT bytes FROM attachment_chunks WHERE attachment_id=? AND offset_bytes=?',
      [attachmentId, offset],
    );
    return rows.isEmpty
        ? null
        : Uint8List.fromList(rows.single['bytes'] as Uint8List);
  }

  @override
  Future<void> deleteAttachmentChunks(String attachmentId) async => _write(
    'DELETE FROM attachment_chunks WHERE attachment_id=?',
    [attachmentId],
  );
  @override
  Future<void> deleteAttachment(String attachmentId) async =>
      _write('DELETE FROM attachments WHERE attachment_id=?', [attachmentId]);
  @override
  Future<bool> hasAttachmentReference(
    String attachmentId, {
    bool retainedOnly = false,
  }) async =>
      _select(
        'SELECT EXISTS(SELECT 1 FROM draft_attachments WHERE attachment_id=?) OR EXISTS(SELECT 1 FROM operation_attachments WHERE attachment_id=? ${retainedOnly ? 'AND retained=1' : ''}) AS found',
        [attachmentId, attachmentId],
      ).single['found'] ==
      1;
  @override
  Future<bool> isAttachmentUploadEligible(String attachmentId) async => _select(
    'SELECT 1 FROM attachments a WHERE a.attachment_id=? AND $_attachmentEligible',
    [attachmentId],
  ).isNotEmpty;
  @override
  Future<List<AttachmentRecord>> readReadyAttachments(
    DateTime now,
    int limit,
  ) async => _list(
    'SELECT a.body FROM attachments a WHERE a.due_us<=? AND $_attachmentEligible ORDER BY a.due_us,a.attachment_id LIMIT ?',
    [_micros(now), limit],
    AttachmentRecord.fromJson,
  );
  @override
  Future<DateTime?> nextAttachmentAttemptAt() async => _date(
    _select(
      'SELECT min(a.due_us) AS due FROM attachments a WHERE a.due_us IS NOT NULL AND $_attachmentEligible',
    ).single['due'],
  );
  @override
  Future<List<AttachmentRecord>> readAttachments(
    String clientId,
    int limit, {
    String? afterAttachmentId,
  }) async => _list(
    'SELECT body FROM attachments WHERE client_id=? ${afterAttachmentId == null ? '' : 'AND attachment_id>?'} ORDER BY attachment_id LIMIT ?',
    [clientId, ?afterAttachmentId, limit],
    AttachmentRecord.fromJson,
  );
  @override
  Future<void> deleteUnsentOperation(String operationId) async {
    final entry = await findOperation(operationId);
    if (entry == null ||
        !entry.isCurrent ||
        entry.state != QueuedSubmissionState.pending ||
        entry.attempts != 0) {
      throw StateError('Operation may have reached server');
    }
    _write('DELETE FROM operations WHERE operation_id=?', [operationId]);
  }

  @override
  Future<CommandLedgerEntry?> findCommand(String commandId) async => _find(
    'SELECT body FROM commands WHERE command_id=?',
    [commandId],
    CommandLedgerEntry.fromJson,
  );
  @override
  Future<void> putCommand(CommandLedgerEntry entry) async => _write(
    '''INSERT INTO commands(command_id,state,pending_ack,body) VALUES (?,?,?,?)
        ON CONFLICT(command_id) DO UPDATE SET state=excluded.state,pending_ack=excluded.pending_ack,body=excluded.body''',
    [
      entry.commandId,
      entry.receipt.status.name,
      entry.pendingAcknowledgement ? 1 : 0,
      jsonEncode(entry.toJson()),
    ],
  );
  @override
  Future<List<CommandLedgerEntry>> readCommands(
    int limit, {
    String? afterCommandId,
    CommandReceiptStatus? status,
  }) async => _list(
    '''SELECT body FROM commands WHERE 1=1 ${afterCommandId == null ? '' : 'AND command_id>?'}
        ${status == null ? '' : 'AND state=?'} ORDER BY command_id LIMIT ?''',
    [?afterCommandId, if (status != null) status.name, limit],
    CommandLedgerEntry.fromJson,
  );
  @override
  Future<List<CommandLedgerEntry>> readPendingCommandReceipts(
    int limit,
  ) async => _list(
    'SELECT body FROM commands WHERE pending_ack=1 ORDER BY command_id LIMIT ?',
    [limit],
    CommandLedgerEntry.fromJson,
  );

  @override
  Future<SubmissionQueueStatus> readQueueStatus(DateTime now) async {
    final queue = _select(
      '''WITH pending AS (
      SELECT o.due_us, ($_eligible) AS eligible FROM operations o
      WHERE o.is_current=1 AND o.state='pending'
    ) SELECT
      (SELECT count(*) FROM operations WHERE is_current=1 AND state='accepted') AS accepted,
      (SELECT count(*) FROM operations WHERE is_current=1 AND state='failed') AS failed,
      count(CASE WHEN eligible AND due_us<=? THEN 1 END) AS ready,
      count(CASE WHEN eligible AND due_us>? THEN 1 END) AS retry,
      count(CASE WHEN NOT eligible THEN 1 END) AS blocked,
      min(CASE WHEN eligible THEN due_us END) AS next_attempt,
      min(CASE WHEN eligible AND due_us>? THEN due_us END) AS next_retry
      FROM pending''',
      [_micros(now), _micros(now), _micros(now)],
    ).single;
    final drafts = _select(
      'SELECT count(*) AS total, count(CASE WHEN has_review=1 THEN 1 END) AS review FROM drafts',
    ).single;
    final commands = _select(
      '''SELECT count(CASE WHEN pending_ack=1 THEN 1 END) AS pending,
      count(CASE WHEN state='deferred' THEN 1 END) AS deferred FROM commands''',
    ).single;
    final lastAccepted = _meta('last_accepted_at');
    return SubmissionQueueStatus(
      observedAt: now,
      draftCount: drafts['total'] as int,
      reviewDraftCount: drafts['review'] as int,
      pendingCommandAcknowledgementCount: commands['pending'] as int,
      deferredCommandCount: commands['deferred'] as int,
      readyCount: queue['ready'] as int,
      retryScheduledCount: queue['retry'] as int,
      blockedCount: queue['blocked'] as int,
      acceptedCount: queue['accepted'] as int,
      failedCount: queue['failed'] as int,
      nextAttemptAt: _date(queue['next_attempt']),
      nextRetryAt: _date(queue['next_retry']),
      lastAcceptedAt: lastAccepted == null
          ? null
          : DateTime.parse(lastAccepted),
    );
  }
}
