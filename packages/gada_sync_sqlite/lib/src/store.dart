part of '../gada_sync_sqlite.dart';

/// A key provider backed by the host's secure credential storage. The value is
/// an opaque SDK key record containing a random 256-bit key and provisioning
/// state. Store the complete string without logging or modifying it.
/// Calls are serialized by the database ownership lock for this scope.
abstract interface class SyncDatabaseKeyStore {
  Future<String?> read(String keyId);
  Future<void> write(String keyId, String key);
}

enum SqliteStoreFailure {
  encryptionUnavailable,
  ownershipUnavailable,
  keyUnavailable,
  invalidDatabase,
  unsupportedSchema,
  storageUnavailable,
  insufficientStorage,
}

/// Deliberately excludes the SQL statement, paths, keys and native exceptions.
final class SqliteStoreException implements Exception {
  final SqliteStoreFailure failure;
  const SqliteStoreException(this.failure);
  @override
  String toString() => 'Synchronization storage unavailable (${failure.name})';
}

String _scopeJson(SyncScope scope) => jsonEncode([
  scope.backendId,
  scope.organizationId,
  scope.principalId,
  scope.installationId,
]);

/// Stable opaque filename/key namespace for a collection scope. It conveys no
/// permissions. Keep the assigned directory stable for the lifetime of the app.
String syncStorageId(SyncScope scope) =>
    sha256.convert(utf8.encode(_scopeJson(scope))).toString();

final class _Serial {
  Future<void> _tail = Future.value();
  Future<T> run<T>(Future<T> Function() action) async {
    final previous = _tail;
    final release = Completer<void>();
    _tail = release.future;
    await previous;
    try {
      return await action();
    } finally {
      release.complete();
    }
  }
}

/// A single owned encrypted database for an authenticated collection scope.
/// Use one instance per scope. The ownership connection prevents a second
/// process/isolate opening the same store, including during key provisioning.
/// SQLite releases the ownership lock if the owning process terminates.
final class EncryptedSqliteStore implements SubmissionQueuePersistence {
  @override
  final SyncScope scope;
  final Database _database;
  final Database _ownership;
  final _transactions = _Serial();
  final _uploads = _Serial();
  final _changes = StreamController<void>.broadcast();
  bool _closing = false;
  bool _closed = false;
  bool _poisoned = false;
  Future<void>? _closeFuture;

  EncryptedSqliteStore._(this.scope, this._database, this._ownership);

  /// The consuming program must configure sqlite3's native hook to SQLCipher.
  /// Missing encryption, a lost key, an invalid scope or unsupported schema
  /// fails closed. A successful open never silently creates an unencrypted DB.
  static Future<EncryptedSqliteStore> open({
    required Directory directory,
    required SyncScope scope,
    required SyncDatabaseKeyStore keys,
  }) async {
    Database? owner;
    Database? database;
    var failure = SqliteStoreFailure.encryptionUnavailable;
    try {
      final probe = sqlite3.openInMemory();
      try {
        final version = probe.select('PRAGMA cipher_version');
        if (version.isEmpty ||
            !version.first.values.first.toString().startsWith('4.')) {
          throw const SqliteStoreException(
            SqliteStoreFailure.encryptionUnavailable,
          );
        }
      } finally {
        probe.close();
      }
      failure = SqliteStoreFailure.storageUnavailable;
      await directory.create(recursive: true);
      final root = await directory.resolveSymbolicLinks();
      final id = syncStorageId(scope);
      final path = p.join(root, '$id.sqlite');
      final keyId = 'gada_sync_v1_$id';
      // This separate, empty SQLite file carries no customer data. Keep the
      // exclusive transaction on it for the lifetime of the data connection.
      // In particular the data connection never holds a transaction over I/O.
      failure = SqliteStoreFailure.ownershipUnavailable;
      owner = sqlite3.open('$path.owner');
      owner.execute('PRAGMA busy_timeout=0');
      owner.execute('BEGIN EXCLUSIVE');
      failure = SqliteStoreFailure.keyUnavailable;
      var keyRecord = await keys.read(keyId);
      if (keyRecord == null) {
        if (await File(path).exists()) {
          throw const SqliteStoreException(SqliteStoreFailure.keyUnavailable);
        }
        final random = Random.secure();
        final key = List.generate(
          32,
          (_) => random.nextInt(256),
        ).map((byte) => byte.toRadixString(16).padLeft(2, '0')).join();
        keyRecord = 'v1:pending:$key';
        await keys.write(keyId, keyRecord);
        if (await keys.read(keyId) != keyRecord) {
          throw const SqliteStoreException(SqliteStoreFailure.keyUnavailable);
        }
      }
      final parsed = RegExp(
        r'^v1:(pending|ready):([0-9a-f]{64})$',
      ).firstMatch(keyRecord);
      if (parsed == null) {
        throw const SqliteStoreException(SqliteStoreFailure.keyUnavailable);
      }
      final key = parsed.group(2)!;
      final initialized = parsed.group(1) == 'ready';
      failure = SqliteStoreFailure.invalidDatabase;
      if (initialized && !await File(path).exists()) {
        throw const SqliteStoreException(SqliteStoreFailure.invalidDatabase);
      }
      database = sqlite3.open(path);
      // SQLCipher raw 256-bit key; only validated hexadecimal is interpolated.
      database.execute('PRAGMA key = "x\'$key\'"');
      database.execute('PRAGMA cipher_memory_security=ON');
      database.select(
        'SELECT count(*) FROM sqlite_master',
      ); // Validate key first.
      database.execute('PRAGMA foreign_keys=ON');
      database.execute('PRAGMA journal_mode=DELETE');
      database.execute('PRAGMA synchronous=FULL');
      database.execute('PRAGMA secure_delete=ON');
      database.execute('PRAGMA temp_store=MEMORY');
      database.execute('BEGIN IMMEDIATE');
      try {
        final version =
            database.select('PRAGMA user_version').single.values.single as int;
        if (version == 0) {
          final tables = database.select(
            "SELECT name FROM sqlite_master WHERE type='table'",
          );
          if (initialized || tables.isNotEmpty) {
            throw const SqliteStoreException(
              SqliteStoreFailure.invalidDatabase,
            );
          }
          // An interrupted first creation can leave an empty file. Its stored
          // key is reused and the complete initial schema commits atomically.
          for (final statement in _createSchema) {
            database.execute(statement);
          }
          database.execute('INSERT INTO metadata(name,value) VALUES (?,?)', [
            'scope',
            _scopeJson(scope),
          ]);
        } else if (version != 1 && version != _schemaVersion) {
          throw const SqliteStoreException(
            SqliteStoreFailure.unsupportedSchema,
          );
        }
        final storedScope = database.select(
          "SELECT value FROM metadata WHERE name='scope'",
        );
        if (storedScope.length != 1 ||
            storedScope.single['value'] != _scopeJson(scope)) {
          throw const SqliteStoreException(SqliteStoreFailure.invalidDatabase);
        }
        if (version < 2) {
          for (final statement in _attachmentSchema) {
            database.execute(statement);
          }
          database.execute('PRAGMA user_version=$_schemaVersion');
        }
        database.execute('COMMIT');
      } catch (_) {
        database.execute('ROLLBACK');
        rethrow;
      }
      // Refuse an unexpected plaintext header even if a native build claims to
      // support SQLCipher. This also protects a fresh database from fallback.
      final file = File(path);
      final header = await file.open();
      try {
        final bytes = await header.read(16);
        if (bytes.length != 16 ||
            latin1.decode(bytes) == 'SQLite format 3\u0000') {
          throw const SqliteStoreException(
            SqliteStoreFailure.encryptionUnavailable,
          );
        }
      } finally {
        await header.close();
      }
      if (!initialized) {
        failure = SqliteStoreFailure.keyUnavailable;
        final ready = 'v1:ready:$key';
        await keys.write(keyId, ready);
        if (await keys.read(keyId) != ready) {
          throw const SqliteStoreException(SqliteStoreFailure.keyUnavailable);
        }
      }
      return EncryptedSqliteStore._(scope, database, owner);
    } catch (error) {
      try {
        database?.close();
      } finally {
        owner?.close();
      }
      if (error is SqliteStoreException) rethrow;
      if (error is SqliteException &&
          error.resultCode == SqlError.SQLITE_FULL) {
        throw const SqliteStoreException(
          SqliteStoreFailure.insufficientStorage,
        );
      }
      if (error is FileSystemException && error.osError?.errorCode == 28) {
        throw const SqliteStoreException(
          SqliteStoreFailure.insufficientStorage,
        );
      }
      throw SqliteStoreException(failure);
    }
  }

  @override
  Stream<void> get changes => _changes.stream;

  @override
  Future<T> transaction<T>(
    Future<T> Function(SubmissionQueueTransaction) action,
  ) {
    if (_closing) return Future.error(StateError('Storage is closing'));
    return _transaction(action);
  }

  Future<T> _transaction<T>(
    Future<T> Function(SubmissionQueueTransaction) action, {
    bool Function()? valid,
  }) => _transactions.run(() async {
    if (_closed || (valid != null && !valid())) {
      throw StateError('Storage session is closed');
    }
    if (_poisoned) {
      throw const SqliteStoreException(SqliteStoreFailure.storageUnavailable);
    }
    final tx = _SqliteTransaction(_database);
    var committing = false;
    try {
      _database.execute('BEGIN IMMEDIATE');
      final result = await action(tx);
      if (valid != null && !valid()) {
        throw StateError('Storage session is closed');
      }
      committing = true;
      _database.execute('COMMIT');
      if (tx.dirty) _changes.add(null);
      return result;
    } catch (error) {
      if (!_database.autocommit) {
        try {
          _database.execute('ROLLBACK');
        } on SqliteException {
          // Never reuse a connection if rollback cannot be confirmed.
          _poisoned = !_database.autocommit;
        }
      } else if (committing && tx.dirty) {
        // An I/O failure after the commit boundary can be ambiguous. Refresh
        // observers so they reread the authoritative durable state.
        _changes.add(null);
      }
      if (error is SqliteException) {
        throw SqliteStoreException(
          error.resultCode == SqlError.SQLITE_FULL
              ? SqliteStoreFailure.insufficientStorage
              : SqliteStoreFailure.storageUnavailable,
        );
      }
      rethrow;
    } finally {
      tx.active = false;
    }
  });

  @override
  Future<T> withUploadLock<T>(
    Future<T> Function(SubmissionQueuePersistence) action,
  ) {
    if (_closing) return Future.error(StateError('Storage is closing'));
    return _uploads.run(() async {
      if (_closing) throw StateError('Storage is closing');
      final session = _UploadStore(this);
      try {
        return await action(session);
      } finally {
        session.active = false;
      }
    });
  }

  /// Prevent new work, wait for the active upload and local transactions, then
  /// release both connections. Callers should stop their coordinators first.
  Future<void> close() => _closeFuture ??= _close();

  Future<void> _close() async {
    _closing = true;
    await _uploads.run(
      () => _transactions.run(() async {
        _closed = true;
        try {
          _database.close();
        } finally {
          _ownership.close();
          unawaited(_changes.close());
        }
      }),
    );
  }
}

final class _UploadStore implements SubmissionQueuePersistence {
  final EncryptedSqliteStore store;
  bool active = true;
  _UploadStore(this.store);
  @override
  SyncScope get scope => store.scope;
  @override
  Stream<void> get changes => store.changes;
  @override
  Future<T> transaction<T>(
    Future<T> Function(SubmissionQueueTransaction) action,
  ) => store._transaction(action, valid: () => active);
  @override
  Future<T> withUploadLock<T>(
    Future<T> Function(SubmissionQueuePersistence) action,
  ) => Future.error(StateError('Nested upload sessions are unsupported'));
}
