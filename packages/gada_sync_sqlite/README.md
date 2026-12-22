# gada_sync_sqlite

Native encrypted SQLite persistence for `gada_sync_core`. Supply an authenticated `SyncScope`, an application-private directory and a secure `SyncDatabaseKeyStore`. Configure the application's `sqlite3` build hook to use `source: sqlcipher`. Open fails if the encrypted native library, credential or database cannot be verified. See the [storage integration guide](../../docs/ENCRYPTED_STORAGE.md) for configuration and recovery semantics. This package is prerelease and native-only.
