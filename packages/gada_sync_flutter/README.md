# gada_sync_flutter

Flutter integration for the GadaInfo offline SDK. Provides a scoped encrypted store with a separate platform secure-storage namespace.

```dart
final store = await openFlutterSyncStore(scope: authenticatedScope);
final outbox = PersistentSubmissionOutbox(persistence: store);
```

Configure the SQLCipher hook and platform backup settings as described in the [encrypted storage guide](../../docs/ENCRYPTED_STORAGE.md). Attach scoped transports using the [automatic synchronization and lifecycle guide](../../docs/SYNC_LIFECYCLE.md), which also describes the one-pass background worker and host OS job registration. Stop coordinators before closing the store. Use the [attachment import and resumable transfer guide](../../docs/ATTACHMENTS.md) to collect file content through local byte streams. Mobile hardware verification and SDK upgrade compatibility remain release milestones.
