# gada_sync_flutter

Flutter integration for the GadaInfo offline SDK. Provides a scoped encrypted store with a separate platform secure-storage namespace.

```dart
final store = await openFlutterSyncStore(scope: authenticatedScope);
final outbox = PersistentSubmissionOutbox(persistence: store);
```

Configure the SQLCipher hook and platform backup settings as described in the [encrypted storage guide](../../docs/ENCRYPTED_STORAGE.md). Attach scoped transports and stop coordinators before closing the store. Mobile hardware and the existing app's migration remain release milestones.
