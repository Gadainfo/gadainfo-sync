# GadaInfo Sync

An open-source, JSON-first synchronization toolkit for reliable offline data collection. It is designed to download versioned JSON form definitions and reference datasets, deliver submissions with verified receipts, and receive explicit server commands for submission review, local retention and withdrawal of unexecuted requests. Developers will be able to use it with GadaInfo or an independently operated backend that implements the protocol.

**Status: early prerelease development.** The SDK is designed for independent applications that need reliable offline JSON data collection.

## See offline collection in action

The [independent Flutter example](examples/field_collection/README.md) connects to the included reference API. The screens below were captured from a tested workflow with fictional water point inspections, encrypted local storage, verified HTTP receipts and a server-issued correction.

| Capture offline | Wait to sync | Review a returned record | Verify the correction |
| --- | --- | --- | --- |
| <img src="docs/screenshots/01-offline-collection.png" width="205" alt="JSON-defined inspection form filled in offline mode"> | <img src="docs/screenshots/02-pending-sync.png" width="205" alt="One locally persisted record pending synchronization"> | <img src="docs/screenshots/04-review-request.png" width="205" alt="Returned record with a server-issued correction reason"> | <img src="docs/screenshots/05-correction-accepted.png" width="205" alt="Accepted correction with a verified revision-two receipt"> |

[Run the example](examples/field_collection/README.md) · [Explore the independent reference API](reference_server/README.md) · [See an initial accepted receipt](docs/screenshots/03-accepted-receipt.png)

## Protocol and roadmap

- [Development roadmap](docs/ROADMAP.md)
- [Draft JSON synchronization protocol](docs/PROTOCOL.md)
- [Offline form catalog and validation](docs/FORM_CATALOG.md)
- [Offline reference datasets](docs/REFERENCE_DATASETS.md)
- [Synchronization status and diagnostics](docs/SYNC_STATUS.md)
- [Server commands and local response retention](docs/SERVER_COMMANDS.md)
- [Encrypted native storage and Flutter integration](docs/ENCRYPTED_STORAGE.md)
- [Offline attachments and resumable transfers](docs/ATTACHMENTS.md)
- [Automatic synchronization and Flutter lifecycle](docs/SYNC_LIFECYCLE.md)
- [Native HTTP transport and endpoint contract](docs/HTTP_TRANSPORT.md)
- [GadaInfo authentication and installation adapter](packages/gada_sync_gadainfo/README.md)
- [Independent local reference server](reference_server/README.md)
- [Pure Dart core package](packages/gada_sync_core/README.md)
- [Changelog](CHANGELOG.md)

## Get involved

- Read the [contribution guide](CONTRIBUTING.md) and [project governance](GOVERNANCE.md).
- Explore the [open issues](https://github.com/Gadainfo/gadainfo-sync/issues), or ask a question in [Discussions](https://github.com/Gadainfo/gadainfo-sync/discussions).
- Review our [maintenance practices](docs/MAINTAINING.md), [code of conduct](CODE_OF_CONDUCT.md) and [security policy](SECURITY.md).

Licensed under [Apache-2.0](LICENSE).
