# GadaInfo Sync

An open-source, JSON-first synchronization toolkit for reliable offline data collection. It is designed to download versioned JSON form definitions and reference datasets, deliver submissions with verified receipts, and receive explicit server commands for submission review, local retention and withdrawal of unexecuted requests. Developers will be able to use it with GadaInfo or an independently operated backend that implements the protocol.

**Status: early prerelease development.** The planned first consumer is the GadaInfo Flutter application, followed by specialized collection apps such as feedback kiosks.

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
