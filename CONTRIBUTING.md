# Contributing to GadaInfo Sync

Contributions of all kinds are welcome. You can help improve documentation, examples, translations, test coverage, error handling, protocol interoperability or platform integrations. Check the [open issues](https://github.com/Gadainfo/gadainfo-sync/issues) for tasks, including `good first issue` and `help wanted` labels. Ask questions in [Discussions](https://github.com/Gadainfo/gadainfo-sync/discussions).

## Development workflow

1. Discuss substantial protocol or public API changes in an issue before implementation.
2. Fork the repository and create a focused branch from `main`. Maintainers may create branches directly.
3. Make your change with fictional data and update relevant documentation and fixtures. Never include credentials, customer data or production configuration. Keep documentation, issues, pull requests and examples focused on the public SDK, protocol and reproducible integrations. Confidential application plans, unreleased product details and private operational information belong outside the public project.
4. Run the applicable checks below and open a pull request with the behavior, compatibility impact and verification evidence.
5. Respond to review feedback. Maintainers merge through the protected branch after required checks pass.

## Local checks

A stable Dart SDK and Python 3.12 or compatible are required for the core and independent protocol checks. Once the protocol package is available, from the repository root:

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r tools/requirements.txt
python tools/check_protocol.py
cd packages/gada_sync_core
dart pub get
dart format --output=none --set-exit-if-changed .
dart analyze --fatal-infos
dart test
cd ../gada_sync_gadainfo
dart pub get
dart analyze --fatal-infos
dart test
```

The public protocol and fixtures are shared across language implementations. When changing the wire format, update the JSON Schema, fixture coverage, protocol documentation and affected SDK tests together.

## Review expectations

We aim to acknowledge new contributions within seven days when capacity permits. This is a maintenance target, not a support SLA. If feedback has been delayed, a polite follow-up in the thread is welcome. We aim to explain decisions, help first-time contributors get started and give credit for work. Automated inactivity alone is not a reason to close an issue or pull request.

By contributing, you agree to license your contribution under this project's Apache-2.0 license and confirm that you have the right to submit it. Respect the [code of conduct](CODE_OF_CONDUCT.md). Report security issues via [SECURITY.md](SECURITY.md).
