# Project governance

GadaInfo Sync is an open-source toolkit for offline data collection, maintained initially by the GadaInfo organization. The SDK and protocol are intended to work with independently operated backends. The project uses Apache-2.0 licensing.

## Participation and decision-making

Everyone may propose improvements, report problems, help review changes, test examples or contribute documentation. Routine decisions happen in public issues, discussions and pull requests. Use a linked design issue for substantial protocol changes, public API changes or decisions affecting interoperability. Explain tradeoffs, invite feedback and record the resolution in the issue or protocol documentation.

Maintainers coordinate releases, review contributions, triage issues, and protect compatibility and the community. They seek consensus on substantive changes. If consensus cannot be reached after reasonable discussion, the responsible maintainer records a decision and rationale publicly. The GadaInfo organization owner resolves escalated decisions while the project is small. Sensitive security and conduct reports are handled privately, with public summaries where appropriate.

Contributors who demonstrate sustained, constructive work may be invited to maintain the parts of the project they know well. This includes documentation, testing and community support. Maintainer invitations and changes in responsibility should be communicated openly. As the project grows, establish a second independent maintainer and document further delegation and review responsibilities.

## Review and compatibility

Work enters `main` through pull requests after the initial repository setup. Automated formatting, static analysis, protocol conformance and tests must pass. Maintainers review changes where capacity allows, with particular attention to data retention, authentication, compatibility and state consistency. The initial repository permits a sole maintainer to merge an eligible PR. Enable mandatory independent approval when at least two active maintainers can reliably review each other's work.

Use semantic versioning for packages and a separately versioned interoperable protocol. Incompatible protocol changes require a documented proposal and migration path. During prerelease development, communicate changes clearly. Once stability is declared, publish deprecations and compatibility guidance before removing supported APIs.

## Contact

Use GitHub issues for defects and actionable improvements, and Discussions for questions and early designs. Use [SECURITY.md](SECURITY.md) for vulnerabilities and [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md) for conduct concerns.
