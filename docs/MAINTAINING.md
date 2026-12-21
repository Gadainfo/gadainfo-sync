# Maintaining a healthy open-source project

The SDK will grow through a welcoming contributor experience, dependable releases and transparent maintenance. These practices are drawn from established guidance and are intended to be proportionate to the project's early stage.

| Area | Practice |
| --- | --- |
| Onboarding | Provide runnable examples, a clear quickstart, a style guide and documented tests. Keep suitable starting issues labeled and well-scoped. |
| Community | Acknowledge questions, issues and contributions. Explain decisions constructively and maintain a private channel for conduct and security reports. |
| Governance | Use public design discussions for substantial decisions. Document maintainer responsibilities, decision-making and succession. |
| Review | Require pull requests and verified checks for `main`. Add independent approval when the maintainer team can support it. |
| Security | Minimize dependencies and CI permissions, use pinned official actions, scan for leaked credentials, enable dependency alerts and private vulnerability reporting. |
| Releases | Version packages and protocol deliberately, maintain a changelog, document supported releases, deprecations and migrations. Publish release artifacts only after review and testing. |
| Sustainability | Build a maintainer team, acknowledge contributors, and seek funding for the open-source work and its maintenance. |

## Maintenance rhythm

- Weekly, review unanswered issues and open PRs, triage bugs, identify approachable contributions, and inspect CI/security alerts. Aim for a first maintainer response within seven days rather than a promise of a complete fix.
- Monthly, review the median time to first human response, open-to-closed PR trends, contributor concentration and release cadence. Use trends to improve the contributor experience and distribute work. Early low volumes are expected, so look at context and avoid ranking individual contributors.
- Before each release, verify conformance, regression coverage, documentation, dependency changes and migration notes. Create the tag and publish a clear changelog entry only after review.
- At major milestones, revisit contributor feedback, governance, stability and security criteria. Work toward an OpenSSF Best Practices badge and document evidence rather than claiming certification prematurely. Add a second trusted maintainer/organization owner when available.

## Release verification

Prerelease artifacts may be used for development and evaluation with documented limitations. Before a stable release, publish SDK installation guidance, supported API and protocol versions, known limitations, and tests for the real offline capture-to-sync journey. Establish the organization-controlled package publisher and release authorization; protect package publishing credentials using provider-supported trusted publishing when available.

## References

- [Open Source Guides — Building Welcoming Communities](https://opensource.guide/building-community/)
- [Open Source Guides — Best Practices for Maintainers](https://opensource.guide/best-practices/)
- [GitHub — About community profiles](https://docs.github.com/en/communities/setting-up-your-project-for-healthy-contributions/about-community-profiles-for-public-repositories)
- [CHAOSS — Starter Project Health](https://www.chaoss.community/kb/metrics-model-starter-project-health/)
- [OpenSSF — Concise Guide for Developing More Secure Software](https://best.openssf.org/Concise-Guide-for-Developing-More-Secure-Software.html)
- [OpenSSF — Best Practices Badge](https://openssf.org/projects/best-practices-badge/)
- [GitHub Actions — Secure use reference](https://docs.github.com/en/actions/reference/security/secure-use)
