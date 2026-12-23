# Contributing

Thanks for taking the time to help. Bug reports, documentation fixes and pull requests are all
welcome.

## Before you start

- **Bugs:** open an issue with the starter, Spring Boot and broker versions and a minimal
  reproduction. A failing test is the best reproduction.
- **Features:** open an issue first so we can agree on the approach before you write code.
- **Security issues:** do not open a public issue. Follow [SECURITY.md](SECURITY.md).

## Branches

| Branch | Line | Accepts |
|---|---|---|
| `main` | 3.0.x, Spring Boot 4 | Everything |
| `2.x` | 2.0.x, Spring Boot 3 | Bug and security fixes only |

Open pull requests against `main`. A maintainer labels fixes that also belong in 2.0.x with
`backport-2.x` and cherry-picks them after the merge.

## Building

Requires JDK 17 or later. Docker is optional; without it the integration tests are skipped.

```bash
./mvnw verify                 # unit and integration tests (HiveMQ through Testcontainers)
./mvnw verify -DskipITs       # unit tests only
```

## Pull requests

- One concern per pull request, with tests that fail without the change.
- Commit messages and pull request titles follow
  [Conventional Commits](https://www.conventionalcommits.org/): `fix: ...`, `feat: ...`,
  `docs: ...`, `build: ...`, `chore: ...`. Mark breaking changes with `!`.
- Add an entry under `## [Unreleased]` in [CHANGELOG.md](CHANGELOG.md) for anything a user would
  notice, and update the README when behaviour or configuration changes.
- Match the surrounding code. Prefer clear names and small methods over comments.
- CI must be green on every supported JDK before a pull request is merged. Pull requests are
  squash-merged.

## Code of conduct

This project follows the [Code of Conduct](CODE_OF_CONDUCT.md). By taking part you agree to
uphold it.
