# Releasing

Pushing a `v*.*.*` tag is the only way to publish: the
[publish workflow](.github/workflows/maven-publish.yml) has no other trigger, and it stops before
uploading anything if the tag and the POM version disagree.

## Checklist

1. `pom.xml` — set `<version>` to the release version (no `-SNAPSHOT`).
2. `pom.xml` — set `<project.build.outputTimestamp>` to the release date; a stale value makes that
   version's build non-reproducible.
3. `CHANGELOG.md` — replace `Unreleased` with the release date and check the link at the bottom
   points at the new tag.
4. `README.md` — bump the version in the dependency snippets.
5. Verify the release artifacts build locally:
   ```bash
   ./mvnw -B -P release verify -Dgpg.skip=true -Dmqtt.it.required=true
   ```
6. Commit, then tag and push:
   ```bash
   git tag -a v2.0.0 -m "v2.0.0"
   git push origin main --follow-tags
   ```
7. The workflow verifies the version, deploys to Central, waits until Central has published the
   release and then opens the GitHub release. Nothing needs approving in the Central Portal. The
   new version can take a little longer to show up in
   [search](https://central.sonatype.com/artifact/io.github.enesdurmus/mqtt-spring-boot-starter).

## If a release fails

First look at the deployment in the [Central Portal](https://central.sonatype.com/publishing/deployments).
If it is still publishing, do not run the workflow again: wait for the version to appear on Central,
then create the GitHub release by hand.

If the deployment failed or was never uploaded, re-run the failed run from the Actions tab. If the fix needs a code change, delete the tag locally
and remotely (`git tag -d v2.0.0 && git push --delete origin v2.0.0`), fix, and tag again — but
only if nothing reached Central. Published versions are immutable there, so after a successful
upload the fix is a new version.

## Required secrets

| Secret | Purpose |
|---|---|
| `CENTRAL_TOKEN_USERNAME` / `CENTRAL_TOKEN_PASSWORD` | Central Portal user token |
| `GPG_SIGNING_KEY` | ASCII-armoured private key used to sign the artifacts |
| `GPG_PASSPHRASE` | Passphrase for that key |

## After the release

Open the next development version in `pom.xml` (e.g. `3.1.0-SNAPSHOT` on `main`, `2.0.2-SNAPSHOT`
on `2.x`) and add a fresh `Unreleased` section to `CHANGELOG.md`.

## Branches and backports

| Branch | Line | Spring Boot | Receives |
|---|---|---|---|
| `main` | 3.x | 4.x | Everything: features, fixes, breaking changes in major versions |
| `2.x` | 2.0.x | 3.x | Bug and security fixes only — no new features, no API changes |

- Fixes land on `main` first, through a pull request.
- A fix that also applies to 2.x gets the `backport-2.x` label. Once it is merged, cherry-pick it
  onto a branch cut from `2.x` and open a second pull request against `2.x`:
  ```bash
  git switch -c backport/<pr-number> origin/2.x
  git cherry-pick -x <merge-commit>
  ```
  `-x` records the original commit, so the history shows where each backport came from.
- If a fix needs a breaking change on `main`, the 2.x backport must stay compatible: put the new
  behaviour behind a property that defaults to the old one.
- 2.x releases are tagged from the `2.x` branch (`v2.0.1`, …). The publish workflow and its
  tag/POM version check are the same.
- Supported lines are listed in [SECURITY.md](SECURITY.md). When 2.x reaches end of life, update
  that table and the compatibility table in the README.
