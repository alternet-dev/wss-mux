# Releasing wss-mux

## Cut a release

Bump the version on a trunk commit. The release workflow tags and publishes
it; you do not push a tag. Set the same version in `Cargo.toml`,
`clients/rust/Cargo.toml`, and `clients/typescript/package.json`, then merge
the change to `trunk`. A push to `trunk` that changes one of those files
starts one workflow run, which:

1. Reads the version from each file. If they differ, the run fails and lists
   each file and value.
2. Stops without releasing when the tag `v<version>` already exists. Later
   trunk pushes for a released version do nothing.
3. Requires the commit to be the tip of `trunk`, creates the `v<version>` tag on
   it with the workflow token, and builds and publishes from that commit.

A hand-pushed tag does not start the trunk release workflow. This trigger
applies to the workflow revision on `trunk`. A tag push runs the workflow stored
at the tagged commit, so a branch that predates this change still carries a copy
that publishes from a tag. The `Release guard` workflow on `trunk` requests
cancellation when GitHub queues a `Release` run or starts an attempt, including
a rerun, for anything other than a push to `trunk`. GitHub queues the guard
independently and guarantees no start time. A release job can publish before
the guard gets a runner. If the guard reports a failure, check the corresponding
attempt in the Actions tab and review any artifacts or packages it published.

Preventing new runs from hand-pushed version tags requires an active `v*`
tag ruleset with **Restrict creations** and **Restrict updates**. The repository
administrator needs to confirm that the built-in workflow token can be the sole
bypass. A tag ruleset governs changes to tags. Existing runs can still be
retried with their original workflow, so preventing publication from those
attempts requires a control outside the workflow.

The tag, the npm package version, the crate version, and the image tag all
come from the planned version.

The run publishes Linux tarballs, their SHA-256 checksums, the npm package, the
crate, and multi-architecture container images. The npm package uses the
`next` dist-tag for prereleases and `latest` otherwise. The image gets the
`latest` tag only when its version is the newest stable release on `trunk`, so
a release candidate or an older maintenance release does not move it.
The separate Homebrew job runs after the GitHub release is published.
It advances the shared formula only when a stable release is newer than the
version already in the tap.
Homebrew installs the prebuilt binary on Linux. On Apple Silicon Macs,
it uses Rust to build from the tagged source.

Every pull request runs a `release-dry-run` check. It reports the version, the
tag, and the release decision for the merge commit without creating a tag or
publishing anything, and it fails when the three versions differ.

## Retry a failed release

Re-run the failed run from the Actions tab instead of pushing another commit.
Before pushing the tag, the tag job stores a GitHub Actions artifact that names
the exact tag object. A retry can resume publishing while that artifact exists
in the original run and the tag still points to its commit. The artifact
requests 30 days of retention, subject to the repository's retention limit.
The GitHub release step uploads only missing assets and fails if a published
asset differs from the new build. The image manifest job skips an identical
version tag and fails if the published version manifest differs. It updates
`latest` only for the newest stable release when `latest` still needs the
planned manifest.

If trunk moved past the version commit before the plan job ran, the run fails
because that commit is not the tip. Change a version file on the current tip
of `trunk` to release it.

## Verify a Linux download

Download the tarball and its matching `.sha256` file into the same directory.
From that directory, run the following command with the checksum filename
for your release tag and architecture.

```sh
shasum -a 256 -c wss-mux-v1.2.3-x86_64-unknown-linux-gnu.tar.gz.sha256
```

## Build from source on macOS

Install the [Rust toolchain](https://rustup.rs/) and the Xcode command line
tools (`xcode-select --install`). In a checkout of this repository, replace
`v1.2.3` with the release tag you want to build.

```sh
tag=v1.2.3
git fetch origin tag "$tag"
git switch --detach "refs/tags/$tag"
cargo build --locked --release --bin wss-mux
```

Cargo builds for your Mac's native architecture. Verify the binary with
the example streams manifest from the checkout.

```sh
./target/release/wss-mux validate-manifest tests/e2e/manifest.yaml
```

## Retry a Homebrew update

If the formula update fails after publication, rerun the `homebrew-tap` job
only if the original run includes the **Check formula version** step. GitHub
Actions reruns use the original workflow revision, not the current default
branch. A Homebrew job from before the version check was added can
overwrite a newer formula. Use the next qualifying stable release.

The version check logs a skip for non-stable tags, tags at or below the
current version, and a missing `Formula` directory. When the directory
exists and `Formula/wss-mux.rb` is absent, the job treats a stable tag as
a first publish.

The job reads the installed tag from the formula's release URL calls. It
requires the macOS source URL and both Linux archive URLs to use the same tag.
It also accepts the two macOS archive URL calls used by the previous renderer.
It does not check which platform block a URL is in, so it does not prove that
the installed formula works on each platform.

The check ignores whitespace around release URL calls and accepts version reads
such as `self.version.to_s` in formula tests. It skips URL-shaped text in
comments and strings. Symlinked formula paths, version overrides, missing URLs,
and unexpected URL formats stop the job before it requests tap write access.
