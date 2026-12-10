# Releasing wss-mux

Pushing a `v*` release tag starts the Linux workflow. It publishes Linux
tarballs, their SHA-256 checksums, and multi-architecture container images.
The separate Homebrew job runs after the GitHub release is published.
It advances the shared formula only when a stable release is newer than the
version already in the tap.
Homebrew installs the prebuilt binary on Linux. On Apple Silicon Macs,
it uses Rust to build from the tagged source.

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

The version check logs a skip for non-stable tags and tags at or below the
current version. When `Formula/wss-mux.rb` is absent, the job treats the
stable tag as a first publish.

The job reads the tag from generated URL declarations. It stops before
requesting tap write access if the formula path or directory is a symlink,
the formula has invalid Ruby syntax or an unrecognized statement, or the
release URLs are missing or disagree on the tag. The job uses the checker
and renderer from the release workflow's commit. The rendered formula must
pin the macOS source to that commit and declare an archive for each platform
in `scripts/release/homebrew-linux-targets.txt`. Every URL must specify the
requested tag.
[Source and Linux archive URL templates](https://github.com/alternet-dev/wss-mux/blob/d47c63c2709a6625971a288651123fbeef8f4470/scripts/release/render-homebrew-formula.sh#L45-L59).
[Legacy macOS archive URL template](https://github.com/alternet-dev/wss-mux/blob/726aeacb09810fa94a820b156c1a7e55c49210d7/scripts/release/render-homebrew-formula.sh#L38-L54).
