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
branch. Do not rerun a Homebrew job from before the version check was added:
it can overwrite a newer formula or recreate a removed one. Wait for the
next qualifying stable release instead.

The version check logs a skip for non-stable tags and tags at or below the
current version. A stable tag can publish the first formula when
`Formula/wss-mux.rb` is missing and the tap's default branch has no history
for that path. If the path was removed or moved, the job logs a skip and
leaves it absent.

For an existing formula, the job reads the tag from the URL declarations
emitted by the formula renderer. Descriptions and reads of the installed
version in formula tests have no effect on the comparison. The job fails
before writing if it finds no release URLs, a recognized URL declaration
uses a different format, or the URLs disagree on the tag. The version
override check covers `version` calls with arguments, method definitions
using `def version`, and receiver-qualified assignments such as
`self.version = "1.2.3"`. The check expects a generated formula. When the
tag qualifies, the job uses the renderer from the release workflow's
commit and the release's Linux checksums.
