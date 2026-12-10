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
