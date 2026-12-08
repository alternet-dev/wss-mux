# Releasing wss-mux

Pushing a `v*` release tag starts the Linux workflow. It publishes Linux
tarballs, their SHA-256 checksums, and multi-architecture container images.
The separate Homebrew job runs after the GitHub release is published.
The formula installs the prebuilt binary on Linux and builds from the
tagged source on macOS.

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

The binary is at `target/release/wss-mux`. Cargo builds for the Mac's native
architecture.

## Retry a Homebrew update

Rerun the `homebrew-tap` job if the formula update fails after publication.
When the tap points to a release published later, it keeps that formula.
Rerunning the tap job for the current release can pick up corrected Linux
checksums.
