# Releasing wss-mux

Pushing a `v*` release tag starts the Linux workflow. It publishes Linux
tarballs, their SHA-256 checksums, and multi-architecture container images.
The separate Homebrew job runs after the GitHub release is published.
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

Rerun the `homebrew-tap` job if the formula update fails after publication.
The job renders the workflow's tag using the Linux checksums currently on
that release.
