# Releasing wss-mux

Pushing a `v*` release tag starts the Linux workflow. It publishes Linux
tarballs, their SHA-256 checksums, and multi-architecture container images.
The separate Homebrew job runs after the GitHub release is published.
It advances the shared formula only when a stable release is newer than the
version already in the tap.
Homebrew installs the prebuilt binary on Linux. On Apple Silicon Macs,
it uses Rust to build from the tagged source.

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
The job checks the current tap version each time it runs. It logs a skip
for tags outside `vMAJOR.MINOR.PATCH` and for versions at or below the
current formula. It also skips if `Formula/wss-mux.rb` is missing from the
tap. When the tag qualifies, the job uses that release's current Linux
checksums to render the formula.
