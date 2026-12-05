# Releasing wss-mux

Pushing a `v*` release tag starts the Linux workflow. It publishes the Linux
tarballs and container images independently of the Apple Silicon build. The
maintainer attaches the macOS tarball and checksum to the same GitHub release
from a Mac.

## Attach the Apple Silicon binary

Install the Xcode command line tools, Rust, and the GitHub CLI on the Mac.
Authenticate `gh` with an account that can upload release assets to
`alternet-dev/wss-mux`.

After pushing the tag and once its GitHub release is published, run this from
the checkout. Substitute the tag you are releasing.

```sh
tag=v1.2.3
git fetch origin tag "$tag"
git switch --detach "refs/tags/$tag"
rustup target add aarch64-apple-darwin
scripts/release/upload-macos.sh "$tag"
```

The script requires a clean worktree at the tag's commit and checks the tag
against GitHub before building. It uploads
`wss-mux-<tag>-aarch64-apple-darwin.tar.gz` and its `.sha256` file, then triggers
the Linux workflow that updates the Homebrew tap. If the upload is interrupted,
rerun the script to replace the two macOS assets and trigger the tap update.

## Verify a fresh download

Download both files into an empty directory and verify them together.

```sh
tag=v1.2.3
archive="wss-mux-$tag-aarch64-apple-darwin.tar.gz"
download_dir=$(mktemp -d)
gh release download "$tag" --repo alternet-dev/wss-mux \
  --dir "$download_dir" --pattern "$archive" --pattern "$archive.sha256"
(cd "$download_dir" && shasum -a 256 -c "$archive.sha256")
```
