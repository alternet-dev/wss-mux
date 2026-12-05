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
`wss-mux-<tag>-aarch64-apple-darwin.tar.gz` and then its `.sha256` file. If the
upload or tap dispatch is interrupted, rerun the script. It reuses a
published tarball after checking the `SOURCE_COMMIT` file inside the archive
against the tag's commit. It uploads the checksum if missing and verifies an
existing checksum before triggering the tap update. If the tag moved or the
source commit record is missing, publish under a new tag. A checksum without
a tarball requires restoring the matching tarball before retrying.

The macOS uploader triggers the Linux tap workflow after uploading both
files. The Linux publisher also triggers it if the macOS files are already
present, so a Linux retry can finish a partial release. The tap workflow
checks that the published release has all three tarballs and checksums and
that the macOS archive records the current tag's commit. It renders the
formula using the default-branch commit that started the workflow. A
prerelease or maintenance release can update the formula on its first
publication. Once the tap has moved on, retrying a previously published tag
leaves the formula at its current release.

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
