//! Tests for server manifest loading and the `validate-manifest` subcommand.

use std::fs;
use std::process::Command;
use std::sync::Arc;

use wss_mux::manifest::{Manifest, ManifestError};

use crate::common::test_state_with_manifest;

fn binary() -> Command {
    // `env!` is resolved by Cargo at compile time and points at the
    // built `wss-mux` binary for the current test profile.
    Command::new(env!("CARGO_BIN_EXE_wss-mux"))
}

const VALID_MANIFEST: &str = r#"
version: 1
streams:
  - stream: chat_messages
    subscribe: [role:member]
  - stream: presence
    subscribe: ["*"]
"#;

const INVALID_MANIFEST_NOT_YAML: &str = "this: is: not [valid yaml\n";

const MANIFEST_WITH_UNKNOWN_STREAM_KEY: &str = r#"
version: 1
streams:
  - stream: chat_messages
    subscribe: [role:member]
    max_payload_byte: 4096
"#;

fn capture_manifest_warnings<T>(tmp: &TempDir, load: impl FnOnce() -> T) -> (T, String) {
    let log_path = tmp.path().join("manifest.log");
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_max_level(tracing::Level::WARN)
        .with_writer(fs::File::create(&log_path).unwrap())
        .finish();
    let result = tracing::subscriber::with_default(subscriber, load);
    (result, fs::read_to_string(log_path).unwrap())
}

#[test]
fn server_load_warns_once_per_unknown_v1_key() {
    let tmp = tempdir();
    let path = tmp.path().join("streams.yaml");
    fs::write(
        &path,
        r#"
version: 1
generated_by: stream-catalog
streams:
  - max_payload_byte: 4096
    stream: chat_messages
    subscribe: [role:member]
    catalog_metadata: {team: chat}
  - stream: presence
    subscribe: ["*"]
    max_payload_byte: 1024
"#,
    )
    .unwrap();

    let (result, logs) = capture_manifest_warnings(&tmp, || Manifest::load_for_server(&path));
    let manifest = result.expect("server to load a v1 manifest with unknown keys");
    assert_eq!(manifest.streams.len(), 2);
    assert_eq!(manifest.streams[0].max_payload_bytes, None);

    assert_eq!(logs.lines().count(), 4, "logs: {logs}");
    assert_eq!(logs.matches("WARN").count(), 4, "logs: {logs}");
    for (key, stream) in [
        ("generated_by", None),
        ("max_payload_byte", Some("chat_messages")),
        ("catalog_metadata", Some("chat_messages")),
        ("max_payload_byte", Some("presence")),
    ] {
        assert_eq!(
            logs.lines()
                .filter(|line| line.contains(key) && stream.map_or(true, |s| line.contains(s)))
                .count(),
            1,
            "warning for {key} in {stream:?}, logs: {logs}"
        );
    }
}

#[test]
fn server_reload_warns_about_unknown_key_when_validation_fails() {
    let tmp = tempdir();
    let path = tmp.path().join("streams.yaml");
    fs::write(
        &path,
        r#"
version: 1
streams:
  - stream: presence
    subscribe: []
    max_payload_byte: 4096
"#,
    )
    .unwrap();

    let state = test_state_with_manifest();
    let previous = state.manifest().unwrap();
    let (result, logs) = capture_manifest_warnings(&tmp, || state.reload_manifest(&path));

    assert!(matches!(result, Err(ManifestError::EmptySubscribe(stream)) if stream == "presence"));
    assert!(Arc::ptr_eq(&state.manifest().unwrap(), &previous));
    assert_eq!(logs.lines().count(), 1, "logs: {logs}");
    assert!(logs.contains("WARN"), "logs: {logs}");
    assert!(logs.contains("max_payload_byte"), "logs: {logs}");
    assert!(logs.contains("presence"), "logs: {logs}");
}

#[test]
fn validate_manifest_with_ok_yaml_exits_0_and_prints_summary() {
    let tmp = tempdir();
    let path = tmp.path().join("ok.yaml");
    fs::write(&path, VALID_MANIFEST).unwrap();

    let out = binary()
        .args(["validate-manifest", path.to_str().unwrap()])
        .output()
        .expect("spawn");
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);

    assert!(
        out.status.success(),
        "expected exit 0, got {:?}\nstdout: {stdout}\nstderr: {stderr}",
        out.status.code()
    );
    assert!(
        stdout.contains("2 streams"),
        "expected stream count in stdout, got: {stdout}"
    );
    assert!(
        stdout.contains("chat_messages") && stdout.contains("presence"),
        "expected stream names in stdout, got: {stdout}"
    );
}

#[test]
fn manifest_load_rejects_unknown_stream_key() {
    let tmp = tempdir();
    let path = tmp.path().join("streams.yaml");
    fs::write(&path, MANIFEST_WITH_UNKNOWN_STREAM_KEY).unwrap();

    let err = Manifest::load(&path).expect_err("Manifest::load should reject unknown keys");
    assert!(matches!(err, ManifestError::Parse { .. }), "{err}");
    assert!(err.to_string().contains("`max_payload_byte`"), "{err}");
}

#[test]
fn validate_manifest_rejects_unknown_stream_key() {
    let tmp = tempdir();
    let path = tmp.path().join("streams.yaml");
    fs::write(&path, MANIFEST_WITH_UNKNOWN_STREAM_KEY).unwrap();

    let out = binary()
        .arg("validate-manifest")
        .arg(&path)
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "stderr: {stderr}");
    assert!(stderr.contains("`max_payload_byte`"), "stderr: {stderr}");
}

#[test]
fn validate_manifest_checks_every_path() {
    let tmp = tempdir();
    let valid = tmp.path().join("valid.yaml");
    let bad_yaml = tmp.path().join("bad.yaml");
    let invalid_stream = tmp.path().join("invalid-stream.yaml");
    let missing = tmp.path().join("missing.yaml");
    fs::write(&valid, VALID_MANIFEST).unwrap();
    fs::write(&bad_yaml, INVALID_MANIFEST_NOT_YAML).unwrap();
    fs::write(&invalid_stream, MANIFEST_WITH_UNKNOWN_STREAM_KEY).unwrap();

    let out = binary()
        .arg("validate-manifest")
        .args([&valid, &bad_yaml, &invalid_stream, &missing])
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "{stderr}");
    assert!(String::from_utf8_lossy(&out.stdout).contains("2 streams"));
    for path in [&bad_yaml, &invalid_stream, &missing] {
        assert!(stderr.contains(path.to_str().unwrap()), "{stderr}");
    }
}

#[test]
fn validate_manifest_with_bad_yaml_exits_nonzero_and_prints_error() {
    let tmp = tempdir();
    let path = tmp.path().join("bad.yaml");
    fs::write(&path, INVALID_MANIFEST_NOT_YAML).unwrap();

    let out = binary()
        .args(["validate-manifest", path.to_str().unwrap()])
        .output()
        .expect("spawn");
    let stderr = String::from_utf8_lossy(&out.stderr);

    assert!(
        !out.status.success(),
        "expected non-zero exit on invalid manifest, got {:?}\nstderr: {stderr}",
        out.status.code()
    );
    assert!(
        stderr.contains("error"),
        "expected 'error' in stderr, got: {stderr}"
    );
}

#[test]
fn validate_manifest_with_missing_file_exits_nonzero() {
    let out = binary()
        .args(["validate-manifest", "/nonexistent/path/streams.yaml"])
        .output()
        .expect("spawn");
    assert!(
        !out.status.success(),
        "expected non-zero exit when manifest path doesn't exist"
    );
}

#[test]
fn validate_manifest_without_path_arg_exits_with_usage_error() {
    let out = binary()
        .args(["validate-manifest"])
        .output()
        .expect("spawn");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success(),
        "missing path arg should be a usage error"
    );
    // Usage diagnostics should mention the subcommand or the missing arg.
    assert!(
        stderr.to_lowercase().contains("usage")
            || stderr.contains("<path>")
            || stderr.contains("validate-manifest"),
        "expected usage hint in stderr, got: {stderr}"
    );
}

// Minimal temp-dir helper — keeps a third-party dep off the test build.
fn tempdir() -> TempDir {
    let mut p = std::env::temp_dir();
    let nonce: u64 = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64
        ^ std::process::id() as u64;
    p.push(format!("wss-mux-validate-{nonce}"));
    std::fs::create_dir_all(&p).unwrap();
    TempDir(p)
}

struct TempDir(std::path::PathBuf);
impl TempDir {
    fn path(&self) -> &std::path::Path {
        &self.0
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
