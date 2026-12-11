use std::net::TcpListener;
use std::process::Command;

#[test]
fn version_flag_prints_package_version_without_server_config() {
    let output = Command::new(env!("CARGO_BIN_EXE_wss-mux"))
        .arg("--version")
        .env_clear()
        .output()
        .expect("run wss-mux --version");

    assert!(
        output.status.success(),
        "expected exit 0, got {}; stderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        output.stdout,
        concat!("wss-mux ", env!("CARGO_PKG_VERSION"), "\n").as_bytes()
    );
    assert!(output.stderr.is_empty());
}

#[test]
fn help_lists_version_flag() {
    let output = Command::new(env!("CARGO_BIN_EXE_wss-mux"))
        .arg("--help")
        .env_clear()
        .output()
        .expect("run wss-mux --help");

    assert!(output.status.success(), "{output:?}");

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stdout.lines().chain(stderr.lines()).any(|line| {
            let mut words = line.split_whitespace();
            words.next() == Some("wss-mux") && words.next() == Some("--version")
        }),
        "expected a wss-mux --version entry in help output\nstdout:\n{stdout}\nstderr:\n{stderr}"
    );
}

#[test]
fn unknown_command_prints_usage_and_exits_two() {
    let output = Command::new(env!("CARGO_BIN_EXE_wss-mux"))
        .arg("unknown-command")
        .env_clear()
        .output()
        .unwrap();

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    assert!(stderr.contains("usage:"), "{stderr}");
    assert!(output.stdout.is_empty());
}

#[test]
fn startup_warns_about_short_hs256_without_logging_the_secret() {
    let secret = "  short-test-key  ";
    // Reserve the listen address so the child exits after accepting the key.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_wss-mux"))
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .env_clear()
        .env("WSS_MUX_PUSH_AUTH_TOKEN", "test-push-token")
        .env("WSS_MUX_HANDSHAKE_SIGNING_KEY", secret)
        .env("WSS_MUX_STREAMS_MANIFEST_PATH", "tests/e2e/manifest.yaml")
        .env(
            "WSS_MUX_LISTEN_ADDR",
            listener.local_addr().unwrap().to_string(),
        )
        .output()
        .expect("run wss-mux");

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!stdout.contains(secret.trim()) && !stderr.contains(secret.trim()));
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    assert!(stderr.contains("Address already in use"), "{stderr}");
    assert!(
        stdout.lines().any(|line| {
            line.contains("WARN")
                && line.contains("WSS_MUX_HANDSHAKE_SIGNING_KEY is shorter than 32 bytes")
        }),
        "{stdout}"
    );
}
