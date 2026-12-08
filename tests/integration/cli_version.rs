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
