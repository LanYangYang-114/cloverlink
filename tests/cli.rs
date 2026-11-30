use std::{fs, process::Command};
fn cli(args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_cloverlink"))
        .args(args)
        .output()
        .unwrap()
}
#[test]
fn help_and_version_do_not_require_configuration() {
    let help = cli(&["--help"]);
    assert!(help.status.success());
    let help_text = String::from_utf8_lossy(&help.stdout);
    assert!(help_text.contains("CloverLink desktop agent for Home Assistant"));
    assert!(help_text.contains("cloverlink.toml"));
    let version = cli(&["--version"]);
    assert!(version.status.success());
    assert_eq!(
        String::from_utf8_lossy(&version.stdout).trim(),
        concat!("cloverlink ", env!("CARGO_PKG_VERSION"))
    );
}

#[test]
fn test_subcommand_is_not_available() {
    let output = cli(&["test"]);
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("unrecognized subcommand 'test'"));
}
#[test]
fn stats_with_missing_config_keeps_status_read_only() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("missing/custom.toml");
    let result = cli(&["--config", path.to_str().unwrap(), "stats"]);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let status: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(status["running"], false);
    assert!(status.get("service_installed").is_some());
    assert!(status.get("service_installation").is_some());
    assert!(!path.parent().unwrap().exists());
    #[cfg(windows)]
    assert!(status.get("shutdown_authorization").is_none());
    #[cfg(target_os = "linux")]
    assert_eq!(
        status["shutdown_authorization"]["checked_in_running_agent"],
        false
    );
}

#[test]
fn invalid_config_is_failure() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("bad.toml");
    fs::write(&path, "unknown_key = true").unwrap();
    assert!(
        !cli(&["--config", path.to_str().unwrap(), "start"])
            .status
            .success()
    );
}

#[test]
fn configuration_errors_do_not_echo_accidental_credentials() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("bad.toml");
    let marker = "do-not-print-this-secret-marker";
    fs::write(&path, format!("[mqtt]\npassword = '{marker}'\n")).unwrap();
    let output = cli(&["--config", path.to_str().unwrap(), "stats"]);
    assert!(output.status.success());
    let status: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(status["running"], false);
    assert!(status["last_error"].as_str().unwrap().contains("username"));
    assert!(!String::from_utf8_lossy(&output.stderr).contains(marker));
    assert!(!String::from_utf8_lossy(&output.stdout).contains(marker));
}
#[test]
fn offline_stats_are_not_a_fake_pid_probe() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("config.toml");
    fs::write(&path, "[device]\ndata_dir = 'legacy'\n").unwrap();
    let output = cli(&["--config", path.to_str().unwrap(), "stats"]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let status: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(status["running"], false);
    assert_eq!(status["mqtt_connected"], false);
    assert!(!temp.path().join("legacy").exists());
    #[cfg(target_os = "linux")]
    assert_eq!(status["shutdown_authorization"]["authorized"], false);
    assert!(
        status["last_error"]
            .as_str()
            .unwrap()
            .contains("not confirmed")
    );
}

#[test]
fn default_configuration_is_beside_executable_not_working_directory() {
    let install = tempfile::tempdir().unwrap();
    let work = tempfile::tempdir().unwrap();
    let source = std::path::Path::new(env!("CARGO_BIN_EXE_cloverlink"));
    let executable = install.path().join(source.file_name().unwrap());
    fs::copy(source, &executable).unwrap();
    fs::write(work.path().join("cloverlink.toml"), "invalid_field = 1").unwrap();
    fs::write(
        install.path().join("cloverlink.toml"),
        "[mqtt]\nusername = 'tester'\npassword = 'dummy'\n",
    )
    .unwrap();
    let output = Command::new(&executable)
        .current_dir(work.path())
        .arg("stats")
        .output()
        .unwrap();
    assert!(output.status.success());
    let status: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(
        status["last_error"]
            .as_str()
            .unwrap()
            .contains("not confirmed")
    );
    assert!(!install.path().join("identity").exists());
    assert!(!work.path().join("identity").exists());
}

#[cfg(target_os = "linux")]
#[test]
fn no_graphical_session_does_not_initialize_configuration_or_data() {
    let temp = tempfile::tempdir().unwrap();
    let config = temp.path().join("private/cloverlink.toml");
    for command in ["start", "session", "install"] {
        let output = Command::new(env!("CARGO_BIN_EXE_cloverlink"))
            .arg("--config")
            .arg(&config)
            .arg(command)
            .env_remove("DISPLAY")
            .env_remove("WAYLAND_DISPLAY")
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(!config.parent().unwrap().exists());
    }
}
