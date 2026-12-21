use std::process::Command;

fn startup_failure(discovery: &str) -> String {
    let work = tempfile::tempdir().unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_signaldb"))
        .current_dir(work.path())
        .env_clear()
        .env("RUST_LOG", "info")
        .env(
            "SIGNALDB_DATABASE_DSN",
            "postgres://db_user:db_secret@localhost/app?token=db_token",
        )
        .env("SIGNALDB_DISCOVERY_DSN", discovery)
        .output()
        .unwrap();
    assert!(!output.status.success());
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

#[test]
fn startup_keeps_database_and_discovery_credentials_out_of_logs() {
    // An invalid port stops startup after catalog logging, before any network I/O.
    let logs = startup_failure(
        "postgres://registry_user:registry_secret@127.0.0.1:99999/catalog?password=registry_token",
    );
    assert!(logs.contains("Connecting to catalog database"));
    assert!(logs.contains("localhost/app"));
    assert!(logs.contains("127.0.0.1:99999/catalog"));
    for marker in [
        "db_user",
        "db_secret",
        "db_token",
        "registry_user",
        "registry_secret",
        "registry_token",
    ] {
        assert!(
            !logs.contains(marker),
            "startup exposed synthetic marker {marker}"
        );
    }
}

#[test]
fn sqlite_path_diagnostics_omit_query_values_but_the_driver_receives_options() {
    let logs = startup_failure("sqlite://.data/catalog.db?unknown_option=sqlite_marker");
    assert!(logs.contains("Failed to parse SQLite connection string"));
    assert!(logs.contains("unknown_option"));
    assert!(!logs.contains("sqlite_marker"));
}

#[test]
fn malformed_passwords_do_not_leak_prefixes_on_startup_failure() {
    for delimiter in ['?', '#'] {
        let logs = startup_failure(&format!(
            "postgres://synthetic_user:prefix_marker{delimiter}suffix_marker@127.0.0.1:99999/app"
        ));
        assert!(logs.contains("Failed to connect to PostgreSQL database"));
        for marker in ["synthetic_user", "prefix_marker", "suffix_marker"] {
            assert!(
                !logs.contains(marker),
                "startup exposed synthetic marker {marker}"
            );
        }
    }
}
