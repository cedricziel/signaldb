use std::process::Command;

// All monolith subprocesses reserve the same service ports at startup.
fn reserve_ports() -> std::fs::File {
    // Separate test processes can run this binary concurrently.
    let path = std::path::Path::new(env!("CARGO_BIN_EXE_signaldb")).with_extension("ports.lock");
    let file = std::fs::File::create(path).unwrap();
    file.lock().unwrap();
    file
}

fn startup_failure(discovery: &str) -> String {
    let _ports = reserve_ports();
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

#[test]
fn occupied_writer_port_fails_before_catalog_registration() {
    let _ports = reserve_ports();
    let _occupied = std::net::TcpListener::bind("0.0.0.0:50051").unwrap();
    let work = tempfile::tempdir().unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_signaldb"))
        .current_dir(work.path())
        .env_clear()
        .env("RUST_LOG", "info")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while child.try_wait().unwrap().is_none() {
        if std::time::Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("occupied writer port did not stop startup");
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    let output = child.wait_with_output().unwrap();
    assert!(!output.status.success());
    let logs = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(logs.contains("Failed to bind Writer Flight"));
    assert!(!logs.contains("Connecting to catalog database"));
    assert!(!logs.contains("All services started successfully"));
}

#[cfg(unix)]
fn interrupt_after_startup(args: &[&str], config: &str, ready: &str) -> String {
    use std::time::{Duration, Instant};
    let _ports = reserve_ports();
    let work = tempfile::tempdir().unwrap();
    if !config.is_empty() {
        std::fs::write(work.path().join("signaldb.toml"), config).unwrap();
    }
    let path = work.path().join("startup.log");
    let file = std::fs::File::create(&path).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_signaldb"))
        .args(args)
        .current_dir(work.path())
        .env_clear()
        .envs(std::env::vars_os().filter(|(key, _)| key == "LLVM_PROFILE_FILE"))
        .env("RUST_LOG", "info")
        .stdout(file.try_clone().unwrap())
        .stderr(file)
        .spawn()
        .unwrap();
    let logs = || std::fs::read_to_string(&path).unwrap();
    let mut deadline = Instant::now() + Duration::from_secs(30);
    let mut sent = false;
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            assert!(
                sent && status.success(),
                "{args:?} exited with {status}: {}",
                logs()
            );
            break;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("{args:?} timed out, SIGINT sent = {sent}");
        }
        if !sent && logs().contains(ready) {
            sent = Command::new("kill")
                .arg("-INT")
                .arg(child.id().to_string())
                .status()
                .is_ok_and(|status| status.success());
            if !sent {
                let _ = child.kill();
                let _ = child.wait();
                panic!("Failed to signal {args:?}");
            }
            deadline = Instant::now() + Duration::from_secs(10);
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    logs()
}

#[cfg(unix)]
#[test]
fn ctrl_c_stops_standalone_router_and_deregisters_it() {
    let output = interrupt_after_startup(
        &[
            "router",
            "--bind",
            "127.0.0.1",
            "--http-port",
            "0",
            "--flight-port",
            "0",
        ],
        r#"
[database]
dsn = "sqlite://registry.db"
[discovery]
dsn = "sqlite://registry.db"
[storage]
dsn = "file:///.storage"
[schema]
catalog_type = "sql"
catalog_uri = "sqlite://catalog.db"
"#,
        "Router service started successfully",
    );
    assert!(output.contains("Service deregistered successfully"));
    assert!(output.contains("Flight service stopped"));
    assert!(output.contains("Router service stopped gracefully"));
}

#[cfg(unix)]
#[test]
fn ctrl_c_drains_both_otlp_servers_and_flushes_wals() {
    let output = interrupt_after_startup(&[], "", "All services started successfully");
    let flush = output.find("Flushed acceptor and writer WALs").unwrap();
    for protocol in ["gRPC", "HTTP"] {
        assert!(output[..flush].contains(&format!("Shutting down OTLP/{protocol} acceptor")));
    }
}
