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

/// Signals a real process once it logs `ready` and returns its logs. `hold`
/// names a port to leave an unfinished request open on, which a graceful drain
/// never sees complete.
#[cfg(unix)]
fn stop_after_startup(
    signal: &str,
    args: &[&str],
    config: &str,
    ready: &str,
    hold: Option<u16>,
) -> String {
    stop_after_startup_with_env(signal, args, config, &[], ready, hold)
}

/// `{work}` in `config` and `env` values stands for the working directory.
#[cfg(unix)]
fn stop_after_startup_with_env(
    signal: &str,
    args: &[&str],
    config: &str,
    env: &[(&str, &str)],
    ready: &str,
    hold: Option<u16>,
) -> String {
    use std::time::{Duration, Instant};
    // `docker stop` kills the container this long after SIGTERM.
    const DOCKER_GRACE: Duration = Duration::from_secs(10);
    let _ports = reserve_ports();
    let work = tempfile::tempdir().unwrap();
    let in_work = |value: &str| value.replace("{work}", work.path().to_str().unwrap());
    if !config.is_empty() {
        std::fs::write(work.path().join("signaldb.toml"), in_work(config)).unwrap();
    }
    let path = work.path().join("startup.log");
    let file = std::fs::File::create(&path).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_signaldb"))
        .args(args)
        .current_dir(work.path())
        .env_clear()
        .envs(std::env::vars_os().filter(|(key, _)| key == "LLVM_PROFILE_FILE"))
        .env("RUST_LOG", "info")
        .env("COMPACTOR_FLIGHT_ADDR", "127.0.0.1:0")
        .envs(env.iter().map(|(key, value)| (key, in_work(value))))
        .stdout(file.try_clone().unwrap())
        .stderr(file)
        .spawn()
        .unwrap();
    let logs = || std::fs::read_to_string(&path).unwrap();
    let mut deadline = Instant::now() + Duration::from_secs(30);
    let mut sent = false;
    let mut held = None;
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            assert!(
                sent && status.success(),
                "{args:?} exited with {status}, {signal} sent = {sent}: {}",
                logs()
            );
            break;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("{args:?} timed out, {signal} sent = {sent}: {}", logs());
        }
        if !sent && logs().contains(ready) {
            held = hold.map(|port| unfinished_request(port, deadline));
            sent = Command::new("kill")
                .arg(format!("-{signal}"))
                .arg(child.id().to_string())
                .status()
                .is_ok_and(|status| status.success());
            if !sent {
                let _ = child.kill();
                let _ = child.wait();
                panic!("Failed to signal {args:?}");
            }
            deadline = Instant::now() + DOCKER_GRACE;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    drop(held);
    logs()
}

#[cfg(unix)]
fn unfinished_request(port: u16, deadline: std::time::Instant) -> std::net::TcpStream {
    use std::io::Write;
    loop {
        match std::net::TcpStream::connect(("127.0.0.1", port)) {
            Ok(mut stream) => {
                stream.write_all(b"GET /health HTTP/1.1\r\nHost:").unwrap();
                // Let the server read the partial request before it is signalled.
                std::thread::sleep(std::time::Duration::from_millis(200));
                return stream;
            }
            Err(error) => assert!(std::time::Instant::now() < deadline, "{port}: {error}"),
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}

#[cfg(unix)]
const STANDALONE_CONFIG: &str = r#"
[database]
dsn = "sqlite://registry.db"
[discovery]
dsn = "sqlite://registry.db"
[storage]
dsn = "file://{work}/storage"
[schema]
catalog_type = "sql"
catalog_uri = "sqlite://catalog.db"
[compactor]
enabled = true
metrics_addr = ""
"#;

#[cfg(unix)]
#[test]
fn sigterm_stops_every_standalone_service_cleanly() {
    for (args, ready, stopped) in [
        (
            "acceptor --bind 127.0.0.1 --grpc-port 0 --http-port 0",
            "Acceptor service started successfully",
            &[
                "Service deregistered successfully",
                "Acceptor service stopped gracefully",
            ][..],
        ),
        (
            "router --bind 127.0.0.1 --flight-port 0 --http-port 0",
            "Router service started successfully",
            &[
                "Service deregistered successfully",
                "Router service stopped gracefully",
            ],
        ),
        (
            "writer --bind 127.0.0.1 --flight-port 0",
            "Starting Flight ingest service",
            &[
                "Service deregistered successfully",
                "Stopping background WAL processing task",
            ],
        ),
        (
            "querier --bind 127.0.0.1 --flight-port 0",
            "Starting Flight query service",
            &["Service deregistered successfully"],
        ),
        (
            "compactor",
            "Compactor service running",
            &[
                "Service deregistered successfully",
                "Compactor service stopped",
            ],
        ),
        (
            "mcp --bind-address 127.0.0.1:0",
            "SignalDB MCP server listening",
            &["MCP server shutting down gracefully"],
        ),
    ] {
        let args: Vec<_> = args.split(' ').collect();
        let output = stop_after_startup("TERM", &args, STANDALONE_CONFIG, ready, None);
        for line in stopped {
            assert!(
                output.contains(line),
                "{args:?} did not log {line:?}: {output}"
            );
        }
    }
}

#[cfg(unix)]
#[test]
fn compactor_reads_the_environment_without_a_config_file() {
    let env = [
        ("SIGNALDB_DATABASE_DSN", "sqlite://registry.db"),
        ("SIGNALDB_DISCOVERY_DSN", "sqlite://registry.db"),
        ("SIGNALDB_STORAGE_DSN", "file://{work}/storage"),
        ("SIGNALDB__SCHEMA__CATALOG_TYPE", "sql"),
        ("SIGNALDB__SCHEMA__CATALOG_URI", "sqlite://catalog.db"),
        ("SIGNALDB__COMPACTOR__METRICS_ADDR", ""),
        ("SIGNALDB__COMPACTOR__TICK_INTERVAL", "7m"),
        ("SIGNALDB__COMPACTOR__RETENTION__DRY_RUN", "true"),
    ];
    // Like the other services, a missing --config file is not an error.
    for args in [
        &["compactor"][..],
        &["compactor", "--config", "missing.toml"],
    ] {
        let output =
            stop_after_startup_with_env("TERM", args, "", &env, "Compactor service running", None);
        for line in [
            "tick interval: 420s",
            "check_interval: 3600s, dry_run: true",
            "observability HTTP endpoint disabled",
        ] {
            assert!(
                output.contains(line),
                "{args:?} did not log {line:?}: {output}"
            );
        }
    }
}

#[cfg(unix)]
#[test]
fn unfinished_requests_do_not_hold_shutdown_past_the_docker_grace_period() {
    for (args, port, ready, last_step) in [
        (
            "acceptor --bind 127.0.0.1",
            4318,
            "Acceptor service started successfully",
            "Acceptor service stopped gracefully",
        ),
        (
            "router --bind 127.0.0.1",
            3000,
            "Router service started successfully",
            "Router service stopped gracefully",
        ),
        (
            "mcp --bind-address 127.0.0.1:8228",
            8228,
            "SignalDB MCP server listening",
            "MCP server shutting down gracefully",
        ),
        (
            "",
            3000,
            "All services started successfully",
            "Flushed acceptor and writer WALs",
        ),
    ] {
        let config = if args.is_empty() {
            ""
        } else {
            STANDALONE_CONFIG
        };
        let args: Vec<_> = args.split_whitespace().collect();
        let output = stop_after_startup("TERM", &args, config, ready, Some(port));
        assert!(
            output.contains(last_step),
            "{args:?} did not log {last_step:?}: {output}"
        );
    }
}

#[cfg(unix)]
#[test]
fn ctrl_c_stops_standalone_router_and_deregisters_it() {
    let output = stop_after_startup(
        "INT",
        &[
            "router",
            "--bind",
            "127.0.0.1",
            "--http-port",
            "0",
            "--flight-port",
            "0",
        ],
        STANDALONE_CONFIG,
        "Router service started successfully",
        None,
    );
    assert!(output.contains("Service deregistered successfully"));
    assert!(output.contains("Flight service stopped"));
    assert!(output.contains("Router service stopped gracefully"));
}

#[cfg(unix)]
#[test]
fn ctrl_c_drains_both_otlp_servers_and_flushes_wals() {
    let output = stop_after_startup("INT", &[], "", "All services started successfully", None);
    let flush = output.find("Flushed acceptor and writer WALs").unwrap();
    for protocol in ["gRPC", "HTTP"] {
        assert!(output[..flush].contains(&format!("Shutting down OTLP/{protocol} acceptor")));
    }
}
