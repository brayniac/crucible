//! What the binaries print for their command-line flags.

use std::process::{Command, Output};

const SERVER: &str = env!("CARGO_BIN_EXE_crucible-server");

fn run(bin: &str, args: &[&str]) -> Output {
    Command::new(bin).args(args).output().unwrap()
}

#[test]
fn print_config_writes_a_loadable_config_to_stdout() {
    let out = run(SERVER, &["--print-config"]);
    assert!(out.status.success());
    let path = std::env::temp_dir().join(format!("crucible-cli-{}.toml", std::process::id()));
    std::fs::write(&path, &out.stdout).unwrap();
    let loaded = server::Config::load(&path);
    std::fs::remove_file(&path).unwrap();
    loaded.expect("printed configuration loads");
}

#[test]
fn no_arguments_names_the_positional_path() {
    let out = run(SERVER, &[]);
    assert_eq!(out.status.code(), Some(1));
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("Usage: crucible-server <path>"), "{err}");
}

#[test]
fn version_is_printed_by_both_binaries() {
    for bin in [SERVER, env!("CARGO_BIN_EXE_ping-server")] {
        let out = run(bin, &["--version"]);
        assert!(out.status.success(), "{bin}");
        let text = String::from_utf8_lossy(&out.stdout);
        assert!(text.contains(env!("CARGO_PKG_VERSION")), "{bin}: {text}");
    }
}

/// `ping-server` reports a config it refuses as `crucible-server` does.
#[test]
fn ping_server_reports_a_refused_config() {
    let path = std::env::temp_dir().join(format!("ping-sqpoll-{}.toml", std::process::id()));
    std::fs::write(&path, "[uring]\nsqpoll = true\n").unwrap();
    let out = run(env!("CARGO_BIN_EXE_ping-server"), &[path.to_str().unwrap()]);
    std::fs::remove_file(&path).unwrap();
    assert_eq!(out.status.code(), Some(1));
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        err.starts_with("Failed to load config: [uring] sqpoll = true"),
        "{err}"
    );
}
