//! What the binary prints for its command-line flags.

use std::process::{Command, Output};

fn run(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_crucible-proxy"))
        .args(args)
        .output()
        .unwrap()
}

#[test]
fn version_is_printed() {
    let out = run(&["--version"]);
    assert!(out.status.success());
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains(env!("CARGO_PKG_VERSION")), "{text}");
}

/// The example configuration must be usable as printed.
#[test]
fn example_config_parses_and_validates() {
    let out = run(&["--print-config"]);
    assert!(out.status.success());
    let text = String::from_utf8(out.stdout).unwrap();
    let config: proxy::Config = toml::from_str(&text).unwrap_or_else(|e| {
        panic!("the printed example config does not parse: {e}");
    });
    config.validate().unwrap_or_else(|e| {
        panic!("the printed example config does not validate: {e}");
    });

    // Unknown keys are ignored when a config is read, so each key is checked
    // to be one the proxy reads: given a value of the wrong type, a known key
    // fails to parse and an unknown one is ignored.
    let table: toml::Table = toml::from_str(&text).unwrap();
    for (section, keys) in &table {
        let keys = keys.as_table().expect("every top-level key is a section");
        for key in keys.keys() {
            let mut changed = table.clone();
            changed[section].as_table_mut().unwrap()[key] = toml::Value::Table(toml::Table::new());
            assert!(
                toml::Value::Table(changed)
                    .try_into::<proxy::Config>()
                    .is_err(),
                "the printed example config sets `{section}.{key}`, which is not a config key"
            );
        }
    }
}

#[test]
fn no_arguments_names_the_positional_path() {
    let out = run(&[]);
    assert_eq!(out.status.code(), Some(1));
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("Usage: crucible-proxy <path>"), "{err}");
}
