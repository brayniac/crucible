//! Command-line arguments of `crucible-server`.

use clap::Parser;
use std::path::PathBuf;

/// The configuration `--print-config` prints: the example configuration shipped
/// with the package.
pub const DEFAULT_CONFIG: &str = include_str!("../config/example.toml");

#[derive(Parser)]
#[command(name = "crucible-server", version)]
#[command(about = "High-performance cache server")]
pub struct Args {
    /// Path to configuration file
    pub config: Option<PathBuf>,

    /// Print the default configuration (the example configuration) and exit
    #[arg(long)]
    pub print_config: bool,
}

/// Hint printed when no configuration file is given.
pub const NO_CONFIG_HINT: &str =
    "No config file specified. Usage: crucible-server <path> (see --print-config for an example)";

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use clap::error::ErrorKind;

    #[test]
    fn version_flag_is_defined() {
        let err = Args::try_parse_from(["crucible-server", "--version"])
            .err()
            .expect("--version exits");
        assert_eq!(err.kind(), ErrorKind::DisplayVersion);
        assert!(err.to_string().contains(env!("CARGO_PKG_VERSION")));
    }

    #[test]
    fn print_config_output_loads() {
        let args = Args::try_parse_from(["crucible-server", "--print-config"]).unwrap();
        assert!(args.print_config);

        let dir =
            std::env::temp_dir().join(format!("crucible-print-config-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("printed.toml");
        std::fs::write(&path, DEFAULT_CONFIG).unwrap();
        let loaded = Config::load(&path);
        std::fs::remove_dir_all(&dir).ok();
        loaded.expect("printed configuration loads");
    }

    #[test]
    fn config_is_positional_and_there_is_no_config_flag() {
        let args = Args::try_parse_from(["crucible-server", "a.toml"]).unwrap();
        assert_eq!(args.config.as_deref(), Some(std::path::Path::new("a.toml")));
        assert!(Args::try_parse_from(["crucible-server", "--config", "a.toml"]).is_err());
        assert!(NO_CONFIG_HINT.contains("crucible-server <path>"));
        assert!(!NO_CONFIG_HINT.contains("--config"));
    }
}
