//! Helpers for the tests that run the CLI as a binary.

use std::path::{Path, PathBuf};
use std::process::Command;

/// Adapted from `https://docs.rs/assert_cmd/latest/src/assert_cmd/cargo.rs.html#222-233`
// TODO: find out proper function from `assert_cmd` crate
pub(super) fn cargo_bin_str(name: &str) -> PathBuf {
    use std::env;

    if let Some(path) = env::var_os(format!("CARGO_BIN_EXE_{name}")) {
        return path.into();
    }

    // Test binaries run from a subdirectory of the profile directory that holds the binaries:
    // `deps/` or `build/<package>/<hash>/out/`.
    let binary = format!("{name}{}", env::consts::EXE_SUFFIX);
    env::current_exe()
        .expect("this should only be used where a `current_exe` can be set")
        .ancestors()
        .skip(1)
        .map(|dir| dir.join(&binary))
        .find(|path| path.is_file())
        .unwrap_or_else(|| panic!("`{binary}` should be built next to the test binaries"))
}

/// The directory of the Cargo workspace, where the CLI reads its settings.
pub(super) fn workspace_dir() -> PathBuf {
    let output = Command::new(env!("CARGO"))
        .arg("locate-project")
        .arg("--workspace")
        .arg("--message-format=plain")
        .output()
        .unwrap()
        .stdout;
    let cargo_path = Path::new(std::str::from_utf8(&output).unwrap().trim());
    cargo_path.parent().unwrap().to_path_buf()
}
