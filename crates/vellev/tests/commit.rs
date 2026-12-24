//! `vellev commit` names what the build was told, and says "unknown" where
//! it was told nothing (DW-1094).

use std::process::Command;

#[test]
fn the_program_names_the_commit_it_was_built_from_or_says_unknown() {
    let output = Command::new(env!("CARGO_BIN_EXE_vellev"))
        .arg("commit")
        .env_clear()
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let told = option_env!("VELLEV_COMMIT").filter(|commit| !commit.is_empty());
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        format!("{}\n", told.unwrap_or("unknown"))
    );
}
