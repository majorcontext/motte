use std::ffi::OsString;

use jj_cli::cli_util::CliRunner;

#[test]
fn an_alias_in_the_arguments_still_expands() {
    let home = tempfile::tempdir().unwrap();
    std::fs::write(
        home.path().join("config.toml"),
        "[aliases]\nzsh-completion = [\"util\", \"completion\", \"zsh\"]\n",
    )
    .unwrap();
    unsafe { std::env::set_var("JJ_CONFIG", home.path().join("config.toml")) };
    let args: Vec<OsString> = ["jj", "zsh-completion"].map(OsString::from).to_vec();
    assert_eq!(
        CliRunner::init().run_with(args, Ok(home.path().to_owned())),
        0
    );
}
