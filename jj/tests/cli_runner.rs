use std::ffi::OsString;

use jj_cli::cli_util::CliRunner;

#[test]
fn a_runner_runs_the_arguments_and_the_directory_that_it_is_given() {
    let args: Vec<OsString> = ["jj", "util", "completion", "bash"]
        .map(OsString::from)
        .to_vec();
    let cwd = tempfile::tempdir().unwrap();
    assert_eq!(
        CliRunner::init().run_with(args, Ok(cwd.path().to_owned())),
        0
    );
}
