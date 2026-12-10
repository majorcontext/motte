use std::ffi::OsString;

use jj_cli::cli_util::CliRunner;

#[test]
fn a_runner_uses_the_directory_that_it_is_given_and_not_the_one_of_the_process() {
    let args: Vec<OsString> = ["jj", "util", "completion", "bash"]
        .map(OsString::from)
        .to_vec();
    let given = Err(std::io::Error::other("no directory"));
    assert_eq!(CliRunner::init().run_with(args, given), 1);
}
