use clap::{Arg, ArgAction, Command};
use jj_cli::cli_args::BuiltApp;

fn words(a: &[&str]) -> Vec<String> {
    a.iter().map(|s| (*s).to_owned()).collect()
}

fn app(sub: &'static str) -> Command {
    Command::new("t")
        .arg(
            Arg::new("v")
                .short('v')
                .action(ArgAction::Count)
                .global(true),
        )
        .subcommand(Command::new(sub))
}

fn derive(c: Command) -> Command {
    c.subcommand_required(false)
}

#[test]
fn a_kept_parser_gives_a_parse_no_state_of_the_one_before() {
    let slot = BuiltApp::new();
    let one = |a: &[&str]| slot.parse(&app("x"), derive, &words(a));
    assert_eq!(one(&["t", "-vv", "x"]).unwrap().get_count("v"), 2);
    assert_eq!(one(&["t", "x"]).unwrap().get_count("v"), 0);
    assert!(one(&["t", "--bogus"]).is_err());
    assert_eq!(one(&["t", "x"]).unwrap().subcommand_name(), Some("x"));
}

#[test]
fn a_parser_of_another_application_is_never_served_by_the_first() {
    let slot = BuiltApp::new();
    slot.parse(&app("x"), derive, &words(&["t", "x"])).unwrap();
    let got = slot.parse(&app("y"), derive, &words(&["t", "y"])).unwrap();
    assert_eq!(got.subcommand_name(), Some("y"));
}

#[test]
fn the_usage_of_a_kept_parser_names_the_program_of_the_current_command() {
    let slot = BuiltApp::new();
    let usage = |name: &str| {
        let e = slot
            .parse(&app("x"), derive, &words(&[name, "x", "--bogus"]))
            .unwrap_err();
        e.to_string()
    };
    assert!(usage("/bin/first").contains("first"));
    let second = usage("/bin/second");
    assert!(
        second.contains("second") && !second.contains("first"),
        "{second}"
    );
}

#[test]
fn a_version_request_does_not_stop_the_next_parse() {
    let slot = BuiltApp::new();
    let strict = |c: Command| c.arg_required_else_help(true).subcommand_required(true);
    let one = |a: &[&str]| slot.parse(&app("x").version("1"), strict, &words(a));
    let err = one(&["t", "--version"]).unwrap_err();
    assert_eq!(err.kind(), clap::error::ErrorKind::DisplayVersion);
    assert_eq!(one(&["t", "x"]).unwrap().subcommand_name(), Some("x"));
    assert!(one(&["t", "-v"]).is_err());
}

#[test]
fn a_count_of_the_early_help_flag_starts_at_zero_for_each_parse() {
    let slot = BuiltApp::new();
    let early = |c: Command| {
        c.disable_version_flag(true)
            .disable_help_flag(true)
            .arg(
                Arg::new("help")
                    .short('h')
                    .long("help")
                    .global(true)
                    .action(ArgAction::Count),
            )
            .ignore_errors(true)
    };
    let one = |a: &[&str]| slot.parse(&app("x"), early, &words(a)).unwrap();
    assert_eq!(one(&["t", "-hh", "x"]).get_count("help"), 2);
    assert_eq!(one(&["t", "x", "--help", "--bogus"]).get_count("help"), 1);
    assert_eq!(one(&["t", "x"]).get_count("help"), 0);
    assert!(one(&["t", "-h", "--version"]).get_count("help") == 1);
}

#[test]
fn an_external_name_does_not_make_the_next_parse_name_a_command() {
    let slot = BuiltApp::new();
    let probe = |c: Command| c.allow_external_subcommands(true).ignore_errors(true);
    let one = |a: &[&str]| slot.parse(&app("x"), probe, &words(a)).unwrap();
    assert_eq!(
        one(&["t", "elsewhere"]).subcommand_name(),
        Some("elsewhere")
    );
    assert_eq!(one(&["t"]).subcommand_name(), None);
}
