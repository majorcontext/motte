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
