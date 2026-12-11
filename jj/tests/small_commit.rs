mod common;

use std::collections::BTreeMap;

use common::{FakeDaemon, Fixture, Workspace};

fn files() -> BTreeMap<&'static str, &'static str> {
    [("a", "1"), ("b", "2")].into()
}

fn started() -> (Fixture, Workspace) {
    let f = Fixture::with(FakeDaemon::full());
    let ws = f.workspace(&files(), &[]);
    std::fs::write(ws.mount.join("a"), "edited").unwrap();
    std::thread::sleep(std::time::Duration::from_millis(120));
    let mut st = f.daemon.state.lock().unwrap();
    st.entries = vec![serde_json::json!({"path": "a", "kind": "file"})];
    st.log.clear();
    st.ops.clear();
    drop(st);
    (f, ws)
}

fn describe(f: &Fixture, ws: &Workspace, small: bool) -> (bool, String) {
    let env: &[(&str, &str)] = if small {
        &[("MOTTE_SMALL_COMMIT", "1")]
    } else {
        &[]
    };
    f.jj_try(&ws.mount, &["describe", "-m", "x"], env)
}

/// Catches a switch that is on and still writes the operation with the strict puts.
#[test]
fn with_the_switch_on_one_request_carries_the_operation() {
    let (f, ws) = started();
    let (ok, said) = describe(&f, &ws, true);
    assert!(ok, "{said}");
    assert!(f.daemon.ops("commitsmall") >= 1);
    assert_eq!(f.daemon.ops("putop"), 0);
}

/// Catches a default that is not the strict path.
#[test]
fn with_the_switch_off_the_command_never_sends_a_small_commit() {
    let (f, ws) = started();
    let (ok, said) = describe(&f, &ws, false);
    assert!(ok, "{said}");
    assert_eq!(f.daemon.ops("commitsmall"), 0);
    assert!(f.daemon.ops("putop") >= 1);
}

/// Catches a refused route that reaches the user as an error, or that is not tried again by the
/// strict path.
#[test]
fn a_server_that_refuses_the_route_gets_the_strict_path_without_an_error() {
    let (f, ws) = started();
    f.daemon.state.lock().unwrap().small_refused = true;
    let (ok, said) = describe(&f, &ws, true);
    assert!(ok, "{said}");
    assert!(f.daemon.ops("commitsmall") >= 1);
    assert!(f.daemon.ops("putop") >= 1);
    assert!(!said.to_lowercase().contains("error"), "{said}");
}

/// Catches a small commit whose answer was lost after the server applied it: the strict path that
/// follows must find the new head in the remote set and add nothing twice.
#[test]
fn a_small_commit_that_landed_and_lost_its_answer_is_judged_by_the_strict_path() {
    let (f, ws) = started();
    f.daemon.state.lock().unwrap().lose_reply_after_apply = Some("commitsmall".into());
    let (ok, said) = describe(&f, &ws, true);
    assert!(ok, "{said}");
    let st = f.daemon.state.lock().unwrap();
    let heads = &st.opheads.as_ref().expect("heads").1;
    let unique: std::collections::BTreeSet<_> = heads.iter().collect();
    assert_eq!(
        unique.len(),
        heads.len(),
        "a head is listed twice: {heads:?}"
    );
    assert_eq!(heads.len(), 1, "{heads:?}");
}

fn intents(ws: &Workspace) -> Vec<String> {
    let dir = std::fs::canonicalize(ws.mount.join(".jj/repo"))
        .unwrap()
        .join("motte_intents");
    std::fs::read_dir(dir)
        .map(|d| {
            d.map(|e| e.unwrap().file_name().into_string().unwrap())
                .collect()
        })
        .unwrap_or_default()
}

/// Catches a refusal that clears the doubt of a request whose earlier decision may have swapped
/// the heads: the strict swap that follows is refused too, and the intent that a crash needs
/// would be removed although the remote may hold the new head.
#[test]
fn a_refusal_that_names_an_earlier_decision_keeps_the_intent_when_the_strict_swap_fails() {
    for (code, kept) in [
        ("vcs_small_refused", true),
        ("vcs_small_expired", true),
        ("vcs_small_full", false),
    ] {
        let (f, ws) = started();
        {
            let mut st = f.daemon.state.lock().unwrap();
            st.fail_small = Some(code.into());
            st.fail_swap = Some("vcs_claim_lost".into());
        }
        let (ok, said) = describe(&f, &ws, true);
        assert!(!ok, "{code}: {said}");
        assert_eq!(!intents(&ws).is_empty(), kept, "{code}: {:?}", intents(&ws));
    }
}
