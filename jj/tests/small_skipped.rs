mod common;

use common::{FakeDaemon, Fixture};
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value;
use prost::Message as _;

fn skipped_reason(setup: impl FnOnce(&mut common::State), env: &[(&str, &str)]) -> Vec<String> {
    let f = Fixture::with(FakeDaemon::full());
    let ws = f.workspace(&[("a", "1")].into(), &[]);
    std::fs::write(ws.mount.join("a"), "edited").unwrap();
    std::thread::sleep(std::time::Duration::from_millis(120));
    {
        let mut st = f.daemon.state.lock().unwrap();
        st.entries = vec![serde_json::json!({"path": "a", "kind": "file"})];
        st.span_relay = Some(vec![]);
        setup(&mut st);
    }
    let mut all = vec![("OTEL_EXPORTER_OTLP_ENDPOINT", "https://127.0.0.1:9")];
    all.extend_from_slice(env);
    let (ok, said) = f.jj_try(&ws.mount, &["describe", "-m", "x"], &all);
    assert!(ok, "{said}");
    let relayed = f.daemon.state.lock().unwrap().span_relay.clone().unwrap();
    relayed
        .iter()
        .flat_map(|(body, _)| {
            ExportTraceServiceRequest::decode(body.as_slice())
                .unwrap()
                .resource_spans
        })
        .flat_map(|r| r.scope_spans)
        .flat_map(|s| s.spans)
        .filter(|s| s.name == "jj.commit_small.skipped")
        .map(|s| {
            s.attributes
                .iter()
                .find(|a| a.key == "reason")
                .and_then(|a| a.value.clone())
                .and_then(|v| match v.value {
                    Some(any_value::Value::StringValue(s)) => Some(s),
                    _ => None,
                })
                .expect("a reason")
        })
        .collect()
}

const ON: &[(&str, &str)] = &[("MOTTE_SMALL_COMMIT", "1")];

/// Catches a skipped small commit that no span counts, so the share of strict commits cannot be read. The command
/// writes two operations (the snapshot and the description), so a reason that holds for both counts twice.
#[test]
fn each_reason_that_skips_the_small_commit_is_a_span_with_that_reason() {
    assert_eq!(skipped_reason(|_| {}, &[]), ["switch_off"; 2]);
    assert_eq!(
        skipped_reason(|st| st.small_refused = true, ON),
        ["unknown_op"; 2]
    );
    assert_eq!(
        skipped_reason(|st| st.fail_small = Some("vcs_object_too_large".into()), ON),
        ["bounds"; 2]
    );
    assert_eq!(
        skipped_reason(
            |st| st.lose_reply_after_apply = Some("commitsmall".into()),
            ON
        ),
        ["doubt"]
    );
    assert_eq!(
        skipped_reason(|st| st.fail_small = Some("vcs_small_full".into()), ON),
        ["quota_full"; 2]
    );
    assert_eq!(
        skipped_reason(|st| st.fail_small = Some("vcs_small_epoch".into()), ON),
        ["epoch_mismatch"; 2]
    );
}

/// Catches a span for a commit that did go in one request.
#[test]
fn a_small_commit_that_goes_through_has_no_skip_span() {
    assert!(skipped_reason(|_| {}, ON).is_empty());
}
