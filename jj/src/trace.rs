//! Tracing of the jj operations the shims serve. It is a no-op unless an OTLP endpoint is set in the
//! standard `OTEL_*` variables. A span carries counts and sizes only, never paths or file contents.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::context::CommandContext;

use opentelemetry::trace::{
    Span as _, SpanContext, SpanId, TraceContextExt as _, TraceFlags, TraceId, TraceState,
    Tracer as _,
};
use opentelemetry::{Context, KeyValue};
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::transform::common::tonic::ResourceAttributesWithSchema;
use opentelemetry_proto::transform::trace::tonic::group_spans_by_resource_and_scope;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{SdkTracer, SdkTracerProvider, Span, SpanData, SpanProcessor};
use prost::Message as _;

/// Keeps finished spans in memory until `shutdown` hands them to the export mode.
#[derive(Debug, Clone, Default)]
struct Collector(Arc<Mutex<Vec<SpanData>>>);

impl SpanProcessor for Collector {
    fn on_start(&self, _span: &mut Span, _cx: &Context) {}

    fn on_end(&self, span: SpanData) {
        self.0.lock().unwrap().push(span);
    }

    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }

    fn shutdown_with_timeout(&self, _timeout: std::time::Duration) -> OTelSdkResult {
        Ok(())
    }
}

struct Frame {
    ctx: SpanContext,
    objects: AtomicU64,
    bytes: AtomicU64,
}

pub(crate) struct State {
    provider: Option<SdkTracerProvider>,
    spans: Collector,
    resource: Resource,
    tracer: Option<SdkTracer>,
    env_parent: Option<SpanContext>,
    stack: Mutex<Vec<Arc<Frame>>>,
    root: Mutex<Option<Span>>,
}

fn parse_traceparent(s: &str) -> Option<SpanContext> {
    let mut parts = s.trim().split('-');
    let (version, trace, span, flags) =
        (parts.next()?, parts.next()?, parts.next()?, parts.next()?);
    if version != "00" || trace.len() != 32 || span.len() != 16 || flags.len() != 2 {
        return None;
    }
    let trace = TraceId::from_hex(trace)
        .ok()
        .filter(|t| *t != TraceId::INVALID)?;
    let span = SpanId::from_hex(span)
        .ok()
        .filter(|s| *s != SpanId::INVALID)?;
    let flags = TraceFlags::new(u8::from_str_radix(flags, 16).ok()?);
    Some(SpanContext::new(
        trace,
        span,
        flags,
        true,
        TraceState::default(),
    ))
}

fn format_traceparent(c: &SpanContext) -> String {
    format!(
        "00-{}-{}-{:02x}",
        c.trace_id(),
        c.span_id(),
        c.trace_flags().to_u8()
    )
}

fn exporter_configured() -> bool {
    let set = |k: &str| std::env::var(k).is_ok_and(|v| !v.is_empty());
    !std::env::var("OTEL_SDK_DISABLED").is_ok_and(|v| v.eq_ignore_ascii_case("true"))
        && !std::env::var("OTEL_TRACES_EXPORTER").is_ok_and(|v| v == "none")
        && (set("OTEL_EXPORTER_OTLP_ENDPOINT") || set("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"))
}

fn resource() -> Resource {
    let mut resource = Resource::builder();
    if std::env::var_os("OTEL_SERVICE_NAME").is_none() {
        resource = resource.with_service_name("motte-jj");
    }
    resource.build()
}

static VERSION: std::sync::OnceLock<&'static str> = std::sync::OnceLock::new();

pub fn set_version(version: &'static str) {
    let _ = VERSION.set(version);
}

/// Starts tracing for this command. `TRACEPARENT` names the parent of the command span.
pub fn init(ctx: &CommandContext) {
    ctx.trace.get_or_init(|| {
        let env_parent = std::env::var("TRACEPARENT")
            .ok()
            .and_then(|v| parse_traceparent(&v));
        let spans = Collector::default();
        let resource = resource();
        let provider = exporter_configured().then(|| {
            SdkTracerProvider::builder()
                .with_resource(resource.clone())
                .with_span_processor(spans.clone())
                .build()
        });
        let tracer = provider.as_ref().map(|p| {
            use opentelemetry::trace::TracerProvider as _;
            p.tracer("motte-jj")
        });
        let mut stack = Vec::new();
        let mut root = None;
        if let Some(t) = &tracer {
            let cx = parent_context(env_parent.as_ref());
            let span = t.start_with_context("jj.command", &cx);
            stack.push(Arc::new(Frame {
                ctx: span.span_context().clone(),
                objects: AtomicU64::new(0),
                bytes: AtomicU64::new(0),
            }));
            root = Some(span);
        }
        State {
            provider,
            spans,
            resource,
            tracer,
            env_parent,
            stack: Mutex::new(stack),
            root: Mutex::new(root),
        }
    });
}

fn parent_context(parent: Option<&SpanContext>) -> Context {
    match parent {
        Some(p) => Context::new().with_remote_span_context(p.clone()),
        None => Context::new(),
    }
}

fn set_request_attributes(root: &mut Span, ctx: &CommandContext) {
    let seen = ctx.observed();
    if let Some(command) = ctx.command.get() {
        root.set_attribute(KeyValue::new("command", *command));
    }
    for (key, count) in [
        ("requests_get", seen.get),
        ("requests_getbatch", seen.getbatch),
        ("requests_walk", seen.walk),
        ("requests_whoami", seen.whoami),
        ("keep_hits", seen.keep_hits),
        ("keep_misses", seen.keep_misses),
    ] {
        root.set_attribute(KeyValue::new(key, count as i64));
    }
    root.set_attribute(KeyValue::new("keep", crate::keep::enabled()));
    root.set_attribute(KeyValue::new(
        "keep_used",
        seen.keep_hits + seen.keep_misses > 0,
    ));
    root.set_attribute(KeyValue::new(
        "resident",
        ctx.resident.load(Ordering::Relaxed),
    ));
    let failed = ctx
        .outcome
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .is_some_and(|o| o != "ok");
    if failed && let Some(class) = seen.error_class {
        root.set_attribute(KeyValue::new("error_class", class));
    }
}

/// Ends the command span and starts a detached export of the finished spans. It never waits for
/// the network.
pub fn shutdown(ctx: &Arc<CommandContext>) {
    let Some(st) = ctx.trace.get() else { return };
    if let Some(mut root) = st.root.lock().unwrap().take() {
        if let Some(f) = st.stack.lock().unwrap().first() {
            root.set_attribute(KeyValue::new(
                "objects",
                f.objects.load(Ordering::Relaxed) as i64,
            ));
            root.set_attribute(KeyValue::new(
                "bytes",
                f.bytes.load(Ordering::Relaxed) as i64,
            ));
        }
        let (extras, view) = ctx.store_counts();
        if let Some((entries, bytes)) = extras {
            root.set_attribute(KeyValue::new("extras_entries", entries as i64));
            root.set_attribute(KeyValue::new("extras_bytes", bytes as i64));
        }
        if let Some((local, remote)) = view {
            root.set_attribute(KeyValue::new("local_bookmarks", local as i64));
            root.set_attribute(KeyValue::new("remote_bookmarks", remote as i64));
        }
        if let Some(lines) = ctx.flushed_lines() {
            root.set_attribute(KeyValue::new("flushed_lines", lines as i64));
        }
        if let Some(outcome) = *ctx.outcome.lock().unwrap_or_else(|e| e.into_inner()) {
            root.set_attribute(KeyValue::new("outcome", outcome));
        }
        set_request_attributes(&mut root, ctx);
        if let Some(version) = VERSION.get() {
            root.set_attribute(KeyValue::new("jj_version", *version));
        }
        let marks = ctx.marks.lock().unwrap_or_else(|e| e.into_inner()).clone();
        for (key, from, to) in [
            ("init_us", "begin", "dispatch_start"),
            ("load_us", "workspace_load_start", "workspace_loaded"),
            ("op_resolve_us", "resolve_start", "resolve_done"),
            ("lock_us", "wc_lock_start", "wc_lock_done"),
        ] {
            if let (Some(a), Some(b)) = (marks.get(from), marks.get(to)) {
                root.set_attribute(KeyValue::new(
                    key,
                    b.saturating_duration_since(*a).as_micros() as i64,
                ));
            }
        }
        if let Some((step, ms)) = ctx.blocked() {
            root.set_attribute(KeyValue::new("blocked_step", step));
            root.set_attribute(KeyValue::new("blocked_ms", ms as i64));
        }
        root.end();
    }
    let spans = std::mem::take(&mut *st.spans.0.lock().unwrap());
    let spans_len = spans.len() as u64;
    if st.provider.is_some() && !spans.is_empty() {
        let request = ExportTraceServiceRequest {
            resource_spans: group_spans_by_resource_and_scope(
                spans,
                &ResourceAttributesWithSchema::from(&st.resource),
            ),
        };
        crate::trace_export::export(ctx, &request.encode_to_vec(), spans_len);
    }
}

/// The W3C `traceparent` for the next daemon request.
pub fn traceparent(ctx: &CommandContext) -> Option<String> {
    let st = ctx.trace.get()?;
    let top = st.stack.lock().unwrap().last().map(|f| f.ctx.clone());
    top.or_else(|| st.env_parent.clone())
        .map(|c| format_traceparent(&c))
}

/// Adds to the counts of the innermost open span.
pub fn count(ctx: &CommandContext, objects: u64, bytes: u64) {
    let Some(st) = ctx.trace.get() else { return };
    if let Some(f) = st.stack.lock().unwrap().last() {
        f.objects.fetch_add(objects, Ordering::Relaxed);
        f.bytes.fetch_add(bytes, Ordering::Relaxed);
    }
}

/// One jj operation. The span ends when the guard drops.
pub struct Op {
    span: Option<(Span, Arc<Frame>)>,
    ctx: Option<Arc<CommandContext>>,
}

pub fn span(name: &'static str) -> Op {
    match crate::context::try_current() {
        Some(ctx) => span_in(&ctx, name),
        None => Op {
            span: None,
            ctx: None,
        },
    }
}

pub fn small_skipped(ctx: &Arc<CommandContext>, reason: &'static str) {
    span_in(ctx, "jj.commit_small.skipped").set_str("reason", reason);
}

pub fn span_in(ctx: &Arc<CommandContext>, name: &'static str) -> Op {
    let Some(st) = ctx.trace.get() else {
        return Op {
            span: None,
            ctx: None,
        };
    };
    let Some(tracer) = &st.tracer else {
        return Op {
            span: None,
            ctx: None,
        };
    };
    let mut stack = st.stack.lock().unwrap();
    let parent = stack
        .last()
        .map(|f| f.ctx.clone())
        .or_else(|| st.env_parent.clone());
    let span = tracer.start_with_context(name, &parent_context(parent.as_ref()));
    let frame = Arc::new(Frame {
        ctx: span.span_context().clone(),
        objects: AtomicU64::new(0),
        bytes: AtomicU64::new(0),
    });
    stack.push(frame.clone());
    drop(stack);
    Op {
        span: Some((span, frame)),
        ctx: Some(ctx.clone()),
    }
}

impl Op {
    pub fn recording(&self) -> bool {
        self.span.as_ref().is_some_and(|(s, _)| s.is_recording())
    }

    pub fn set(&mut self, key: &'static str, value: i64) {
        if let Some((s, _)) = &mut self.span {
            s.set_attribute(KeyValue::new(key, value));
        }
    }

    pub fn set_str(&mut self, key: &'static str, value: &str) {
        if let Some((s, _)) = &mut self.span {
            s.set_attribute(KeyValue::new(key, value.to_owned()));
        }
    }
}

impl Drop for Op {
    fn drop(&mut self) {
        let Some((mut span, frame)) = self.span.take() else {
            return;
        };
        span.set_attribute(KeyValue::new(
            "objects",
            frame.objects.load(Ordering::Relaxed) as i64,
        ));
        span.set_attribute(KeyValue::new(
            "bytes",
            frame.bytes.load(Ordering::Relaxed) as i64,
        ));
        span.end();
        if let Some(st) = self.ctx.as_ref().and_then(|c| c.trace.get()) {
            let mut stack = st.stack.lock().unwrap();
            if let Some(i) = stack.iter().rposition(|f| Arc::ptr_eq(f, &frame)) {
                stack.remove(i);
            }
        }
    }
}
