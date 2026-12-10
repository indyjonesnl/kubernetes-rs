//! Tracer provider for `--tracing-config-file`: W3C trace context, the
//! sampler, and a batching span processor with a pluggable exporter.
//!
//! Ported from `staging/src/k8s.io/component-base/tracing/utils.go`:
//! * `NewProvider` (:56-98): a nil config is a no-op provider; the sampler is
//!   `ParentBased(NeverSample)` unless `samplingRatePerMillion > 0`, then
//!   `ParentBased(TraceIDRatioBased(rate / 1e6))`; spans go through a batch
//!   span processor to the exporter;
//! * `Propagators` (:133): `TraceContext` (`traceparent` / `tracestate`).
//!   `Baggage` is not propagated yet: tracked in a follow-up issue.
//!
//! The OpenTelemetry SDK semantics that `NewProvider` relies on are ported by
//! hand rather than pulling the opentelemetry crates: `TraceIDRatioBased`
//! (`sdk/trace/sampling.go`: `traceIDUpperBound = fraction * 2^63`, sampled
//! when `trace_id[8..16] >> 1 < bound`), `ParentBased` (the parent's sampled
//! flag decides, local or remote), the W3C Trace Context parser
//! (`propagation/trace_context.go` `extract`: version `00` is exactly four
//! fields, higher versions may carry more, `ff` and all-zero ids are
//! invalid), and `BatchSpanProcessor` defaults (queue 2048, batch 512, 5s).
//! That keeps the idle footprint of the default (no tracing) configuration at
//! zero, as the Pi/homelab target requires.
//!
//! The OTLP gRPC exporter and the request filter that starts spans are
//! follow-up slices.

use async_trait::async_trait;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::sync::mpsc;

use crate::tracing_config::TracingConfiguration;

/// `BatchSpanProcessor` defaults (sdk/trace/batch_span_processor.go).
const MAX_QUEUE_SIZE: usize = 2048;
const MAX_EXPORT_BATCH_SIZE: usize = 512;
const BATCH_TIMEOUT: Duration = Duration::from_secs(5);

pub type TraceId = [u8; 16];
pub type SpanId = [u8; 8];

/// `trace.SpanContext`: the `sampled` trace flag is bit 0.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpanContext {
    pub trace_id: TraceId,
    pub span_id: SpanId,
    pub sampled: bool,
    /// Validated `tracestate` (`trace.TraceState.String()`), empty when absent.
    pub trace_state: String,
    /// The context arrived from another process.
    pub remote: bool,
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn unhex<const N: usize>(s: &str) -> Option<[u8; N]> {
    // lower-case hex only, exactly 2N digits (traceparent forbids upper case)
    if s.len() != N * 2 || !s.bytes().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f')) {
        return None;
    }
    let mut out = [0u8; N];
    for (i, o) in out.iter_mut().enumerate() {
        *o = u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).ok()?;
    }
    Some(out)
}

/// `trace.ParseTraceState` (otel `trace/tracestate.go`): validates every
/// list-member (W3C Trace Context key and value grammar, at most 32 members, no
/// duplicates) and returns the canonical `k=v,k=v` form. Any error rejects the
/// whole header.
fn parse_trace_state(ts: &str) -> Option<String> {
    let mut members: Vec<(&str, &str)> = Vec::new();
    for m in ts.split(',') {
        if m.is_empty() {
            continue;
        }
        let (key, val) = m.split_once('=')?;
        let key = key.trim_start_matches([' ', '\t']);
        let val = val.trim_end_matches([' ', '\t']);
        if !check_key(key) || !check_value(val) || members.iter().any(|(k, _)| *k == key) {
            return None;
        }
        members.push((key, val));
        if members.len() > 32 {
            return None;
        }
    }
    Some(
        members
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join(","),
    )
}

fn is_alpha_num(c: u8) -> bool {
    c.is_ascii_lowercase() || c.is_ascii_digit()
}

fn check_key_remain(key: &[u8]) -> bool {
    key.iter()
        .all(|&c| is_alpha_num(c) || matches!(c, b'_' | b'-' | b'*' | b'/'))
}

/// `simple-key` / `system-id`: lcalpha followed by at most `n` more chars.
fn check_key_part(key: &[u8], n: usize) -> bool {
    !key.is_empty()
        && key[1..].len() <= n
        && key[0].is_ascii_lowercase()
        && check_key_remain(&key[1..])
}

/// `tenant-id`: (lcalpha / DIGIT) followed by at most `n` more chars.
fn check_key_tenant(key: &[u8], n: usize) -> bool {
    !key.is_empty() && is_alpha_num(key[0]) && key[1..].len() <= n && check_key_remain(&key[1..])
}

fn check_key(key: &str) -> bool {
    match key.split_once('@') {
        None => check_key_part(key.as_bytes(), 255),
        Some((tenant, system)) => {
            check_key_tenant(tenant.as_bytes(), 240) && check_key_part(system.as_bytes(), 13)
        }
    }
}

/// `value = (0*255(chr)) nblk-chr`.
fn check_value(val: &str) -> bool {
    let v = val.as_bytes();
    let n = v.len();
    if n == 0 || n > 256 {
        return false;
    }
    let chr = |c: u8| (0x20..=0x7e).contains(&c) && c != b',' && c != b'=';
    let last = |c: u8| (0x21..=0x7e).contains(&c) && c != b',' && c != b'=';
    v[..n - 1].iter().all(|&c| chr(c)) && last(v[n - 1])
}

impl SpanContext {
    /// `TraceContext.Extract` (propagation/trace_context.go): the remote parent
    /// of a request from its `traceparent` (and `tracestate`) headers.
    pub fn from_headers(traceparent: Option<&str>, tracestate: Option<&str>) -> Option<Self> {
        let h = traceparent?;
        let parts: Vec<&str> = h.split('-').collect();
        if parts.len() < 4 {
            return None;
        }
        let version: [u8; 1] = unhex(parts[0])?;
        if version[0] == 0xff {
            return None;
        }
        // Version 00 is exactly four fields; later versions may append more.
        if version[0] == 0 && parts.len() != 4 {
            return None;
        }
        let trace_id: TraceId = unhex(parts[1])?;
        let span_id: SpanId = unhex(parts[2])?;
        let flags: [u8; 1] = unhex(parts[3])?;
        // version 0 does not allow other flags (trace_context.go: `opts[0] > 2`)
        if version[0] == 0 && flags[0] > 2 {
            return None;
        }
        if trace_id == [0; 16] || span_id == [0; 8] {
            return None;
        }
        Some(Self {
            trace_id,
            span_id,
            // only the sampled bit is kept (`& trace.FlagsSampled`)
            sampled: flags[0] & 1 == 1,
            // failure to parse tracestate MUST NOT affect traceparent: it is
            // dropped (`scc.TraceState, _ = trace.ParseTraceState(...)`).
            trace_state: parse_trace_state(tracestate.unwrap_or("")).unwrap_or_default(),
            remote: true,
        })
    }

    /// `TraceContext.Inject`: the `tracestate` header, set only when non-empty
    /// (`if ts := sc.TraceState().String(); ts != ""`).
    pub fn tracestate(&self) -> Option<&str> {
        (!self.trace_state.is_empty()).then_some(self.trace_state.as_str())
    }

    /// `TraceContext.Inject`: the `traceparent` value (always version `00`).
    pub fn traceparent(&self) -> String {
        format!(
            "00-{}-{}-{}",
            hex(&self.trace_id),
            hex(&self.span_id),
            if self.sampled { "01" } else { "00" }
        )
    }
}

/// `sdktrace.Sampler` as `NewProvider` composes it.
#[derive(Debug, Clone, PartialEq)]
pub enum Sampler {
    /// `NeverSample`.
    Never,
    /// `TraceIDRatioBased(fraction)`.
    TraceIdRatio(f64),
}

impl Sampler {
    fn root_decision(&self, trace_id: &TraceId) -> bool {
        match self {
            Sampler::Never => false,
            Sampler::TraceIdRatio(f) if *f >= 1.0 => true,
            Sampler::TraceIdRatio(f) if *f <= 0.0 => false,
            Sampler::TraceIdRatio(f) => {
                // `traceIDUpperBound = uint64(fraction * (1 << 63))`
                let bound = (*f * (1u64 << 63) as f64) as u64;
                let x = u64::from_be_bytes(trace_id[8..16].try_into().unwrap()) >> 1;
                x < bound
            }
        }
    }

    /// `ParentBased(root)`: a parent (local or remote) decides by its sampled
    /// flag; without one the root sampler decides.
    pub fn should_sample(&self, parent: Option<&SpanContext>, trace_id: &TraceId) -> bool {
        match parent {
            Some(p) => p.sampled,
            None => self.root_decision(trace_id),
        }
    }
}

/// An ended span, as handed to the exporter (`sdktrace.ReadOnlySpan`).
#[derive(Debug, Clone)]
pub struct SpanData {
    pub name: String,
    pub context: SpanContext,
    pub parent_span_id: Option<SpanId>,
    pub start: SystemTime,
    pub end: SystemTime,
    pub attributes: Vec<(String, String)>,
}

/// `sdktrace.SpanExporter`.
#[async_trait]
pub trait SpanExporter: Send + Sync {
    async fn export(&self, spans: Vec<SpanData>) -> Result<(), String>;
}

enum Msg {
    Span(Box<SpanData>),
    Flush(tokio::sync::oneshot::Sender<()>),
}

struct Active {
    sampler: Sampler,
    tx: mpsc::Sender<Msg>,
}

/// `tracing.TracerProvider`: either a no-op (the default, nothing allocated)
/// or a sampler plus a batch span processor.
#[derive(Clone)]
pub struct TracerProvider {
    active: Option<Arc<Active>>,
}

/// A started span. Dropping or [`Span::end`]ing a sampled span queues it for
/// export; an unsampled span only carries its context for propagation.
pub struct Span {
    context: SpanContext,
    parent_span_id: Option<SpanId>,
    name: String,
    start: SystemTime,
    attributes: Vec<(String, String)>,
    tx: Option<mpsc::Sender<Msg>>,
}

impl TracerProvider {
    /// `NewNoopTracerProvider`.
    pub fn noop() -> Self {
        Self { active: None }
    }

    /// `NewProvider` (utils.go:56): `None` config is a no-op provider. Must be
    /// called inside a tokio runtime (the batch processor is a task).
    pub fn new(cfg: Option<&TracingConfiguration>, exporter: Arc<dyn SpanExporter>) -> Self {
        let Some(cfg) = cfg else {
            return Self::noop();
        };
        // sampler respects the parent span's sampling decision or otherwise
        // never samples; with a rate, sample that fraction of new traces.
        let sampler = match cfg.sampling_rate_per_million {
            Some(r) if r > 0 => Sampler::TraceIdRatio(r as f64 / 1_000_000.0),
            _ => Sampler::Never,
        };
        let (tx, rx) = mpsc::channel(MAX_QUEUE_SIZE);
        tokio::spawn(batch_processor(rx, exporter));
        Self {
            active: Some(Arc::new(Active { sampler, tx })),
        }
    }

    /// Start a span under `parent` (a remote or local context). With a no-op
    /// provider the parent's context still passes through, like otelhttp does
    /// with a Noop provider ("context propagation" passthrough).
    pub fn start_span(
        &self,
        name: &str,
        parent: Option<&SpanContext>,
        attributes: Vec<(String, String)>,
    ) -> Span {
        // The no-op tracer (`trace/noop` `Tracer.Start`) never mints an
        // identity: a parent's span context is returned as it is, no parent
        // gives the empty (invalid) context.
        if self.active.is_none() {
            return Span {
                context: parent.cloned().unwrap_or(SpanContext {
                    trace_id: [0; 16],
                    span_id: [0; 8],
                    sampled: false,
                    trace_state: String::new(),
                    remote: false,
                }),
                parent_span_id: None,
                name: String::new(),
                start: SystemTime::now(),
                attributes: Vec::new(),
                tx: None,
            };
        }
        let span_id: SpanId = rand::random();
        let trace_id: TraceId = parent.map_or_else(rand::random, |p| p.trace_id);
        let (sampled, tx) = match &self.active {
            Some(a) => (
                a.sampler.should_sample(parent, &trace_id),
                Some(a.tx.clone()),
            ),
            None => (parent.is_some_and(|p| p.sampled), None),
        };
        Span {
            context: SpanContext {
                trace_id,
                span_id,
                sampled,
                trace_state: parent.map(|p| p.trace_state.clone()).unwrap_or_default(),
                remote: false,
            },
            parent_span_id: parent.map(|p| p.span_id),
            name: name.to_string(),
            start: SystemTime::now(),
            attributes,
            // an unsampled span never needs the queue
            tx: if sampled { tx } else { None },
        }
    }

    /// `Shutdown`: flush every queued span through the exporter.
    pub async fn shutdown(&self) {
        if let Some(a) = &self.active {
            let (done, wait) = tokio::sync::oneshot::channel();
            if a.tx.send(Msg::Flush(done)).await.is_ok() {
                let _ = wait.await;
            }
        }
    }
}

impl Span {
    pub fn context(&self) -> &SpanContext {
        &self.context
    }

    pub fn set_attribute(&mut self, key: &str, value: &str) {
        if self.tx.is_some() {
            self.attributes.push((key.to_string(), value.to_string()));
        }
    }

    pub fn end(mut self) {
        self.finish();
    }

    fn finish(&mut self) {
        if let Some(tx) = self.tx.take() {
            let data = SpanData {
                name: std::mem::take(&mut self.name),
                context: self.context.clone(),
                parent_span_id: self.parent_span_id,
                start: self.start,
                end: SystemTime::now(),
                attributes: std::mem::take(&mut self.attributes),
            };
            // `BatchSpanProcessor` drops spans when the queue is full.
            let _ = tx.try_send(Msg::Span(Box::new(data)));
        }
    }
}

impl Drop for Span {
    fn drop(&mut self) {
        self.finish();
    }
}

/// `BatchSpanProcessor`: export on a full batch, every `BATCH_TIMEOUT`, and
/// on shutdown.
async fn batch_processor(mut rx: mpsc::Receiver<Msg>, exporter: Arc<dyn SpanExporter>) {
    let mut batch: Vec<SpanData> = Vec::new();
    let mut tick = tokio::time::interval(BATCH_TIMEOUT);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    tick.tick().await;
    loop {
        tokio::select! {
            msg = rx.recv() => match msg {
                Some(Msg::Span(s)) => {
                    batch.push(*s);
                    if batch.len() >= MAX_EXPORT_BATCH_SIZE {
                        export(&exporter, &mut batch).await;
                    }
                }
                Some(Msg::Flush(done)) => {
                    export(&exporter, &mut batch).await;
                    let _ = done.send(());
                }
                None => {
                    export(&exporter, &mut batch).await;
                    return;
                }
            },
            _ = tick.tick() => export(&exporter, &mut batch).await,
        }
    }
}

async fn export(exporter: &Arc<dyn SpanExporter>, batch: &mut Vec<SpanData>) {
    if batch.is_empty() {
        return;
    }
    let spans = std::mem::take(batch);
    if let Err(e) = exporter.export(spans).await {
        // `otel.Handle(err)`: exporter errors are logged, spans are dropped.
        tracing::warn!("tracing: exporting spans: {e}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    struct Collect(Mutex<Vec<SpanData>>);

    #[async_trait]
    impl SpanExporter for Collect {
        async fn export(&self, spans: Vec<SpanData>) -> Result<(), String> {
            self.0.lock().unwrap().extend(spans);
            Ok(())
        }
    }

    const TP: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    #[test]
    fn traceparent_roundtrip_and_flags() {
        let c = SpanContext::from_headers(Some(TP), Some("a=b")).unwrap();
        assert!(c.sampled && c.remote);
        assert_eq!(c.trace_state, "a=b");
        assert_eq!(c.traceparent(), TP);
        let off = SpanContext::from_headers(Some(&TP.replace("-01", "-00")), None).unwrap();
        assert!(!off.sampled);
    }

    /// otel-go `TestExtractInvalidTraceContext`: version 00 flags above 2.
    #[test]
    fn version_zero_rejects_flags_above_two() {
        assert!(SpanContext::from_headers(Some(&TP.replace("-01", "-ff")), None).is_none());
        assert!(SpanContext::from_headers(Some(&TP.replace("-01", "-03")), None).is_none());
        assert!(SpanContext::from_headers(Some(&TP.replace("-01", "-02")), None).is_some());
        // a later version keeps only the sampled bit
        let c = SpanContext::from_headers(
            Some("01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-ff"),
            None,
        )
        .unwrap();
        assert!(c.sampled);
    }

    /// otel-go `TestTraceStateParse` shapes: invalid tracestate is dropped,
    /// traceparent stays valid, valid tracestate is re-emitted canonically.
    #[test]
    fn tracestate_is_validated_and_injected() {
        let c = SpanContext::from_headers(Some(TP), Some(" a=b ,,c@d=e ")).unwrap();
        assert_eq!(c.tracestate(), Some("a=b,c@d=e"));
        for bad in [
            "a",
            "A=b",
            "a=",
            "a=b,a=c",
            "a=b c=d,e",
            "a=b,=c",
            "1@x=y,z",
        ] {
            let c = SpanContext::from_headers(Some(TP), Some(bad)).unwrap();
            assert_eq!(c.tracestate(), None, "{bad}");
        }
        let many: Vec<String> = (0..33).map(|i| format!("k{i}=v")).collect();
        let c = SpanContext::from_headers(Some(TP), Some(&many.join(","))).unwrap();
        assert_eq!(c.tracestate(), None);
        assert!(
            SpanContext::from_headers(Some(TP), Some(&many[..32].join(",")))
                .unwrap()
                .tracestate()
                .is_some()
        );
    }

    /// W3C Trace Context level 1 / opentelemetry-go `TestExtractInvalidTraceContext`.
    #[test]
    fn invalid_traceparents_are_rejected() {
        for bad in [
            "",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7",
            "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
            "00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e473-00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra",
            "0-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        ] {
            assert!(
                SpanContext::from_headers(Some(bad), None).is_none(),
                "{bad}"
            );
        }
        assert!(SpanContext::from_headers(None, None).is_none());
        // a future version may carry extra fields
        assert!(SpanContext::from_headers(
            Some("01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra"),
            None
        )
        .is_some());
    }

    #[test]
    fn trace_id_ratio_matches_the_sdk_bound() {
        let s = Sampler::TraceIdRatio(0.5);
        // x = (id[8..16] >> 1); bound = 0.5 * 2^63 = 2^62
        let mut low = [0u8; 16];
        low[8..].copy_from_slice(&((1u64 << 63) - 2).to_be_bytes()); // x = 2^62 - 1
        let mut high = [0u8; 16];
        high[8..].copy_from_slice(&(1u64 << 63).to_be_bytes()); // x = 2^62
        assert!(s.should_sample(None, &low));
        assert!(!s.should_sample(None, &high));
        assert!(Sampler::TraceIdRatio(1.0).should_sample(None, &high));
        assert!(!Sampler::TraceIdRatio(0.0).should_sample(None, &low));
        assert!(!Sampler::Never.should_sample(None, &low));
    }

    #[test]
    fn parent_based_follows_the_parent() {
        let mut p = SpanContext::from_headers(Some(TP), None).unwrap();
        assert!(Sampler::Never.should_sample(Some(&p), &p.trace_id));
        p.sampled = false;
        assert!(!Sampler::TraceIdRatio(1.0).should_sample(Some(&p), &p.trace_id));
    }

    fn cfg(rate: Option<i32>) -> TracingConfiguration {
        TracingConfiguration {
            sampling_rate_per_million: rate,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn sampled_remote_parent_is_exported_even_without_a_rate() {
        let sink = Arc::new(Collect(Mutex::new(vec![])));
        let tp = TracerProvider::new(Some(&cfg(None)), sink.clone());
        let parent = SpanContext::from_headers(Some(TP), None).unwrap();
        let mut s = tp.start_span("GET /api/v1/pods", Some(&parent), vec![]);
        s.set_attribute("http.target", "/api/v1/pods");
        assert!(s.context().sampled);
        assert_eq!(s.context().trace_id, parent.trace_id);
        s.end();
        tp.shutdown().await;
        let got = sink.0.lock().unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].parent_span_id, Some(parent.span_id));
        assert_eq!(got[0].attributes[0].0, "http.target");
    }

    #[tokio::test]
    async fn unsampled_and_rootless_spans_are_not_exported() {
        let sink = Arc::new(Collect(Mutex::new(vec![])));
        let tp = TracerProvider::new(Some(&cfg(None)), sink.clone());
        // no parent and no rate: NeverSample
        tp.start_span("root", None, vec![]).end();
        let mut parent = SpanContext::from_headers(Some(TP), None).unwrap();
        parent.sampled = false;
        tp.start_span("child", Some(&parent), vec![]).end();
        tp.shutdown().await;
        assert!(sink.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn rate_of_a_million_samples_every_root() {
        let sink = Arc::new(Collect(Mutex::new(vec![])));
        let tp = TracerProvider::new(Some(&cfg(Some(1_000_000))), sink.clone());
        for _ in 0..3 {
            tp.start_span("root", None, vec![]).end();
        }
        tp.shutdown().await;
        assert_eq!(sink.0.lock().unwrap().len(), 3);
    }

    #[tokio::test]
    async fn noop_provider_still_passes_the_parent_through() {
        let tp = TracerProvider::new(None, Arc::new(Collect(Mutex::new(vec![]))));
        let parent = SpanContext::from_headers(Some(TP), None).unwrap();
        let s = tp.start_span("x", Some(&parent), vec![]);
        assert!(s.context().sampled);
        assert_eq!(s.context().trace_id, parent.trace_id);
        // no new identity is minted: the parent's span context is returned
        assert_eq!(s.context().span_id, parent.span_id);
        assert_eq!(s.context(), &parent);
        let none = tp.start_span("x", None, vec![]);
        assert_eq!(none.context().trace_id, [0; 16]);
        assert_eq!(none.context().span_id, [0; 8]);
        tp.shutdown().await;
    }
}
