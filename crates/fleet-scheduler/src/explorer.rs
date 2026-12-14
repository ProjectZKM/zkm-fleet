//! The public explorer: what the provers of the namespaces an operator lists
//! (`explorer.namespaces`) have done, on a listener of its own (`explorer.listen`), for anyone
//! and with no token. A prover is an app or batch of a listed namespace, found as it is added:
//! all of them but pod apps, removed ones and those the operator hides (`explorer.hide`).
//!
//! It answers GETs only, and only about what is listed: an app or batch of another namespace
//! is never shown nor counted. Each listed one shows by its label (`explorer.labels`), or its
//! own name without one; never by its namespace. Of a proof job it shows the app's label, the program, the proof
//! kind, state, cycles, times and attempts; never its owner, namespace, tag, client id, inputs,
//! outputs or error text. Of a batch run it shows the batch's label, a pseudonym for the run,
//! its state and times; never its id, owner, request, logs or error text. Of a prover it shows
//! its status and replicas now and what it has done: an app's from its live replicas and
//! deployments (so one that proves outside Fleet's proof jobs shows too) and its proof jobs, a
//! batch's from its runs. No machine, node or agent is ever shown, named or counted on its own,
//! nor the GPUs anything runs on: only a batch's GPU hours, the work its runs did.
//!
//! Anyone can ask, so what anyone can cost the database is capped, whatever they ask: an
//! answer is kept 10 s, and the answers not kept are made at most 2 at once and 10 a second
//! across all callers, each query in a read-only transaction that Postgres stops after 5 s.
//! Past the cap a caller gets the last answer kept for its question, however old, or a 503.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::{
    extract::{Path, Query, State},
    http::{header, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use parking_lot::Mutex;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::config::ExplorerConfig;
use crate::fleet::now_ms;
use crate::store::{AppRef, JobTotals, ProofJob, ProofJobState};
use crate::workloads::{Deployed, WorkloadController};
use fleet_proto::model::v1::{Job, NodeStatus};
use fleet_proto::models::kind_name;

const INDEX: &str = include_str!("../explorer/index.html");
const SCRIPT: &str = include_str!("../explorer/app.js");
const STYLE: &str = include_str!("../explorer/app.css");
const LOGO: &str = include_str!("../explorer/logo.svg");

const DAY_MS: u64 = 86_400_000;
/// Distinct answers kept at once; past it, only fresh ones stay and a new one is not kept.
const KEPT_MOST: usize = 512;
const PAGE: usize = 25;
const PAGE_MOST: usize = 100;
const DAYS_MOST: u64 = 90;

/// What answering anyone may cost.
#[derive(Clone, Copy)]
struct Limits {
    /// How long an answer is kept.
    keep: Duration,
    /// Answers made at once (each holds one of the store's connections, of 8).
    at_once: usize,
    /// Answers made a second, on average, across all callers.
    per_second: f64,
    /// How long a caller waits for its turn before it is told to come back.
    wait: Duration,
}

const LIMITS: Limits = Limits { keep: Duration::from_secs(10), at_once: 2, per_second: 10.0, wait: Duration::from_secs(2) };

struct Explorer {
    w: Arc<WorkloadController>,
    cfg: ExplorerConfig,
    /// Keys the runs' pseudonyms; derived from the cluster token (`names_key`).
    names: [u8; 32],
    limits: Limits,
    kept: Mutex<HashMap<String, (Instant, Value)>>,
    making: tokio::sync::Semaphore,
    /// Answers that may still be made now, and when that was last counted.
    budget: Mutex<(f64, Instant)>,
}

/// The key of the runs' pseudonyms: a secret only the scheduler holds, the same across its
/// restarts. A new cluster token gives every run a new pseudonym.
pub fn names_key(cluster_token: &str) -> [u8; 32] {
    Sha256::new().chain_update(b"zkm-fleet explorer prover names v1\0").chain_update(cluster_token.as_bytes()).finalize().into()
}

/// A listed app or batch as it is now: (its namespace's id, its name), and its shown name.
#[derive(Clone)]
struct Listed {
    key: AppRef,
    label: String,
}

pub fn router(w: Arc<WorkloadController>, cfg: ExplorerConfig, names: [u8; 32]) -> Router {
    limited(w, cfg, names, LIMITS)
}

fn limited(w: Arc<WorkloadController>, cfg: ExplorerConfig, names: [u8; 32], limits: Limits) -> Router {
    let state = Arc::new(Explorer {
        w, cfg, names, limits,
        kept: Mutex::new(HashMap::new()),
        making: tokio::sync::Semaphore::new(limits.at_once),
        budget: Mutex::new((limits.per_second, Instant::now())),
    });
    Router::new()
        .route("/", get(|| async { page("text/html; charset=utf-8", INDEX) }))
        .route("/app.js", get(|| async { page("text/javascript; charset=utf-8", SCRIPT) }))
        .route("/app.css", get(|| async { page("text/css; charset=utf-8", STYLE) }))
        .route("/logo.svg", get(|| async { page("image/svg+xml", LOGO) }))
        .route("/healthz", get(|| async { "ok" }))
        .route("/api/v1/summary", get(summary))
        .route("/api/v1/jobs", get(jobs))
        .route("/api/v1/jobs/:id", get(job))
        .route("/api/v1/provers", get(provers))
        .route("/api/v1/daily", get(daily))
        .with_state(state)
        .layer(axum::middleware::map_response(secure))
}

fn page(kind: &'static str, body: &'static str) -> Response {
    ([(header::CONTENT_TYPE, kind), (header::CACHE_CONTROL, "public, max-age=300")], body).into_response()
}

/// The page runs its own script, and Cloudflare Web Analytics' beacon when Cloudflare adds it
/// in front of the explorer; it loads nothing else from elsewhere but zkm.io's fonts.
async fn secure(mut r: Response) -> Response {
    let h = r.headers_mut();
    h.insert(header::CONTENT_SECURITY_POLICY, HeaderValue::from_static(
        "default-src 'none'; script-src 'self' https://static.cloudflareinsights.com; \
         style-src 'self' https://fonts.googleapis.com; font-src https://fonts.gstatic.com; \
         connect-src 'self' https://cloudflareinsights.com; img-src 'self'; \
         base-uri 'none'; form-action 'none'; frame-ancestors 'none'"));
    h.insert(header::X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    h.insert(header::REFERRER_POLICY, HeaderValue::from_static("no-referrer"));
    h.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    r
}

impl Explorer {
    /// The listed apps: those of the listed namespaces, in the configured order of namespaces.
    fn listed(&self) -> Vec<Listed> {
        self.detected().0
    }

    /// The listed batches: those of the listed namespaces, in the configured order of namespaces.
    fn listed_batches(&self) -> Vec<Listed> {
        self.detected().1
    }

    /// The apps and batches of the listed namespaces that exist, but hidden ones: each by its
    /// label, or else its own name. A name shown already, another's label, is not shown twice.
    fn detected(&self) -> (Vec<Listed>, Vec<Listed>) {
        let namespaces = self.w.fleet().namespaces();
        let (mut apps, mut batches, mut shown) = (Vec::new(), Vec::new(), BTreeSet::new());
        let labelled: BTreeSet<&str> = self.cfg.labels.values().map(String::as_str).collect();
        for reference in &self.cfg.namespaces {
            let Some(ns) = namespaces.iter().find(|n| n.name == *reference).or_else(|| namespaces.iter().find(|n| n.id == *reference)) else {
                continue;
            };
            let keys = |name: &str| [format!("{}/{name}", ns.name), format!("{}/{name}", ns.id)];
            for (name, batch) in self.w.workloads_of(&ns.id) {
                let keys = keys(&name);
                if keys.iter().any(|k| self.cfg.hide.contains(k)) {
                    continue;
                }
                let label = keys.iter().find_map(|k| self.cfg.labels.get(k));
                // An unlabelled one whose own name is another's label would show as that one.
                let taken = label.is_none() && labelled.contains(name.as_str());
                let label = label.cloned().unwrap_or_else(|| name.clone());
                if taken || !shown.insert(label.clone()) {
                    tracing::warn!(namespace = %ns.name, name, "explorer: a name shown twice is shown once");
                    continue;
                }
                let listed = Listed { label, key: (ns.id.clone(), name) };
                if batch { batches.push(listed) } else { apps.push(listed) }
            }
        }
        (apps, batches)
    }

    /// The listed batches' runs that are shown, each with its batch's label.
    fn runs(&self, batches: &[Listed]) -> Vec<(String, Job)> {
        let refs: Vec<AppRef> = batches.iter().map(|l| l.key.clone()).collect();
        self.w.batch_jobs(&refs).into_iter().filter(|j| run_state(j).is_some()).filter_map(|j| {
            let label = batches.iter().find(|l| l.key.0 == j.namespace && l.key.1 == j.batch)?.label.clone();
            Some((label, j))
        }).collect()
    }

    /// A run's public id: a keyed pseudonym, since its own id is the submitter's choice.
    fn run_id(&self, j: &Job) -> String {
        let digest = Sha256::new().chain_update(self.names).chain_update(b"run\0").chain_update(j.id.as_bytes()).finalize();
        format!("run-{}", &hex::encode(digest)[..12])
    }

    fn run_value(&self, label: &str, j: &Job) -> Value {
        let (created, started, finished) = (ms(j.submitted_at()), ms(j.started_at()), ms(j.finished_at()));
        json!({
            "id": self.run_id(j),
            "type": "run",
            "prover": label,
            "state": run_state(j),
            "created_ms": created,
            "started_ms": started,
            "finished_ms": finished,
            "run_ms": started.zip(finished).map(|(s, f)| f.saturating_sub(s)),
        })
    }

    /// The answer kept for `key` while it is fresh, else `make`'s, kept, within the limits:
    /// past them, the last answer kept for `key` however old, or a 503.
    async fn kept<F, Fut>(&self, key: String, make: F) -> Response
    where F: FnOnce() -> Fut, Fut: std::future::Future<Output = anyhow::Result<Value>> {
        let kept = |fresh: bool| self.kept.lock().get(&key)
            .filter(|(at, _)| !fresh || at.elapsed() < self.limits.keep).map(|(_, v)| v.clone());
        if let Some(v) = kept(true) {
            return respond(v);
        }
        let busy = || match kept(false) {
            Some(v) => respond(v),
            None => ([(header::RETRY_AFTER, "2")], unavailable("the explorer is busy: try again shortly")).into_response(),
        };
        if !self.spend() {
            return busy();
        }
        let Ok(Ok(_turn)) = tokio::time::timeout(self.limits.wait, self.making.acquire()).await else {
            return busy();
        };
        // Another caller may have made it while this one waited.
        if let Some(v) = kept(true) {
            return respond(v);
        }
        match make().await {
            Ok(v) => {
                let mut kept = self.kept.lock();
                if kept.len() >= KEPT_MOST {
                    let keep = self.limits.keep;
                    kept.retain(|_, (at, _)| at.elapsed() < keep);
                }
                if kept.len() < KEPT_MOST {
                    kept.insert(key, (Instant::now(), v.clone()));
                }
                drop(kept);
                respond(v)
            }
            Err(e) => {
                tracing::warn!("explorer: {e:#}");
                unavailable("the explorer cannot answer now")
            }
        }
    }

    /// Takes one answer from the budget, which refills at `per_second` up to one second's.
    fn spend(&self) -> bool {
        let mut b = self.budget.lock();
        let now = Instant::now();
        let rate = self.limits.per_second;
        b.0 = (b.0 + now.duration_since(b.1).as_secs_f64() * rate).min(rate.max(1.0));
        b.1 = now;
        if b.0 < 1.0 {
            return false;
        }
        b.0 -= 1.0;
        true
    }

    /// The machine a proof replica runs on, by its agent's name: never shown, only to tell
    /// an app's replicas from its deployments on the same machine.
    fn agent(&self, node: &str, machine: &str) -> String {
        self.w.machine_name(Some(node), Some(machine).filter(|m| !m.is_empty())).unwrap_or_else(|| node.to_owned())
    }

    fn proof_value(&self, j: &ProofJob, label: &str) -> Value {
        let proven = j.state() == ProofJobState::Succeeded;
        json!({
            "id": j.id,
            "type": "proof",
            "prover": label,
            "program": j.elf_id,
            "kind": kind_name(j.kind()),
            "state": public_state(j.state()),
            "failure": (j.state() == ProofJobState::Failed).then(|| j.failure_name()).flatten(),
            "attempts": j.attempts,
            // Proved and reported by its app: Fleet never ran or verified it.
            "reported": j.reported_by.is_some(),
            "ziren": j.zkm_version,
            "cycles": proven.then_some(j.cycles),
            "prove_ms": proven.then_some(j.prove_ms),
            "created_ms": j.created_ms,
            "started_ms": j.started_ms,
            "finished_ms": j.finished_ms,
        })
    }

    /// The provers: each listed app, then each listed batch, in the configured order. An app's
    /// from its live proof replicas and deployments now and its proof jobs (`all` of them, and
    /// those of the last `day`); a batch's from its `runs`, those that ended since `since` for
    /// the last day's.
    fn provers(&self, listed: &[Listed], batches: &[Listed], all: &JobTotals, day: &JobTotals, runs: &[(String, Job)], since: u64) -> Vec<Value> {
        let refs: Vec<AppRef> = listed.iter().map(|l| l.key.clone()).collect();
        let mut shown = self.app_provers(listed, &self.w.fleet().status().nodes, all, day, &self.w.deployed(&refs));
        let now = now_ms();
        shown.extend(batches.iter().map(|b| batch_prover(&b.label, runs, since, now)));
        shown
    }

    /// The listed apps as provers. One counts only its own replicas and deployments: what
    /// else runs beside them is never shown, nor counted.
    fn app_provers(&self, listed: &[Listed], nodes: &[NodeStatus], all: &JobTotals, day: &JobTotals, deployed: &[Deployed]) -> Vec<Value> {
        listed.iter().map(|l| {
            let key = crate::placement::app_key(&l.key.0, &l.key.1);
            let replicas: Vec<&NodeStatus> = nodes.iter().filter(|n| n.app.as_deref() == Some(key.as_str())).collect();
            // The machines its live replicas run on: its deployment there is those replicas.
            let on: BTreeSet<String> = replicas.iter().map(|n| self.agent(&n.name, &n.machine)).collect();
            // Its deployments no live replica stands for: an app that proves outside Fleet's
            // proof jobs, or whose replica is not reporting.
            let others: Vec<&Deployed> = deployed.iter()
                .filter(|d| (&d.namespace, &d.app) == (&l.key.0, &l.key.1) && d.state != "offline" && !on.contains(&d.worker))
                .collect();
            let count = replicas.len() + others.len();
            let status = if count == 0 { "offline" }
                else if replicas.iter().any(|n| n.busy.is_some()) { "proving" }
                else if others.iter().any(|d| d.state == "running") { "running" }
                else if others.is_empty() && replicas.iter().all(|n| n.draining) { "draining" }
                else if replicas.iter().any(|n| n.ready) { "idle" }
                else { "starting" };
            let find = |t: &JobTotals| t.apps.iter().find(|a| (&a.namespace, &a.app) == (&l.key.0, &l.key.1)).cloned();
            let (t, d) = (find(all), find(day));
            // Proof figures only for an app with proof jobs or replicas: the others prove
            // outside Fleet's proof jobs.
            let proves = t.is_some() || !replicas.is_empty();
            let (t, d) = (t.unwrap_or_default(), d.unwrap_or_default());
            let figure = |v: u64| if proves { json!(v) } else { Value::Null };
            let ended = t.proofs + t.failed;
            // The Ziren release its live replicas prove with, as their SDK reports it, and those
            // its reported proofs of the last day name.
            let ziren: BTreeSet<&str> = replicas.iter().map(|n| n.zkm_version.as_str()).filter(|v| !v.is_empty())
                .chain(d.ziren.iter().map(String::as_str)).collect();
            let ziren = (!ziren.is_empty()).then(|| ziren.into_iter().collect::<Vec<_>>().join(", "));
            json!({
                "name": l.label, "kind": "app", "status": status, "replicas": count, "ziren": ziren,
                "done": figure(t.proofs), "done_24h": figure(d.proofs), "failed": figure(t.failed),
                "success_rate": (ended > 0).then(|| t.proofs as f64 / ended as f64),
                "mean_ms": (t.proofs > 0).then(|| t.prove_ms / t.proofs),
                "cycles": figure(t.cycles), "gpu_hours": Value::Null,
            })
        }).collect()
    }
}

/// A listed batch as a prover: its running runs now, all its shown runs, and those that ended
/// since `since`.
fn batch_prover(label: &str, runs: &[(String, Job)], since: u64, now: u64) -> Value {
    let mine: Vec<&Job> = runs.iter().filter(|(l, _)| l == label).map(|(_, j)| j).collect();
    let running: Vec<&&Job> = mine.iter().filter(|j| run_state(j) == Some("running")).collect();
    let succeeded: Vec<u64> = mine.iter().filter(|j| run_state(j) == Some("succeeded"))
        .filter_map(|j| ms(j.started_at()).zip(ms(j.finished_at())).map(|(s, f)| f.saturating_sub(s))).collect();
    let failed = mine.iter().filter(|j| run_state(j) == Some("failed")).count();
    let done_24h = mine.iter().filter(|j| run_state(j) == Some("succeeded") && ms(j.finished_at()).is_some_and(|f| f >= since)).count();
    let status = if !running.is_empty() { "running" }
        else if mine.iter().any(|j| run_state(j) == Some("queued")) { "queued" } else { "idle" };
    let judged = succeeded.len() + failed;
    let gpu_ms = total(mine.iter().map(|j| gpu_ms(j, now)));
    json!({
        "name": label, "kind": "batch", "status": status, "ziren": Value::Null,
        "replicas": running.len(),
        "done": succeeded.len(), "done_24h": done_24h, "failed": failed,
        "success_rate": (judged > 0).then(|| succeeded.len() as f64 / judged as f64),
        "mean_ms": (!succeeded.is_empty()).then(|| succeeded.iter().sum::<u64>() / succeeded.len() as u64),
        "cycles": Value::Null, "gpu_hours": (gpu_ms / 3_600_000.0 * 10.0).round() / 10.0,
    })
}

/// The sum of `values`, 0 for none: `Iterator::sum` of no floats is -0, which shows as "-0".
fn total(values: impl Iterator<Item = f64>) -> f64 {
    values.fold(0.0, |sum, v| sum + v)
}

fn ms(secs: Option<f64>) -> Option<u64> {
    secs.filter(|s| *s >= 0.0).map(|s| (s * 1000.0) as u64)
}

/// A batch run's state as the page names it; `None`: it is not shown, since it ended without
/// ever running (refused, or cancelled while queued).
fn run_state(j: &Job) -> Option<&'static str> {
    let ran = j.started_at().is_some();
    match j.state() {
        "succeeded" => Some("succeeded"),
        "failed" | "lost" | "cancelled" if !ran => None,
        "failed" | "lost" => Some("failed"),
        "cancelled" => Some("cancelled"),
        "running" => Some("running"),
        _ if ran => Some("running"),
        _ => Some("queued"),
    }
}

/// The GPU time a run has used: from its start to its finish, or to `now` while it runs. An
/// ended run that never recorded its finish (a `lost` one) counts none, since when it stopped
/// using its GPUs is unknown.
fn gpu_ms(j: &Job, now: u64) -> f64 {
    let Some(start) = ms(j.started_at()) else { return 0.0 };
    let end = match ms(j.finished_at()) {
        Some(finish) => finish,
        None if run_state(j) == Some("running") => now,
        None => return 0.0,
    };
    j.gpus() * end.saturating_sub(start) as f64
}

/// The states a job shows in, proofs and runs alike; a proof is never `cancelled`.
const RUN_STATES: [&str; 5] = ["queued", "running", "succeeded", "failed", "cancelled"];

/// A job's state as the page names it.
fn public_state(s: ProofJobState) -> &'static str {
    match s {
        ProofJobState::Queued => "queued",
        ProofJobState::Running => "running",
        ProofJobState::Succeeded => "succeeded",
        ProofJobState::Failed => "failed",
    }
}

fn state_named(s: &str) -> Option<ProofJobState> {
    [ProofJobState::Queued, ProofJobState::Running, ProofJobState::Succeeded, ProofJobState::Failed]
        .into_iter().find(|v| public_state(*v) == s)
}

/// An answer; a `null` one is a 404: what the page asked for is not there, or not shown.
fn respond(v: Value) -> Response {
    if v.is_null() {
        return (StatusCode::NOT_FOUND, Json(json!({"error": "no such proof"}))).into_response();
    }
    ([(header::CACHE_CONTROL, "public, max-age=10")], Json(v)).into_response()
}

fn unavailable(msg: &str) -> Response {
    (StatusCode::SERVICE_UNAVAILABLE, Json(json!({"error": msg}))).into_response()
}

fn refused(msg: &str) -> Response {
    (StatusCode::BAD_REQUEST, Json(json!({"error": msg}))).into_response()
}

async fn summary(State(e): State<Arc<Explorer>>) -> Response {
    e.clone().kept("summary".into(), || async move {
        let listed = e.listed();
        let refs: Vec<AppRef> = listed.iter().map(|l| l.key.clone()).collect();
        let since = now_ms().saturating_sub(DAY_MS);
        let store = &e.w.fleet().store;
        let all = store.job_totals(&refs, 0).await?;
        let day = store.job_totals(&refs, since).await?;
        // The listed batches' runs, read once for both their totals and the provers.
        let batches = e.listed_batches();
        let runs = e.runs(&batches);
        let provers = e.provers(&listed, &batches, &all, &day, &runs, since);
        let find = |t: &crate::store::JobTotals, l: &Listed| t.apps.iter()
            .find(|a| a.namespace == l.key.0 && a.app == l.key.1).cloned().unwrap_or_default();
        let apps: Vec<Value> = listed.iter().map(|l| {
            let (a, d) = (find(&all, l), find(&day, l));
            json!({"label": l.label, "proofs": a.proofs, "failed": a.failed, "active": a.active, "cycles": a.cycles,
                "programs": a.programs, "proofs_24h": d.proofs, "failed_24h": d.failed, "cycles_24h": d.cycles})
        }).collect();
        let sum = |t: &crate::store::JobTotals, f: fn(&crate::store::AppTotals) -> u64| t.apps.iter().map(f).sum::<u64>();
        let online: Vec<&Value> = provers.iter().filter(|p| p["status"] != "offline").collect();
        let batch = |label: &str| {
            let mine: Vec<&Job> = runs.iter().filter(|(l, _)| l == label).map(|(_, j)| j).collect();
            let count = |state: &str| mine.iter().filter(|j| run_state(j) == Some(state)).count();
            let now = now_ms();
            let gpu_ms = total(mine.iter().map(|j| gpu_ms(j, now)));
            json!({"label": label, "runs": mine.len(), "succeeded": count("succeeded"), "failed": count("failed"),
                "active": count("queued") + count("running"),
                "runs_24h": mine.iter().filter(|j| ms(j.submitted_at()).is_some_and(|c| c >= since)).count(),
                "gpu_hours": (gpu_ms / 3_600_000.0 * 10.0).round() / 10.0})
        };
        Ok(json!({
            "title": e.cfg.title.as_deref().unwrap_or("Prover Explorer"),
            "apps": apps,
            "proofs": sum(&all, |a| a.proofs), "cycles": sum(&all, |a| a.cycles), "programs": all.programs(),
            "active": sum(&all, |a| a.active),
            "proofs_24h": sum(&day, |a| a.proofs), "failed_24h": sum(&day, |a| a.failed), "cycles_24h": sum(&day, |a| a.cycles),
            "provers": provers.len(), "provers_online": online.len(),
            "batches": batches.iter().map(|b| batch(&b.label)).collect::<Vec<_>>(),
            "runs": runs.len(),
            "runs_24h": runs.iter().filter(|(_, j)| ms(j.submitted_at()).is_some_and(|c| c >= since)).count(),
            "at_ms": now_ms(),
        }))
    }).await
}

/// The listed provers' newest jobs, proofs and runs alike: of `prover` (a label), in `state` and
/// of `program` (a proof's; a run has none) if given, older than the `before` cursor (`created_ms.id`).
async fn jobs(State(e): State<Arc<Explorer>>, Query(q): Query<BTreeMap<String, String>>) -> Response {
    let (listed, batches) = (e.listed(), e.listed_batches());
    let (apps, batches): (Vec<Listed>, Vec<Listed>) = match q.get("prover").filter(|p| !p.is_empty()) {
        Some(label) => {
            let pick = |from: &[Listed]| from.iter().filter(|l| &l.label == label).map(Listed::clone).collect::<Vec<_>>();
            let (a, b) = (pick(&listed), pick(&batches));
            if a.is_empty() && b.is_empty() {
                return refused("no such prover");
            }
            (a, b)
        }
        None => (listed, batches),
    };
    let state = match q.get("state").filter(|s| !s.is_empty()) {
        Some(s) => match RUN_STATES.iter().find(|v| *v == s) {
            Some(s) => Some(*s),
            None => return refused("state is one of queued, running, succeeded, failed and cancelled"),
        },
        None => None,
    };
    let before = match q.get("before").filter(|b| !b.is_empty()) {
        Some(b) => match b.split_once('.').and_then(|(ms, id)| Some((ms.parse::<u64>().ok()?, id)))
            .filter(|(_, id)| id.len() <= 64 && fleet_proto::artifacts::is_safe_id(id)) {
            Some((ms, id)) => Some((ms, id.to_owned())),
            None => return refused("before is the next cursor of an earlier page"),
        },
        None => None,
    };
    let program = match q.get("program").filter(|p| !p.is_empty()) {
        Some(p) if p.len() <= 64 => Some(p.clone()),
        Some(_) => return refused("program is one of the summary's programs"),
        None => None,
    };
    let limit = q.get("limit").and_then(|n| n.parse::<usize>().ok()).unwrap_or(PAGE).clamp(1, PAGE_MOST);
    let key = format!("jobs {:?} {:?} {:?} {:?} {limit}", q.get("prover"), state, program, before);
    e.clone().kept(key, || async move {
        // A page of each, merged: the newest `limit` of both are among them.
        let mut shown: Vec<Value> = match program {
            Some(_) => Vec::new(),
            None => e.runs(&batches).iter().map(|(label, j)| e.run_value(label, j)).collect(),
        };
        // A run's state has no proof's counterpart: a cancelled proof job is not shown.
        let proof_state = match state {
            Some(s) => state_named(s).map(Some),
            None => Some(None),
        };
        if let (false, Some(proof_state)) = (apps.is_empty(), proof_state) {
            let refs: Vec<AppRef> = apps.iter().map(|l| l.key.clone()).collect();
            let label = |j: &ProofJob| apps.iter().find(|l| l.key.0 == j.namespace && l.key.1 == j.app).map(|l| l.label.as_str()).unwrap_or("");
            shown.extend(e.w.fleet().store.job_page(&refs, proof_state, program.as_deref(), before.clone(), limit).await?
                .iter().map(|j| e.proof_value(j, label(j))));
        }
        let (page, next) = job_page(shown, state, before, limit);
        Ok(json!({"jobs": page, "next": next}))
    }).await
}

/// One page of jobs, newest first: those in `state`, older than `before`, and the next page's
/// cursor when there may be one.
fn job_page(mut jobs: Vec<Value>, state: Option<&str>, before: Option<(u64, String)>, limit: usize) -> (Vec<Value>, Option<String>) {
    let at = |v: &Value| (v["created_ms"].as_u64().unwrap_or(0), v["id"].as_str().unwrap_or("").to_owned());
    jobs.retain(|v| state.is_none_or(|s| v["state"] == s) && before.as_ref().is_none_or(|b| at(v) < *b));
    jobs.sort_by_key(|v| std::cmp::Reverse(at(v)));
    jobs.truncate(limit);
    let next = (jobs.len() == limit).then(|| jobs.last().map(|v| { let (c, id) = at(v); format!("{c}.{id}") })).flatten();
    (jobs, next)
}

/// One job: a run by its pseudonym (`run-…`), else a proof by its id.
async fn job(State(e): State<Arc<Explorer>>, Path(id): Path<String>) -> Response {
    if !fleet_proto::artifacts::is_safe_id(&id) {
        return (StatusCode::NOT_FOUND, Json(json!({"error": "no such job"}))).into_response();
    }
    e.clone().kept(format!("job {id}"), || async move {
        if id.starts_with("run-") {
            let found = e.runs(&e.listed_batches()).iter().find(|(_, j)| e.run_id(j) == id).map(|(label, j)| e.run_value(label, j));
            return Ok(found.unwrap_or(Value::Null));
        }
        let listed = e.listed();
        let found = e.w.fleet().store.get(&id).await?.and_then(|j| {
            let l = listed.iter().find(|l| l.key.0 == j.namespace && l.key.1 == j.app)?;
            (!(j.state() == ProofJobState::Failed && j.attempts == 0)).then(|| e.proof_value(&j, &l.label))
        });
        Ok(found.unwrap_or(Value::Null))
    }).await
}

async fn provers(State(e): State<Arc<Explorer>>) -> Response {
    e.clone().kept("provers".into(), || async move {
        let (listed, batches) = (e.listed(), e.listed_batches());
        let refs: Vec<AppRef> = listed.iter().map(|l| l.key.clone()).collect();
        let since = now_ms().saturating_sub(DAY_MS);
        let store = &e.w.fleet().store;
        let (all, day) = (store.job_totals(&refs, 0).await?, store.job_totals(&refs, since).await?);
        Ok(json!({"provers": e.provers(&listed, &batches, &all, &day, &e.runs(&batches), since)}))
    }).await
}

async fn daily(State(e): State<Arc<Explorer>>, Query(q): Query<BTreeMap<String, String>>) -> Response {
    let days = q.get("days").and_then(|n| n.parse::<u64>().ok()).unwrap_or(14).clamp(1, DAYS_MOST);
    e.clone().kept(format!("daily {days}"), || async move {
        let listed = e.listed();
        let refs: Vec<AppRef> = listed.iter().map(|l| l.key.clone()).collect();
        let today = now_ms() / DAY_MS;
        let first = today + 1 - days;
        let totals = e.w.fleet().store.job_days(&refs, first * DAY_MS).await?;
        let out: Vec<Value> = (first..=today).map(|day| {
            let apps: serde_json::Map<String, Value> = listed.iter().map(|l| {
                let t = totals.iter().find(|t| t.day == day && t.namespace == l.key.0 && t.app == l.key.1);
                (l.label.clone(), json!({"proofs": t.map_or(0, |t| t.proofs), "cycles": t.map_or(0, |t| t.cycles)}))
            }).collect();
            json!({"day_ms": day * DAY_MS, "apps": apps})
        }).collect();
        Ok(json!({"apps": listed.iter().map(|l| &l.label).collect::<Vec<_>>(), "days": out}))
    }).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::IntoFuture as _;
    use crate::config::SchedulerConfig;
    use crate::fleet::Scheduler;
    use crate::quota::Quota;
    use crate::store::MemoryStore;
    use fleet_proto::fleet::v1::ProofKind;
    use fleet_proto::stage::v1::Status as StageStatus;

    fn job(id: &str, namespace: &str, app: &str, state: ProofJobState, created_ms: u64) -> ProofJob {
        let ended = state.is_terminal();
        let proven = state == ProofJobState::Succeeded;
        ProofJob {
            id: id.into(), app: app.into(), owner: "ab".repeat(20), namespace: namespace.into(), tag: String::new(),
            client_id: format!("client-{id}"), elf_id: "cd".repeat(32), kind: ProofKind::Compressed as i32, priority: 0,
            state: state as i32,
            fail_status: (state == ProofJobState::Failed).then_some(StageStatus::InternalError as i32),
            error: "secret detail".into(), node: (state != ProofJobState::Queued).then(|| "gpu-box-7".into()), attempts: 1,
            failed_on: vec![], cycles: if proven { 1_000 } else { 0 }, prove_ms: if proven { 2_000 } else { 0 }, created_ms,
            started_ms: (state != ProofJobState::Queued).then_some(created_ms + 10),
            finished_ms: ended.then_some(created_ms + 2_010), inputs: None, outputs: None,
            reported_by: None, zkm_version: None,
        }
    }

    /// Room for every request a test makes: the limits are tested on their own.
    const ROOMY: Limits = Limits { keep: Duration::from_secs(10), at_once: 2, per_second: 1000.0, wait: Duration::from_secs(5) };

    async fn explorer() -> (tempfile::TempDir, String, String) {
        explorer_with("", ROOMY).await
    }

    async fn explorer_with(more: &str, limits: Limits) -> (tempfile::TempDir, String, String) {
        let dir = tempfile::tempdir().unwrap();
        let cfg: SchedulerConfig = serde_yaml::from_str(&format!("data_dir: {}\ncluster_token_file: unused\n", dir.path().display())).unwrap();
        let fleet = Scheduler::new(cfg, Arc::new(MemoryStore::default()), "cluster".into());
        let public = fleet.create_namespace("zkm-public", Quota::default()).await.unwrap().id;
        let private = fleet.create_namespace("private", Quota::default()).await.unwrap().id;
        let now = now_ms();
        let jobs = [
            job("p-1", &public, "mandate", ProofJobState::Succeeded, now - 3 * DAY_MS),
            job("p-2", &public, "mandate", ProofJobState::Succeeded, now - 60_000),
            job("p-3", &public, "mandate", ProofJobState::Failed, now - 50_000),
            job("p-4", &public, "mandate", ProofJobState::Running, now - 40_000),
            job("p-5", &private, "mandate", ProofJobState::Succeeded, now - 30_000),
        ];
        for j in &jobs {
            fleet.store.upsert(j).await.unwrap();
        }
        // A refusal: it failed before any attempt, and is never shown nor counted.
        let mut refused = job("p-6", &public, "mandate", ProofJobState::Failed, now - 20_000);
        (refused.attempts, refused.node, refused.started_ms) = (0, None, None);
        fleet.store.upsert(&refused).await.unwrap();
        let w = Arc::new(WorkloadController::new(fleet.clone(), "cluster".into()).unwrap());
        w.put_template(&public, "mandate", true, serde_json::json!({}));
        w.put_template(&private, "secret-app", true, serde_json::json!({}));
        let cfg: ExplorerConfig = serde_yaml::from_str(
            &format!("listen: 127.0.0.1:0\ntitle: Test Explorer\nnamespaces: [zkm-public]\nlabels: {{zkm-public/mandate: Mandate}}\n{more}")).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(axum::serve(listener, limited(w, cfg, names_key("cluster-token"), limits)).into_future());
        (dir, url, private)
    }

    async fn get(url: &str) -> (u16, String) {
        let r = reqwest::get(url).await.unwrap();
        (r.status().as_u16(), r.text().await.unwrap())
    }

    #[tokio::test]
    async fn explorer_hides_private() {
        let (_dir, url, private) = explorer().await;

        let (status, body) = get(&format!("{url}/api/v1/summary")).await;
        assert_eq!(status, 200, "{body}");
        let s: Value = serde_json::from_str(&body).unwrap();
        assert_eq!((s["title"].as_str(), s["proofs"].as_u64(), s["proofs_24h"].as_u64()), (Some("Test Explorer"), Some(2), Some(1)));
        assert_eq!((s["failed_24h"].as_u64(), s["active"].as_u64(), s["cycles"].as_u64(), s["programs"].as_u64()), (Some(1), Some(1), Some(2_000), Some(1)));
        assert_eq!((s["apps"][0]["label"].as_str(), &s["apps"][0]["programs"]), (Some("Mandate"), &json!(["cd".repeat(32)])));

        let (_, body) = get(&format!("{url}/api/v1/jobs")).await;
        let page: Value = serde_json::from_str(&body).unwrap();
        let ids: Vec<&str> = page["jobs"].as_array().unwrap().iter().map(|p| p["id"].as_str().unwrap()).collect();
        assert_eq!(ids, ["p-4", "p-3", "p-2", "p-1"], "newest first, the other namespace's and the refusal left out");
        assert_eq!((page["jobs"][0]["state"].as_str(), page["jobs"][0]["type"].as_str(), page["jobs"][0]["prover"].as_str()),
            (Some("running"), Some("proof"), Some("Mandate")));
        assert_eq!(page["jobs"][1]["failure"], "internal_error");
        for secret in ["abababab", "client-", "secret detail", "zkm-public", "private", &private] {
            assert!(!body.contains(secret), "{secret} leaked: {body}");
        }

        let (_, body) = get(&format!("{url}/api/v1/jobs?state=succeeded&limit=1")).await;
        let first: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(first["jobs"][0]["id"], "p-2");
        let next = first["next"].as_str().unwrap().to_owned();
        let (_, body) = get(&format!("{url}/api/v1/jobs?state=succeeded&limit=1&before={next}")).await;
        let second: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(second["jobs"][0]["id"], "p-1");
        let (_, body) = get(&format!("{url}/api/v1/jobs?state=cancelled")).await;
        assert_eq!(serde_json::from_str::<Value>(&body).unwrap()["jobs"], json!([]), "a proof is never cancelled");
        assert_eq!(get(&format!("{url}/api/v1/jobs?prover=Mandate&limit=2")).await.0, 200);
        let (_, body) = get(&format!("{url}/api/v1/jobs?program={}", "cd".repeat(32))).await;
        assert_eq!(serde_json::from_str::<Value>(&body).unwrap()["jobs"].as_array().unwrap().len(), 4, "{body}");
        let (_, body) = get(&format!("{url}/api/v1/jobs?program=other")).await;
        assert_eq!(serde_json::from_str::<Value>(&body).unwrap()["jobs"], json!([]));
        assert_eq!(get(&format!("{url}/api/v1/jobs?state=lost")).await.0, 400);
        assert_eq!(get(&format!("{url}/api/v1/jobs?prover=Other")).await.0, 400);
        assert_eq!(get(&format!("{url}/api/v1/jobs?before=nonsense")).await.0, 400);

        let (status, body) = get(&format!("{url}/api/v1/jobs/p-2")).await;
        assert_eq!(status, 200);
        let p: Value = serde_json::from_str(&body).unwrap();
        assert_eq!((p["cycles"].as_u64(), p["prove_ms"].as_u64(), p["prover"].as_str()), (Some(1_000), Some(2_000), Some("Mandate")));
        for hidden in ["p-5", "p-6", "unknown", "..%2F"] {
            assert_eq!(get(&format!("{url}/api/v1/jobs/{hidden}")).await.0, 404, "{hidden}");
        }

        let (_, body) = get(&format!("{url}/api/v1/daily?days=7")).await;
        let d: Value = serde_json::from_str(&body).unwrap();
        let days = d["days"].as_array().unwrap();
        assert_eq!(days.len(), 7);
        let proofs: Vec<u64> = days.iter().map(|x| x["apps"]["Mandate"]["proofs"].as_u64().unwrap()).collect();
        assert_eq!(proofs.iter().sum::<u64>(), 2);
        assert_eq!(*proofs.last().unwrap(), 1, "today's proof is in today's bar");

        let (_, body) = get(&format!("{url}/api/v1/provers")).await;
        let p: Value = serde_json::from_str(&body).unwrap();
        // The listed app is the prover: no replica runs now, and its last day's proof jobs count.
        let provers = p["provers"].as_array().unwrap();
        assert_eq!(provers.len(), 1, "{body}");
        let one = &provers[0];
        assert_eq!((one["name"].as_str(), one["kind"].as_str(), one["status"].as_str()), (Some("Mandate"), Some("app"), Some("offline")), "{body}");
        // All its proof jobs: two proven (one in the last day), one failed.
        assert_eq!((one["done"].as_u64(), one["done_24h"].as_u64(), one["failed"].as_u64(), one["mean_ms"].as_u64()),
            (Some(2), Some(1), Some(1), Some(2_000)), "{body}");
        // No machine shows anywhere: not on the provers, nor on a job.
        for page in ["provers", "jobs", "jobs/p-2"] {
            let (_, body) = get(&format!("{url}/api/v1/{page}")).await;
            assert!(!body.contains("gpu-box-7"), "{page}: {body}");
        }
    }

    #[tokio::test]
    async fn store_cost_limits() {
        // Two answers a second at most, and none of them kept past 300 ms.
        let tight = Limits { keep: Duration::from_millis(300), at_once: 1, per_second: 2.0, wait: Duration::from_millis(200) };
        let (_dir, url, _) = explorer_with("", tight).await;
        assert_eq!(get(&format!("{url}/api/v1/summary")).await.0, 200);
        // Questions never asked before are each an answer to make: past the budget, 503.
        let mut codes = Vec::new();
        for i in 0..6 {
            let r = reqwest::get(format!("{url}/api/v1/jobs/p-x{i}")).await.unwrap();
            if r.status() == 503 {
                assert_eq!(r.headers()[header::RETRY_AFTER], "2");
            }
            codes.push(r.status().as_u16());
        }
        assert!(codes.contains(&503) && codes.iter().filter(|c| **c == 404).count() <= 2, "{codes:?}");
        // A question asked before still gets its last answer, however old, while the budget is spent.
        tokio::time::sleep(Duration::from_millis(400)).await;
        for _ in 0..4 {
            let _ = reqwest::get(format!("{url}/api/v1/jobs/p-y")).await.unwrap();
        }
        let (status, body) = get(&format!("{url}/api/v1/summary")).await;
        assert_eq!(status, 200, "{body}");
        assert!(body.contains("Test Explorer"));
    }

    #[tokio::test]
    async fn explorer_page_csp() {
        let (_dir, url, _) = explorer().await;
        let r = reqwest::get(format!("{url}/")).await.unwrap();
        let csp = r.headers()[header::CONTENT_SECURITY_POLICY].to_str().unwrap().to_owned();
        assert!(csp.contains("default-src 'none'") && csp.contains("script-src 'self'") && !csp.contains("unsafe"), "{csp}");
        // Cloudflare Web Analytics' beacon may load and report; nothing else from elsewhere runs.
        assert!(csp.contains("script-src 'self' https://static.cloudflareinsights.com;")
            && csp.contains("connect-src 'self' https://cloudflareinsights.com;"), "{csp}");
        assert!(r.text().await.unwrap().contains("/app.js"));
        assert_eq!(reqwest::get(format!("{url}/app.js")).await.unwrap().status(), 200);
        let post = reqwest::Client::new().post(format!("{url}/api/v1/summary")).send().await.unwrap();
        assert_eq!(post.status(), 405, "it answers GETs only");
        assert!(!SCRIPT.contains("innerHTML"), "the page draws data as text only");
    }

    #[tokio::test]
    async fn app_provers() {
        let (_dir, e) = bare("listen: 127.0.0.1:0\nnamespaces: [x]\n");
        let ns = "ab".repeat(16);
        let listed = [
            Listed { key: (ns.clone(), "mandate".into()), label: "Mandate".into() },
            Listed { key: (ns.clone(), "goat".into()), label: "GOAT".into() },
        ];
        let node = |name: &str, machine: &str, app: &str, gpus: u32, busy: bool| NodeStatus {
            id: name.into(), name: name.into(), machine: machine.into(), gpus, ready: true,
            app: Some(crate::placement::app_key(&ns, app)), busy: busy.then(|| "p-other".into()),
            zkm_version: "v2.1.0".into(), ..Default::default()
        };
        // Mandate has a live replica on machine-one, beside a busy unlisted app's.
        let nodes = [node("m1-a", "machine-one", "mandate", 1, false), node("m1-b", "machine-one", "private-app", 4, true)];
        let deployed = |app: &str, worker: &str, state| Deployed { namespace: ns.clone(), app: app.into(), worker: worker.into(), state };
        let deployed = [
            // GOAT proves outside Fleet's proof jobs; its past proof jobs don't stand for its
            // running deployment. An unlisted app's deployment is never shown.
            deployed("goat", "machine-g", "running"),
            deployed("private-app", "machine-x", "running"),
        ];
        let day = JobTotals { apps: vec![
            crate::store::AppTotals { namespace: ns.clone(), app: "goat".into(), proofs: 3, prove_ms: 6_000,
                ziren: vec!["v2.0.0".into()], ..Default::default() },
            crate::store::AppTotals { namespace: ns.clone(), app: "private-app".into(), proofs: 9, ..Default::default() },
        ] };
        let shown = e.app_provers(&listed, &nodes, &day, &day, &deployed);
        assert_eq!(shown.iter().map(|p| p["name"].as_str().unwrap()).collect::<Vec<_>>(), ["Mandate", "GOAT"], "the listed apps, in order");
        let (mandate, goat) = (&shown[0], &shown[1]);
        assert_eq!((mandate["status"].as_str(), mandate["replicas"].as_u64(), mandate["done"].as_u64()),
            (Some("idle"), Some(1), Some(0)), "its own replica only, not the busy one beside it: {mandate}");
        assert_eq!((goat["status"].as_str(), goat["replicas"].as_u64(), goat["done"].as_u64(), goat["mean_ms"].as_u64()),
            (Some("running"), Some(1), Some(3), Some(2_000)), "{goat}");
        // The Ziren release its replicas report, and GOAT's that its reported proofs name.
        assert_eq!((mandate["ziren"].as_str(), goat["ziren"].as_str()), (Some("v2.1.0"), Some("v2.0.0")));
        let body = serde_json::to_string(&shown).unwrap();
        assert!(!body.contains("machine-") && !body.contains("private") && !body.contains("m1-"), "{body}");
        assert!(!body.contains("gpus"), "no GPUs shown: {body}");
    }

    #[tokio::test]
    async fn detects_provers() {
        let (_dir, mut e) = bare("listen: 127.0.0.1:0\nnamespaces: [zkm]\n");
        let zkm = e.w.fleet().create_namespace("zkm", Quota::default()).await.unwrap().id;
        let other = e.w.fleet().create_namespace("other", Quota::default()).await.unwrap().id;
        e.w.put_template(&zkm, "goat", true, serde_json::json!({}));
        e.w.put_template(&zkm, "endpoint", true, serde_json::json!({}));
        e.w.put_template(&zkm, "agents", true, serde_json::json!({"pods": {}}));
        e.w.put_template(&zkm, "perf", false, serde_json::json!({}));
        e.w.put_template(&zkm, "build", false, serde_json::json!({}));
        e.w.put_template(&other, "private", true, serde_json::json!({}));
        e.cfg = serde_yaml::from_str("listen: 127.0.0.1:0\nnamespaces: [zkm]\nlabels: {zkm/goat: GOAT}\nhide: [zkm/endpoint, zkm/build]\n").unwrap();
        let names = |l: Vec<Listed>| l.into_iter().map(|l| l.label).collect::<Vec<_>>();
        // A pod app is no prover; another namespace's app is never shown.
        assert_eq!(names(e.listed()), ["GOAT"]);
        assert_eq!(names(e.listed_batches()), ["perf"]);
        // One added later shows with no change to the configuration.
        e.w.put_template(&zkm, "reth-perf", false, serde_json::json!({}));
        assert_eq!(names(e.listed_batches()), ["perf", "reth-perf"]);
        // An unlabelled one named as another's label is not shown as that one.
        e.w.put_template(&zkm, "GOAT", false, serde_json::json!({}));
        assert_eq!(names(e.listed_batches()), ["perf", "reth-perf"]);
    }

    /// An explorer with no apps' proof jobs, for the provers made of replicas, deployments and runs.
    fn bare(yaml: &str) -> (tempfile::TempDir, Explorer) {
        let dir = tempfile::tempdir().unwrap();
        let cfg: SchedulerConfig = serde_yaml::from_str(&format!("data_dir: {}\ncluster_token_file: unused\n", dir.path().display())).unwrap();
        let fleet = Scheduler::new(cfg, Arc::new(MemoryStore::default()), "cluster".into());
        let e = Explorer {
            w: Arc::new(WorkloadController::new(fleet, "cluster".into()).unwrap()), cfg: serde_yaml::from_str(yaml).unwrap(),
            names: names_key("t"), limits: ROOMY,
            kept: Mutex::new(HashMap::new()), making: tokio::sync::Semaphore::new(1), budget: Mutex::new((1.0, Instant::now())),
        };
        (dir, e)
    }

    fn run(id: &str, state: &str, worker: Option<&str>, started: Option<f64>, finished: Option<f64>) -> Job {
        Job {
            id: id.into(), namespace: "ns".into(), batch: "perf".into(), owner: "ab".repeat(20), worker: worker.map(Into::into),
            request: json!({"gpus": 2.0, "command": "secret command"}).into(),
            status: json!({"state": state, "submitted_at": 1_000.0, "started_at": started, "finished_at": finished,
                "error": "secret detail"}).into(),
            ..Default::default()
        }
    }

    #[test]
    fn batch_provers() {
        let now = now_ms() as f64 / 1000.0;
        let since = now_ms() - DAY_MS;
        let runs = [
            ("Perf".into(), run("r-1", "running", Some("machine-b"), Some(now - 60.0), None)),
            ("Perf".into(), run("r-2", "succeeded", Some("machine-b"), Some(now - 600.0), Some(now - 300.0))),
            ("Perf".into(), run("r-3", "failed", Some("machine-c"), Some(now - 600.0), Some(now - 500.0))),
            ("Perf".into(), run("r-4", "succeeded", Some("machine-c"), Some(1_000.0), Some(2_000.0))),
            ("Test".into(), run("r-5", "waiting_quota", None, None, None)),
        ];
        let perf = batch_prover("Perf", &runs, since, now_ms());
        // One running run now. Of all its runs, two succeeded (in 300 s and 1000 s) and one
        // failed; of the last day's, one succeeded.
        assert_eq!((perf["kind"].as_str(), perf["status"].as_str(), perf["replicas"].as_u64()),
            (Some("batch"), Some("running"), Some(1)), "{perf}");
        assert!(perf.get("gpus").is_none(), "no GPUs shown: {perf}");
        assert_eq!((perf["done"].as_u64(), perf["done_24h"].as_u64(), perf["failed"].as_u64(), perf["mean_ms"].as_u64()),
            (Some(2), Some(1), Some(1), Some(650_000)), "{perf}");
        assert!(perf["cycles"].is_null() && perf["gpu_hours"].as_f64().unwrap() > 0.0, "GPU hours, not cycles, for a batch: {perf}");
        assert_eq!(batch_prover("Test", &runs, since, now_ms())["status"], "queued");
        let idle = batch_prover("Idle", &runs, since, now_ms());
        assert_eq!(idle["status"], "idle");
        // No GPU hours is 0, not -0.
        assert!(idle.to_string().contains(r#""gpu_hours":0.0"#), "{idle}");
        assert!(!perf.to_string().contains("machine-"), "{perf}");
    }

    #[test]
    fn run_shown_public() {
        let (_dir, e) = bare("listen: 127.0.0.1:0\nnamespaces: [x]\n");
        // A run that ended without running is not shown; one that ran shows no id, owner,
        // request or error of its own.
        assert_eq!(run_state(&run("r-0", "failed", None, None, Some(2.0))), None);
        assert_eq!(run_state(&run("r-0", "cancelled", None, None, Some(2.0))), None);
        assert_eq!(run_state(&run("r-0", "waiting_quota", None, None, None)), Some("queued"));
        let v = e.run_value("Perf", &run("rep-gpu-c124-4c81ebf0", "failed", Some("machine-b"), Some(1_500.0), Some(1_501.5)));
        assert_eq!((v["state"].as_str(), v["run_ms"].as_u64(), v["created_ms"].as_u64()), (Some("failed"), Some(1_500), Some(1_000_000)));
        let body = v.to_string();
        for secret in ["rep-gpu", "machine-b", "secret", "abab", "\"gpus\""] {
            assert!(!body.contains(secret), "{secret}: {body}");
        }
        assert!(v["id"].as_str().unwrap().starts_with("run-"));
    }

    #[test]
    fn job_paging() {
        let runs: Vec<Value> = (0..5u64).map(|n| json!({"id": format!("run-{n}"), "created_ms": 100 + n / 2, "state": if n == 4 { "failed" } else { "succeeded" }})).collect();
        // Proofs and runs page alike, by (created_ms, id).
        let (first, next) = job_page(runs.clone(), None, None, 2);
        assert_eq!(first.iter().map(|v| v["id"].as_str().unwrap()).collect::<Vec<_>>(), ["run-4", "run-3"]);
        let next = next.unwrap();
        let (ms, id) = next.split_once('.').unwrap();
        let (second, _) = job_page(runs.clone(), None, Some((ms.parse().unwrap(), id.into())), 2);
        assert_eq!(second.iter().map(|v| v["id"].as_str().unwrap()).collect::<Vec<_>>(), ["run-2", "run-1"]);
        let (failed, next) = job_page(runs, Some("failed"), None, 2);
        assert_eq!((failed.len(), next), (1, None));
    }

    #[test]
    fn run_gpu_time() {
        // 2 GPUs each: a finished run counts its run time, a running one counts up to now and a
        // lost one without a finish time counts nothing.
        let now = 10_000_000;
        assert_eq!(gpu_ms(&run("r-1", "succeeded", Some("m"), Some(1_000.0), Some(1_060.0)), now), 120_000.0);
        assert_eq!(gpu_ms(&run("r-2", "running", Some("m"), Some(9_000.0), None), now), 2_000_000.0);
        assert_eq!(gpu_ms(&run("r-3", "lost", Some("m"), Some(1_000.0), None), now), 0.0);
        assert_eq!(gpu_ms(&run("r-4", "waiting_quota", None, None, None), now), 0.0);
    }
}
