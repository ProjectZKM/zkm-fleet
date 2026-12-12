//! The public explorer: what the provers of the apps an operator lists (`explorer.apps`) have
//! proven, on a listener of its own (`explorer.listen`), for anyone and with no token.
//!
//! It answers GETs only, and only about the listed apps: an app that is not listed is never
//! shown nor counted. Of a job it shows the app's label, the program, the proof kind, state,
//! cycles, times, attempts and the prover's public name; never its owner, namespace, tag,
//! client id, inputs, outputs or error text. A prover is never shown by its machine's, agent's
//! or node's name: by the name `explorer.provers` gives it, else by a pseudonym keyed with a
//! secret only the scheduler holds, so that guessing a machine's name cannot confirm it.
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
use crate::store::{AppRef, ProofJob, ProofJobState};
use crate::workloads::WorkloadController;
use fleet_proto::model::v1::NodeStatus;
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
    /// Keys the provers' pseudonyms; derived from the cluster token (`names_key`).
    names: [u8; 32],
    limits: Limits,
    kept: Mutex<HashMap<String, (Instant, Value)>>,
    making: tokio::sync::Semaphore,
    /// Answers that may still be made now, and when that was last counted.
    budget: Mutex<(f64, Instant)>,
}

/// The key of the provers' pseudonyms: a secret only the scheduler holds, the same across its
/// restarts. A new cluster token gives every prover a new pseudonym.
pub fn names_key(cluster_token: &str) -> [u8; 32] {
    Sha256::new().chain_update(b"zkm-fleet explorer prover names v1\0").chain_update(cluster_token.as_bytes()).finalize().into()
}

/// A listed app as it is now: its namespace's id and its public label.
struct Listed {
    app: AppRef,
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
        .route("/api/v1/proofs", get(proofs))
        .route("/api/v1/proofs/:id", get(proof))
        .route("/api/v1/provers", get(provers))
        .route("/api/v1/daily", get(daily))
        .with_state(state)
        .layer(axum::middleware::map_response(secure))
}

fn page(kind: &'static str, body: &'static str) -> Response {
    ([(header::CONTENT_TYPE, kind), (header::CACHE_CONTROL, "public, max-age=300")], body).into_response()
}

/// The page runs only its own script and loads nothing from elsewhere but zkm.io's fonts.
async fn secure(mut r: Response) -> Response {
    let h = r.headers_mut();
    h.insert(header::CONTENT_SECURITY_POLICY, HeaderValue::from_static(
        "default-src 'none'; script-src 'self'; style-src 'self' https://fonts.googleapis.com; \
         font-src https://fonts.gstatic.com; connect-src 'self'; img-src 'self'; \
         base-uri 'none'; form-action 'none'; frame-ancestors 'none'"));
    h.insert(header::X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    h.insert(header::REFERRER_POLICY, HeaderValue::from_static("no-referrer"));
    h.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    r
}

impl Explorer {
    /// The listed apps whose namespace exists, in the configured order.
    fn listed(&self) -> Vec<Listed> {
        let namespaces = self.w.fleet().namespaces();
        self.cfg.apps.iter().filter_map(|a| {
            let ns = namespaces.iter().find(|n| n.name == a.namespace).or_else(|| namespaces.iter().find(|n| n.id == a.namespace))?;
            Some(Listed { app: (ns.id.clone(), a.app.clone()), label: a.label.clone() })
        }).collect()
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

    /// A prover's public name: the operator's (`explorer.provers`), else a pseudonym.
    fn public_name(&self, agent: &str) -> String {
        if let Some(name) = self.cfg.provers.get(agent) {
            return name.clone();
        }
        let digest = Sha256::new().chain_update(self.names).chain_update(agent.as_bytes()).finalize();
        format!("prover-{}", &hex::encode(digest)[..8])
    }

    /// The machine a job ran on, by its agent's name (internal: shown only as `public_name`).
    fn agent(&self, node: &str, machine: Option<&str>) -> String {
        self.w.machine_name(Some(node), machine.filter(|m| !m.is_empty())).unwrap_or_else(|| node.to_owned())
    }

    /// The public name of the prover a job ran on.
    fn prover(&self, j: &ProofJob, machines: &HashMap<String, String>) -> Option<String> {
        let node = j.node.as_deref()?;
        let machine = j.outputs.as_ref().map(|o| o.machine.as_str()).filter(|m| !m.is_empty())
            .or_else(|| machines.get(node).map(String::as_str));
        Some(self.public_name(&self.agent(node, machine)))
    }

    /// Each prover node's machine, by the node's name.
    fn machines(&self) -> HashMap<String, String> {
        self.w.fleet().status().nodes.into_iter().map(|n| (n.name, n.machine)).collect()
    }

    fn proof_value(&self, j: &ProofJob, label: &str, machines: &HashMap<String, String>) -> Value {
        let proven = j.state() == ProofJobState::Succeeded;
        json!({
            "id": j.id,
            "app": label,
            "program": j.elf_id,
            "kind": kind_name(j.kind()),
            "state": public_state(j.state()),
            "failure": (j.state() == ProofJobState::Failed).then(|| j.failure_name()).flatten(),
            "attempts": j.attempts,
            "cycles": proven.then_some(j.cycles),
            "prove_ms": proven.then_some(j.prove_ms),
            "created_ms": j.created_ms,
            "started_ms": j.started_ms,
            "finished_ms": j.finished_ms,
            "prover": self.prover(j, machines),
        })
    }

    /// The machines proving for the listed apps now, or that proved for them since `since`.
    async fn provers(&self, listed: &[Listed], since: u64) -> anyhow::Result<Vec<Value>> {
        let refs: Vec<AppRef> = listed.iter().map(|l| l.app.clone()).collect();
        let totals = self.w.fleet().store.node_totals(&refs, since).await?;
        Ok(self.tally(listed, &self.w.fleet().status().nodes, &totals))
    }

    /// The provers as shown, from the live nodes and what they did. A machine is counted
    /// only by its nodes that serve a listed app: its GPUs, readiness and work for any other
    /// app are never shown, nor is it shown at all for them alone.
    fn tally(&self, listed: &[Listed], nodes: &[NodeStatus], totals: &[crate::store::NodeTotals]) -> Vec<Value> {
        #[derive(Default)]
        struct Prover { gpus: u32, nodes: u32, ready: bool, busy: bool, draining: u32,
            apps: BTreeSet<String>, proofs: u64, failed: u64, cycles: u64, prove_ms: u64 }
        let labels: HashMap<String, &str> = listed.iter()
            .map(|l| (crate::placement::app_key(&l.app.0, &l.app.1), l.label.as_str())).collect();
        let by_app: HashMap<&AppRef, &str> = listed.iter().map(|l| (&l.app, l.label.as_str())).collect();
        // Every node's machine, to name the machine a finished job ran on (never shown).
        let machines: HashMap<&str, &str> = nodes.iter().map(|n| (n.name.as_str(), n.machine.as_str())).collect();
        let mut out: BTreeMap<String, Prover> = BTreeMap::new();
        for n in nodes {
            let Some(label) = n.app.as_ref().and_then(|a| labels.get(a)) else { continue };
            let p = out.entry(self.agent(&n.name, Some(&n.machine))).or_default();
            p.gpus += n.gpus;
            p.nodes += 1;
            p.ready |= n.ready;
            p.busy |= n.busy.is_some();
            p.draining += u32::from(n.draining);
            p.apps.insert((*label).to_owned());
        }
        for t in totals {
            let Some(label) = by_app.get(&(t.namespace.clone(), t.app.clone())) else { continue };
            let p = out.entry(self.agent(&t.node, machines.get(t.node.as_str()).copied())).or_default();
            p.apps.insert((*label).to_owned());
            p.proofs += t.proofs;
            p.failed += t.failed;
            p.cycles += t.cycles;
            p.prove_ms += t.prove_ms;
        }
        // "offline": no node of the machine serves a listed app now.
        let mut shown: Vec<Value> = out.into_iter().map(|(agent, p)| {
            let status = if p.nodes == 0 { "offline" } else if p.busy { "proving" }
                else if p.draining == p.nodes { "draining" } else if p.ready { "idle" } else { "starting" };
            let ended = p.proofs + p.failed;
            json!({
                "name": self.public_name(&agent), "status": status, "gpus": p.gpus, "apps": p.apps,
                "proofs": p.proofs, "failed": p.failed, "cycles": p.cycles,
                "mean_prove_ms": (p.proofs > 0).then(|| p.prove_ms / p.proofs),
                "success_rate": (ended > 0).then(|| p.proofs as f64 / ended as f64),
            })
        }).collect();
        // By public name: the order of the internal names would hint at them.
        shown.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
        shown
    }
}

/// A job's state as the page names it.
fn public_state(s: ProofJobState) -> &'static str {
    match s {
        ProofJobState::Queued => "queued",
        ProofJobState::Running => "proving",
        ProofJobState::Succeeded => "proven",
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
        let refs: Vec<AppRef> = listed.iter().map(|l| l.app.clone()).collect();
        let since = now_ms().saturating_sub(DAY_MS);
        let store = &e.w.fleet().store;
        let all = store.job_totals(&refs, 0).await?;
        let day = store.job_totals(&refs, since).await?;
        let provers = e.provers(&listed, since).await?;
        let find = |t: &crate::store::JobTotals, l: &Listed| t.apps.iter()
            .find(|a| a.namespace == l.app.0 && a.app == l.app.1).cloned().unwrap_or_default();
        let apps: Vec<Value> = listed.iter().map(|l| {
            let (a, d) = (find(&all, l), find(&day, l));
            json!({"label": l.label, "proofs": a.proofs, "failed": a.failed, "active": a.active, "cycles": a.cycles,
                "proofs_24h": d.proofs, "failed_24h": d.failed, "cycles_24h": d.cycles})
        }).collect();
        let sum = |t: &crate::store::JobTotals, f: fn(&crate::store::AppTotals) -> u64| t.apps.iter().map(f).sum::<u64>();
        let online: Vec<&Value> = provers.iter().filter(|p| p["status"] != "offline").collect();
        Ok(json!({
            "title": e.cfg.title.as_deref().unwrap_or("Prover Explorer"),
            "apps": apps,
            "proofs": sum(&all, |a| a.proofs), "cycles": sum(&all, |a| a.cycles), "programs": all.programs,
            "active": sum(&all, |a| a.active),
            "proofs_24h": sum(&day, |a| a.proofs), "failed_24h": sum(&day, |a| a.failed), "cycles_24h": sum(&day, |a| a.cycles),
            "provers": provers.len(), "provers_online": online.len(),
            "gpus_online": online.iter().map(|p| p["gpus"].as_u64().unwrap_or(0)).sum::<u64>(),
            "at_ms": now_ms(),
        }))
    }).await
}

async fn proofs(State(e): State<Arc<Explorer>>, Query(q): Query<BTreeMap<String, String>>) -> Response {
    let listed = e.listed();
    let apps: Vec<&Listed> = match q.get("app").filter(|a| !a.is_empty()) {
        Some(label) => match listed.iter().find(|l| &l.label == label) {
            Some(l) => vec![l],
            None => return refused("no such app"),
        },
        None => listed.iter().collect(),
    };
    let state = match q.get("state").filter(|s| !s.is_empty()) {
        Some(s) => match state_named(s) {
            Some(s) => Some(s),
            None => return refused("state is one of queued, proving, proven and failed"),
        },
        None => None,
    };
    let before = match q.get("before").filter(|b| !b.is_empty()) {
        Some(b) => match b.split_once('.').and_then(|(ms, id)| Some((ms.parse::<u64>().ok()?, id)))
            .filter(|(_, id)| fleet_proto::artifacts::is_safe_id(id)) {
            Some((ms, id)) => Some((ms, id.to_owned())),
            None => return refused("before is the next cursor of an earlier page"),
        },
        None => None,
    };
    let limit = q.get("limit").and_then(|n| n.parse::<usize>().ok()).unwrap_or(PAGE).clamp(1, PAGE_MOST);
    let key = format!("proofs {:?} {:?} {:?} {limit}", q.get("app"), state, before);
    let refs: Vec<AppRef> = apps.iter().map(|l| l.app.clone()).collect();
    e.clone().kept(key, || async move {
        let jobs = e.w.fleet().store.job_page(&refs, state, before, limit).await?;
        let machines = e.machines();
        let label = |j: &ProofJob| listed.iter().find(|l| l.app.0 == j.namespace && l.app.1 == j.app).map(|l| l.label.as_str()).unwrap_or("");
        let next = (jobs.len() == limit).then(|| jobs.last().map(|j| format!("{}.{}", j.created_ms, j.id))).flatten();
        Ok(json!({
            "proofs": jobs.iter().map(|j| e.proof_value(j, label(j), &machines)).collect::<Vec<_>>(),
            "next": next,
        }))
    }).await
}

async fn proof(State(e): State<Arc<Explorer>>, Path(id): Path<String>) -> Response {
    if !fleet_proto::artifacts::is_safe_id(&id) {
        return (StatusCode::NOT_FOUND, Json(json!({"error": "no such proof"}))).into_response();
    }
    e.clone().kept(format!("proof {id}"), || async move {
        let listed = e.listed();
        let found = e.w.fleet().store.get(&id).await?.and_then(|j| {
            let l = listed.iter().find(|l| l.app.0 == j.namespace && l.app.1 == j.app)?;
            (!(j.state() == ProofJobState::Failed && j.attempts == 0)).then(|| e.proof_value(&j, &l.label, &e.machines()))
        });
        Ok(found.unwrap_or(Value::Null))
    }).await
}

async fn provers(State(e): State<Arc<Explorer>>) -> Response {
    e.clone().kept("provers".into(), || async move {
        let listed = e.listed();
        Ok(json!({"provers": e.provers(&listed, now_ms().saturating_sub(DAY_MS)).await?}))
    }).await
}

async fn daily(State(e): State<Arc<Explorer>>, Query(q): Query<BTreeMap<String, String>>) -> Response {
    let days = q.get("days").and_then(|n| n.parse::<u64>().ok()).unwrap_or(14).clamp(1, DAYS_MOST);
    e.clone().kept(format!("daily {days}"), || async move {
        let listed = e.listed();
        let refs: Vec<AppRef> = listed.iter().map(|l| l.app.clone()).collect();
        let today = now_ms() / DAY_MS;
        let first = today + 1 - days;
        let totals = e.w.fleet().store.job_days(&refs, first * DAY_MS).await?;
        let out: Vec<Value> = (first..=today).map(|day| {
            let apps: serde_json::Map<String, Value> = listed.iter().map(|l| {
                let t = totals.iter().find(|t| t.day == day && t.namespace == l.app.0 && t.app == l.app.1);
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
        let cfg: ExplorerConfig = serde_yaml::from_str(
            &format!("listen: 127.0.0.1:0\ntitle: Test Explorer\napps:\n  - {{namespace: zkm-public, app: mandate, label: Mandate}}\n{more}")).unwrap();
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
        assert_eq!(s["apps"][0]["label"], "Mandate");

        let (_, body) = get(&format!("{url}/api/v1/proofs")).await;
        let page: Value = serde_json::from_str(&body).unwrap();
        let ids: Vec<&str> = page["proofs"].as_array().unwrap().iter().map(|p| p["id"].as_str().unwrap()).collect();
        assert_eq!(ids, ["p-4", "p-3", "p-2", "p-1"], "newest first, the other namespace's and the refusal left out");
        assert_eq!(page["proofs"][0]["state"], "proving");
        assert_eq!(page["proofs"][1]["failure"], "internal_error");
        for secret in ["abababab", "client-", "secret detail", "zkm-public", "private", &private] {
            assert!(!body.contains(secret), "{secret} leaked: {body}");
        }

        let (_, body) = get(&format!("{url}/api/v1/proofs?state=proven&limit=1")).await;
        let first: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(first["proofs"][0]["id"], "p-2");
        let next = first["next"].as_str().unwrap().to_owned();
        let (_, body) = get(&format!("{url}/api/v1/proofs?state=proven&limit=1&before={next}")).await;
        let second: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(second["proofs"][0]["id"], "p-1");
        assert_eq!(get(&format!("{url}/api/v1/proofs?state=lost")).await.0, 400);
        assert_eq!(get(&format!("{url}/api/v1/proofs?app=Other")).await.0, 400);
        assert_eq!(get(&format!("{url}/api/v1/proofs?before=nonsense")).await.0, 400);

        let (status, body) = get(&format!("{url}/api/v1/proofs/p-2")).await;
        assert_eq!(status, 200);
        let p: Value = serde_json::from_str(&body).unwrap();
        assert_eq!((p["cycles"].as_u64(), p["prove_ms"].as_u64(), p["app"].as_str()), (Some(1_000), Some(2_000), Some("Mandate")));
        for hidden in ["p-5", "p-6", "unknown", "..%2F"] {
            assert_eq!(get(&format!("{url}/api/v1/proofs/{hidden}")).await.0, 404, "{hidden}");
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
        let one = &p["provers"][0];
        assert_eq!((one["status"].as_str(), one["proofs"].as_u64(), one["failed"].as_u64()), (Some("offline"), Some(1), Some(1)), "{body}");
        // A pseudonym, the same on every page, keyed by the cluster token: never the machine's name.
        let name = one["name"].as_str().unwrap().to_owned();
        assert!(name.starts_with("prover-") && name.len() == 15 && name != "prover-1", "{name}");
        assert!(!body.contains("gpu-box-7"), "{body}");
        let (_, body) = get(&format!("{url}/api/v1/proofs")).await;
        assert!(!body.contains("gpu-box-7") && body.contains(&name), "{body}");
        let other = Sha256::new().chain_update(names_key("another-token")).chain_update(b"gpu-box-7").finalize();
        assert_ne!(name, format!("prover-{}", &hex::encode(other)[..8]), "another cluster names it otherwise");
    }

    #[tokio::test]
    async fn prover_public_name() {
        let (_dir, url, _) = explorer_with("provers:\n  gpu-box-7: Ziren GPU 1\n", ROOMY).await;
        let (_, body) = get(&format!("{url}/api/v1/provers")).await;
        assert!(body.contains("Ziren GPU 1") && !body.contains("gpu-box-7"), "{body}");
        let (_, body) = get(&format!("{url}/api/v1/proofs/p-2")).await;
        assert!(body.contains("Ziren GPU 1"), "{body}");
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
            let r = reqwest::get(format!("{url}/api/v1/proofs/p-x{i}")).await.unwrap();
            if r.status() == 503 {
                assert_eq!(r.headers()[header::RETRY_AFTER], "2");
            }
            codes.push(r.status().as_u16());
        }
        assert!(codes.contains(&503) && codes.iter().filter(|c| **c == 404).count() <= 2, "{codes:?}");
        // A question asked before still gets its last answer, however old, while the budget is spent.
        tokio::time::sleep(Duration::from_millis(400)).await;
        for _ in 0..4 {
            let _ = reqwest::get(format!("{url}/api/v1/proofs/p-y")).await.unwrap();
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
        assert!(r.text().await.unwrap().contains("/app.js"));
        assert_eq!(reqwest::get(format!("{url}/app.js")).await.unwrap().status(), 200);
        let post = reqwest::Client::new().post(format!("{url}/api/v1/summary")).send().await.unwrap();
        assert_eq!(post.status(), 405, "it answers GETs only");
        assert!(!SCRIPT.contains("innerHTML"), "the page draws data as text only");
    }

    #[tokio::test]
    async fn unlisted_nodes_hidden() {
        let dir = tempfile::tempdir().unwrap();
        let cfg: SchedulerConfig = serde_yaml::from_str(&format!("data_dir: {}\ncluster_token_file: unused\n", dir.path().display())).unwrap();
        let fleet = Scheduler::new(cfg, Arc::new(MemoryStore::default()), "cluster".into());
        let ns = "ab".repeat(16);
        let cfg: ExplorerConfig = serde_yaml::from_str("listen: 127.0.0.1:0\napps:\n  - {namespace: x, app: mandate, label: Mandate}\n").unwrap();
        let e = Explorer {
            w: Arc::new(WorkloadController::new(fleet, "cluster".into()).unwrap()), cfg, names: names_key("t"), limits: ROOMY,
            kept: Mutex::new(HashMap::new()), making: tokio::sync::Semaphore::new(1), budget: Mutex::new((1.0, Instant::now())),
        };
        let listed = [Listed { app: (ns.clone(), "mandate".into()), label: "Mandate".into() }];
        let node = |name: &str, machine: &str, app: &str, gpus: u32, busy: bool| NodeStatus {
            id: name.into(), name: name.into(), machine: machine.into(), gpus, ready: true,
            app: Some(crate::placement::app_key(&ns, app)), busy: busy.then(|| "p-other".into()), ..Default::default()
        };
        let nodes = [
            node("m1-a", "machine-one", "mandate", 1, false),
            node("m1-b", "machine-one", "private-app", 4, true),
            node("m2-a", "machine-two", "private-app", 2, true),
        ];
        let unlisted = crate::store::NodeTotals { node: "m2-a".into(), namespace: ns.clone(), app: "private-app".into(), proofs: 9, ..Default::default() };
        let shown = e.tally(&listed, &nodes, &[unlisted]);
        assert_eq!(shown.len(), 1, "a machine serving only unlisted apps is not shown: {shown:?}");
        let p = &shown[0];
        assert_eq!((p["gpus"].as_u64(), p["status"].as_str(), p["proofs"].as_u64()), (Some(1), Some("idle"), Some(0)),
            "only the listed app's node counts: not the busy private one's GPUs or work: {p}");
        assert_eq!(p["apps"], json!(["Mandate"]));
    }
}
