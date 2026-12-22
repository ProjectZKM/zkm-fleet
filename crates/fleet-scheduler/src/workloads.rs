//! Batch policy and durable records live in the control plane. Workers execute typed
//! commands on their own machine and initiate every control connection.
use crate::{
    fleet::Scheduler,
    preemption::{PreemptionCandidate, NodeCapacity, PreemptionRequest},
    store::Token,
    token,
};
use fleet_proto::artifacts::is_safe_id;
use axum::{
    body::to_bytes,
    extract::{Request, State},
    http::{Method, StatusCode},
    response::{IntoResponse, Response},
    routing::any,
    Json, Router,
};
use fleet_proto::fleet::v1::{
    worker_service_server::WorkerService, NodeCommand, NodeOperation, WorkerEndSessionRequest,
    WorkerEndSessionResponse, WorkerHeartbeatRequest, WorkerHeartbeatResponse,
};
use parking_lot::Mutex;
use serde::Serialize;
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, HashSet},
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

fn now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs_f64()
}
fn text<'a>(v: &'a Value, key: &str) -> &'a str {
    v[key].as_str().unwrap_or("")
}
fn terminal(state: &str) -> bool {
    matches!(state, "succeeded" | "failed" | "cancelled" | "lost")
}
pub(crate) fn fail(code: u16, message: impl Into<String>) -> anyhow::Error {
    anyhow::Error::new(crate::fleet::RequestRejection {
        status: code,
        message: message.into(),
    })
}
/// The files of the job records and commands a deletion dropped.
type RecordFiles = (Vec<String>, Vec<String>);

/// Whether command `c` changes app or batch `name` of `namespace`, or one of its entries.
fn about(c: &CommandRecord, namespace: &str, name: &str) -> bool {
    let p = &c.parameters;
    if c.is(NodeOperation::SetApp) {
        return c.entry().app() == name && c.entry().namespace() == namespace;
    }
    c.is(NodeOperation::App)
        && (p["batch"]["name"] == name
            || p["app"]["name"] == name && p["app"]["namespace"] == namespace
            || c.created().is_some_and(|e| e.app() == name && e.namespace() == namespace))
        || c.pod().is_some_and(|(app, _)| app == name)
}

/// An outcome of removing a file, gone already counting as done.
fn gone(result: std::io::Result<()>) -> std::io::Result<()> {
    match result {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// Removes deleted job records with their logs, and deleted commands.
fn remove_records(dir: &Path, jobs: &[String], commands: &[String]) -> anyhow::Result<()> {
    for id in jobs {
        gone(fs::remove_file(dir.join("jobs").join(format!("{id}.json"))))?;
        gone(fs::remove_dir_all(dir.join("artifacts").join(id)))?;
    }
    for id in commands {
        gone(fs::remove_file(dir.join("commands").join(format!("{id}.json"))))?;
    }
    Ok(())
}

fn response_error(e: anyhow::Error) -> Response {
    if e.downcast_ref::<serde_json::Error>().is_some() {
        return (StatusCode::BAD_REQUEST, "invalid JSON request").into_response();
    }
    if let Some(e) = e.downcast_ref::<crate::fleet::RequestRejection>() {
        (StatusCode::from_u16(e.status).unwrap(), e.message.clone()).into_response()
    } else {
        tracing::error!(error=%e, "batch control operation failed");
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "batch control operation failed",
        )
            .into_response()
    }
}

use fleet_proto::model::v1::{WorkloadTemplate, Job, CommandRecord, NodeReport, ScaleStatus, AppDeployment, ProofJob, ProofJobState, ProofRecord};
use fleet_proto::fleet::v1::ProofKind;
use fleet_proto::stage::v1::Status as StageStatus;
use fleet_proto::workload::{command as message, Batch, Entry, EntryMut, Resources, Submission, SubmissionMut};

use records::{Record, Records};
use crate::log_relay::LogChunk;

/// A job is open until it is finished, its quota released and no stop is pending.
impl Record for Job {
    fn open(&self) -> bool {
        !terminal(self.state()) || self.quota_held || self.stop.is_some()
    }
}

/// A command is open until its node has run it. Launch, cancel and preemption commands are
/// also found by their job, done ones too: none is ever sent twice.
impl Record for CommandRecord {
    fn open(&self) -> bool {
        !self.done
    }
    fn subject(&self) -> Option<&str> {
        let job_operation = [NodeOperation::LaunchJob, NodeOperation::CancelJob, NodeOperation::PreemptJob]
            .iter()
            .any(|o| self.operation == *o as i32);
        job_operation.then(|| self.job_id()).flatten()
    }
}

struct NodeSession {
    session: String,
    seen: f64,
    report: NodeReport,
    draining: bool,
    /// Its agent stopped and said so: the next agent's session takes over at once, without
    /// waiting for this one to go quiet. The node counts as connected until then, as before.
    ended: bool,
}
#[derive(Default)]
struct WorkloadState {
    apps: BTreeMap<String, WorkloadTemplate>,
    jobs: Records<Job>,
    commands: Records<CommandRecord>,
    workers: BTreeMap<String, NodeSession>,
    deployments: BTreeMap<String, AppDeployment>,
    policy_preparations: BTreeMap<String, trusted_shim::contracts::ExecutionIdentity>,
    /// Pods of apps with pods, by `{app}.{key}`, and the kept revisions of their apps'
    /// templates, by name.
    pods: BTreeMap<String, pods::Pod>,
    revisions: BTreeMap<String, pods::Revision>,
}

pub struct WorkloadController {
    fleet: Arc<Scheduler>,
    cluster: String,
    dir: PathBuf,
    inner: WorkloadLock,
    ops: tokio::sync::Mutex<()>,
    notify: tokio::sync::Notify,
    pub(crate) policy: Option<Arc<crate::policy_gateway::PolicyGateway>>,
    pub(crate) deliveries: crate::runtime_delivery::DeliveryQueue,
    /// Reported proofs stored today, by app ("namespace/app"): (UTC day, count).
    reported: Mutex<std::collections::HashMap<String, (u64, u32)>>,
}
/// Workload state behind the scheduler's execution fence. `lock` is for any
/// change: it takes the fence exclusively, so it waits for in-flight execution
/// guards. `read` cannot change anything and does not wait for them, so views
/// and guard validation never stall behind a policy ledger write.
struct WorkloadLock {
    fleet: Arc<Scheduler>,
    state: Mutex<WorkloadState>,
}

struct WorkloadWrite<'a> {
    // Declared first, so the state is released before the fence.
    state: parking_lot::MutexGuard<'a, WorkloadState>,
    _fence: parking_lot::RwLockWriteGuard<'a, ()>,
}

struct WorkloadRead<'a>(parking_lot::MutexGuard<'a, WorkloadState>);

impl WorkloadLock {
    fn lock(&self) -> WorkloadWrite<'_> {
        let fence = self.fleet.execution_fence.write();
        WorkloadWrite { state: self.state.lock(), _fence: fence }
    }
    fn read(&self) -> WorkloadRead<'_> {
        WorkloadRead(self.state.lock())
    }
}

impl std::ops::Deref for WorkloadWrite<'_> {
    type Target = WorkloadState;
    fn deref(&self) -> &WorkloadState {
        &self.state
    }
}

impl std::ops::DerefMut for WorkloadWrite<'_> {
    fn deref_mut(&mut self) -> &mut WorkloadState {
        &mut self.state
    }
}

impl std::ops::Deref for WorkloadRead<'_> {
    type Target = WorkloadState;
    fn deref(&self) -> &WorkloadState {
        &self.0
    }
}

impl WorkloadController {
    pub fn new(fleet: Arc<Scheduler>, cluster: String) -> anyhow::Result<Self> {
        let controller = Self::load(fleet, cluster)?;
        controller.forget_deleted()?;
        Ok(controller)
    }

    /// Reads every record of the data directory, changing none.
    pub(crate) fn load(fleet: Arc<Scheduler>, cluster: String) -> anyhow::Result<Self> {
        let dir = fleet.cfg.data_dir.join("workloads");
        for name in ["apps", "jobs", "commands", "artifacts", "deployments", "policy-preparations", "pods", "revisions"] {
            fs::create_dir_all(dir.join(name))?;
        }
        let mut inner = WorkloadState::default();
        for v in load::<WorkloadTemplate>(&dir.join("apps"))? {
            inner.apps.insert(v.name.clone(), v);
        }
        for v in load::<Job>(&dir.join("jobs"))? {
            inner.jobs.insert(v.id.clone(), v);
        }
        for v in load::<CommandRecord>(&dir.join("commands"))? {
            inner.commands.insert(v.id.clone(), v);
        }
        for v in load::<AppDeployment>(&dir.join("deployments"))? {
            inner
                .deployments
                .insert(format!("{}-{}", v.worker, v.entry().name()), v);
        }
        for v in load::<pods::Pod>(&dir.join("pods"))? {
            inner.pods.insert(pods::pod_id(&v.app, &v.key), v);
        }
        for v in load::<pods::Revision>(&dir.join("revisions"))? {
            inner.revisions.insert(fleet_proto::workload::revision(&v.template), v);
        }
        for v in load::<fleet_proto::model::v1::RuntimeExecutionIdentity>(&dir.join("policy-preparations"))? {
            let v = crate::policy_gateway::identity(v);
            anyhow::ensure!(inner.policy_preparations.insert(policy::preparation_key(&v)?, v).is_none(),
                "duplicate durable policy preparation");
        }
        let policy = crate::policy_gateway::PolicyGateway::open(&fleet.cfg)?;
        Ok(Self {
            deliveries: crate::runtime_delivery::DeliveryQueue::open(&dir.join("runtime-deliveries"))?,
            reported: Mutex::default(),
            inner: WorkloadLock { fleet: fleet.clone(), state: Mutex::new(inner) },
            fleet,
            cluster,
            dir,
            ops: tokio::sync::Mutex::new(()),
            notify: tokio::sync::Notify::new(),
            policy,
        })
    }
    pub(crate) fn fleet(&self) -> &Arc<Scheduler> {
        &self.fleet
    }

    /// Mirrors a prover's state onto its proof app. A prover whose app is not registered has
    /// nothing to mirror: that must not fail the heartbeat or scale pass carrying it, or every
    /// later node result is rejected with it.
    pub(super) async fn sync_app_record(&self, entry: Entry<'_>, disabled: bool) -> anyhow::Result<()> {
        let (namespace, app) = (entry.namespace(), entry.app());
        if !self.fleet.app_known(namespace, app) {
            if entry.is_prover() {
                tracing::warn!(entry = entry.name(), app, "prover's proof app is not registered");
            }
            return Ok(());
        }
        self.fleet.set_app_disabled(namespace, app, disabled).await.map(drop)
    }

    /// Drops a deployment record, its allocation already released. Nothing else removes one, and a
    /// stale record can restart its app or claim its app's worker slot.
    fn forget_deployment(&self, key: &str) -> anyhow::Result<()> {
        let Some(intent) = self.inner.lock().deployments.remove(key) else {
            return Ok(());
        };
        match std::fs::remove_file(self.dir.join("deployments").join(format!("{key}.json"))) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
            _ => {}
        }
        // Its node no longer runs the app, unless it has another entry of it.
        let (app, namespace) = (intent.entry().app().to_owned(), intent.entry().namespace().to_owned());
        let template = {
            let i = self.inner.lock();
            let elsewhere = i.deployments.values()
                .any(|d| d.worker == intent.worker && d.entry().app() == app && d.entry().namespace() == namespace);
            i.apps.get(&app).filter(|a| a.persistent && a.namespace == namespace && !elsewhere && a.workers.contains(&intent.worker)).cloned()
        };
        if let Some(mut template) = template {
            template.workers.retain(|w| *w != intent.worker);
            self.save("apps", &app, &template)?;
            self.inner.lock().apps.insert(app, template);
        }
        tracing::info!(deployment = key, "deployment record removed: its node no longer configures it");
        Ok(())
    }

    /// The node reports every app its configuration has, so one it stopped reporting was
    /// removed from it. Its record goes once nothing about it is still open.
    fn forget_unreported_deployments(&self, worker: &str, reported: &[String]) -> anyhow::Result<()> {
        let candidates: Vec<(String, String)> = {
            let i = self.inner.lock();
            i.deployments.iter()
                .filter(|(_, intent)| {
                    let name = intent.entry().name();
                    intent.worker == worker && intent.disabled
                        && !intent.scale.as_ref().is_some_and(ScaleStatus::pending)
                        && !reported.iter().any(|r| r == name)
                        && !i.commands.open().any(|c| c.changes_entry(worker, name))
                })
                .map(|(key, intent)| (key.clone(), intent.entry().namespace().to_owned()))
                .collect()
        };
        for (key, namespace) in candidates {
            if !self.fleet.allocations(&namespace).iter().any(|a| a.id == format!("deployment:{key}")) {
                self.forget_deployment(&key)?;
            }
        }
        Ok(())
    }

    /// An app-level node message's address for `app` in `namespace`; the node finds the
    /// entries that run the app.
    pub(super) fn app_message(&self, namespace: &str, app: &str) -> Value {
        let name = self.fleet.namespace(namespace).map(|n| n.name).unwrap_or_default();
        message::app(namespace, &name, app)
    }

    /// Sends an app-level change (`message::remove()` or `message::set(..)`) for `address`'s
    /// app, entry or batch to `workers`. A command waits in the scheduler while its node is offline.
    pub(super) fn tell_nodes<'a>(&self, workers: impl IntoIterator<Item = &'a String>, address: Value, change: Value) -> anyhow::Result<Vec<String>> {
        let message = message::with(address, &change);
        workers.into_iter().map(|worker| self.command(worker, NodeOperation::App, message.clone())).collect()
    }

    /// Tells every node that `app` was deleted from `namespace`. Each removes the entries it
    /// configures for it with what they hold on it, and `files`, which the app's proof jobs
    /// left in its storage, but keeps what the nodes' other apps and batches use. Returns the
    /// nodes told.
    pub(crate) fn remove_app(&self, namespace: &str, app: &str, files: &[String]) -> anyhow::Result<Vec<String>> {
        // Its nodes, and every other connected since the scheduler started: one that is offline
        // gets the message when it is back.
        let workers: Vec<String> = {
            let i = self.inner.lock();
            let mine = i.apps.get(app).filter(|a| a.namespace == namespace).map(|a| a.workers.clone()).unwrap_or_default();
            i.workers.keys().cloned().chain(mine).collect::<std::collections::BTreeSet<_>>().into_iter().collect()
        };
        let change = json!({"remove": true, "delete": {"keep": self.paths_in_use(app), "files": files}});
        self.tell_nodes(&workers, self.app_message(namespace, app), change)?;
        Ok(workers)
    }

    /// The host paths that the apps and batches its nodes report use, but `name`'s. Deleting
    /// `name` keeps them on every node, and what holds or lies in one of them.
    fn paths_in_use(&self, name: &str) -> Vec<String> {
        let i = self.inner.lock();
        let mut paths = std::collections::BTreeSet::new();
        for w in i.workers.values() {
            for e in w.report.entries().filter(|e| e.app() != name) {
                for key in ["workdir", "proof_storage_root"] {
                    paths.extend(e.0[key].as_str().map(str::to_owned));
                }
                for volume in e.0["volumes"].as_array().into_iter().flatten().filter_map(Value::as_str) {
                    paths.insert(volume.split(':').next().unwrap_or(volume).to_owned());
                }
            }
            for (_, spec) in w.report.batches.iter().filter(|(batch, _)| batch.as_str() != name) {
                paths.extend(spec["allow"].as_array().into_iter().flatten().filter_map(Value::as_str).map(str::to_owned));
            }
        }
        paths.into_iter().collect()
    }

    /// Deletes app or batch `name` of `namespace`, once nothing of it runs. What the control
    /// host holds of it goes at once: its job records with their logs, and the commands about
    /// them and it. Its own record stays, marked deleted, until its nodes have removed it
    /// (`forget_deleted`), so that a node report sent before then can't bring it back. Each
    /// node removes its configuration and what it holds of it: a batch's job directories; an
    /// app's replicas, their logs, its workers' directories and `files`, which its proof jobs
    /// left in its storage. Returns what it deleted and the nodes it told, and the files of
    /// the records, to remove once the operation lock is released.
    fn delete(&self, namespace: &str, name: &str, files: Vec<String>) -> anyhow::Result<(Value, RecordFiles)> {
        let template = self.inner.lock().apps.get(name).filter(|a| a.namespace == namespace).cloned();
        let batch = template.as_ref().is_some_and(|a| !a.persistent);
        if let Some(mut t) = template.clone() {
            t.removed = true;
            self.save("apps", name, &t)?;
            self.inner.lock().apps.insert(name.into(), t);
            // Its pods are gone by now; so go its revisions.
            self.forget_revisions(name, 0)?;
            // Its policy goes with it: an app created under the name later starts with none.
            if self.policy.as_ref().is_some_and(|p| p.openshell.is_some()) {
                crate::openshell::remove_app_policy(self, namespace, name)
                    .map_err(|_| fail(503, "the app's policy could not be removed"))?;
            }
        }
        // Its deployments go once their nodes report them no more, which needs them disabled.
        let enabled: Vec<(String, AppDeployment)> = self.inner.lock().deployments.iter()
            .filter(|(_, d)| !d.disabled && d.entry().app() == name && d.entry().namespace() == namespace)
            .map(|(key, d)| (key.clone(), d.clone()))
            .collect();
        for (key, mut d) in enabled {
            d.disabled = true;
            self.save("deployments", &key, &d)?;
            self.inner.lock().deployments.insert(key, d);
        }
        let (jobs, commands, shown, on) = {
            let mut i = self.inner.lock();
            let jobs: Vec<String> = i.jobs.values().filter(|r| r.batch == name).map(|r| r.id.clone()).collect();
            let ids: HashSet<&str> = jobs.iter().map(String::as_str).collect();
            let commands: Vec<String> = i.commands.values()
                .filter(|c| c.job_id().is_some_and(|id| ids.contains(id)) || c.done && about(c, namespace, name))
                .map(|c| c.id.clone())
                .collect();
            // Where each job's directory is; an earlier release's purge removed it already.
            let (mut shown, mut on) = (0, BTreeMap::<String, Vec<String>>::new());
            for id in &jobs {
                let r = i.jobs.remove(id).expect("listed above");
                if !r.purged {
                    shown += 1;
                    if let Some(worker) = r.worker {
                        on.entry(worker).or_default().push(r.id);
                    }
                }
            }
            for id in &commands {
                i.commands.remove(id);
            }
            (jobs, commands, shown, on)
        };
        let nodes = if batch {
            let mut workers: std::collections::BTreeSet<String> = template.iter().flat_map(|t| t.workers.clone()).collect();
            workers.extend(on.keys().cloned());
            for worker in &workers {
                let jobs = on.get(worker).cloned().unwrap_or_default();
                let change = json!({"remove": true, "delete": {"jobs": jobs}});
                self.command(worker, NodeOperation::App, message::with(message::batch(name), &change))?;
            }
            workers.into_iter().collect()
        } else {
            self.remove_app(namespace, name, &files)?
        };
        tracing::info!(name, jobs = shown, ?nodes, "deleted; its nodes remove what they hold of it");
        Ok((json!({"name": name, "removed": true, "jobs_deleted": shown, "nodes": nodes}), (jobs, commands)))
    }

    /// Forgets the batch jobs finished over `days` ago: their records and logs, and the
    /// commands about them. A job's directory on its node stays. So does every command about
    /// an app: its deployments, replicas and pods name the ones that started them.
    pub(crate) async fn forget_history(&self, days: u32) -> anyhow::Result<()> {
        use NodeOperation::{CancelJob, LaunchJob, PreemptJob, PurgeJob};
        let before = crate::fleet::now_ms() as f64 / 1000.0 - f64::from(days) * 86_400.0;
        let (jobs, commands) = {
            let mut i = self.inner.lock();
            // Its node reports a job until its logs are here, and would bring its record back.
            let jobs: Vec<String> = i.jobs.values()
                .filter(|r| !r.open() && (r.logs_ready || r.purged) && r.finished_at().is_some_and(|t| t < before)
                    && i.commands.about(&r.id).all(|c| c.done))
                .map(|r| r.id.clone())
                .collect();
            let ids: HashSet<&str> = jobs.iter().map(String::as_str).collect();
            let commands: Vec<String> = i.commands.values()
                .filter(|c| c.done && [LaunchJob, CancelJob, PreemptJob, PurgeJob].iter().any(|o| c.is(*o))
                    && c.job_id().is_some_and(|id| ids.contains(id)))
                .map(|c| c.id.clone())
                .collect();
            for id in &jobs {
                i.jobs.remove(id);
            }
            for id in &commands {
                i.commands.remove(id);
            }
            (jobs, commands)
        };
        if !jobs.is_empty() {
            tracing::info!(days, jobs = jobs.len(), commands = commands.len(), "forgetting finished batch jobs");
        }
        self.remove_files((jobs, commands)).await
    }

    /// Removes the files of records `delete` or `forget_history` dropped.
    async fn remove_files(&self, (jobs, commands): RecordFiles) -> anyhow::Result<()> {
        let dir = self.dir.clone();
        tokio::task::spawn_blocking(move || remove_records(&dir, &jobs, &commands)).await?
    }

    /// Forgets the deleted apps and batches that their nodes have removed: the record of each,
    /// and the commands about it. One that a node failed to remove stays until it is deleted
    /// again, and so does a batch deleted by an earlier release, while the job records that
    /// release left are there (it goes with the ones that release purged).
    fn forget_deleted(&self) -> anyhow::Result<()> {
        let (names, jobs, commands) = {
            let mut i = self.inner.lock();
            let deleted: Vec<(String, String)> = i.apps.values().filter(|a| a.removed)
                .map(|a| (a.namespace.clone(), a.name.clone())).collect();
            if deleted.is_empty() {
                return Ok(());
            }
            let shown: HashSet<&str> = i.jobs.values().filter(|r| !r.purged).map(|r| r.batch.as_str()).collect();
            let gone: Vec<(String, String)> = deleted.into_iter()
                .filter(|(namespace, name)| !shown.contains(name.as_str())
                    && !i.commands.values().any(|c| about(c, namespace, name) && (!c.done || c.deletes().is_some() && c.error.is_some())))
                .collect();
            let names: HashSet<&str> = gone.iter().map(|(_, name)| name.as_str()).collect();
            let jobs: Vec<String> = i.jobs.values().filter(|r| names.contains(r.batch.as_str())).map(|r| r.id.clone()).collect();
            let ids: HashSet<&str> = jobs.iter().map(String::as_str).collect();
            let commands: Vec<String> = i.commands.values()
                .filter(|c| c.job_id().is_some_and(|id| ids.contains(id)) || gone.iter().any(|(namespace, name)| about(c, namespace, name)))
                .map(|c| c.id.clone())
                .collect();
            for id in &jobs {
                i.jobs.remove(id);
            }
            for id in &commands {
                i.commands.remove(id);
            }
            for (_, name) in &gone {
                i.apps.remove(name);
            }
            (gone.into_iter().map(|(_, name)| name).collect::<Vec<_>>(), jobs, commands)
        };
        for name in &names {
            gone(fs::remove_file(self.dir.join("apps").join(format!("{name}.json"))))?;
        }
        remove_records(&self.dir, &jobs, &commands)?;
        if !names.is_empty() {
            tracing::info!(?names, "deleted apps and batches forgotten: their nodes removed them");
        }
        Ok(())
    }

    fn save(&self, kind: &str, id: &str, value: &impl Serialize) -> anyhow::Result<()> {
        atomic(
            &self.dir.join(kind).join(format!("{id}.json")),
            &serde_json::to_vec(value)?,
        )
    }
    fn command(
        &self,
        worker: &str,
        operation: NodeOperation,
        parameters: Value,
    ) -> anyhow::Result<String> {
        let mut inner = self.inner.lock();
        if operation == NodeOperation::SetApp && parameters["disabled"] != true {
            let entry = Entry(&parameters["app"]);
            if entry.runtime_capability().is_some() && !inner.workers.get(worker).is_some_and(|w| w.report.supports_runtime(entry)) {
                return Err(fail(409, "node does not support the selected runtime"));
            }
        }
        let c = CommandRecord {
            id: uuid::Uuid::new_v4().to_string(),
            worker: worker.into(),
            operation: operation as i32,
            parameters: parameters.into(),
            done: false,
            result: Value::Null.into(),
            error: None,
            admitted: operation != NodeOperation::SetApp,
        };
        let same = |o: &&CommandRecord| {
            (!o.done || operation == NodeOperation::LaunchJob)
                && o.worker == worker
                && o.is(operation)
                && o.parameters == c.parameters
        };
        let found = match c.job_id() {
            Some(job) if matches!(operation, NodeOperation::LaunchJob | NodeOperation::CancelJob | NodeOperation::PreemptJob) => {
                inner.commands.about(job).find(same)
            }
            _ => inner.commands.open().find(same),
        };
        if let Some(o) = found {
            return Ok(o.id.clone());
        }
        if c.is(NodeOperation::SetApp) {
            let entry = c.entry();
            let key = format!("{}-{}", worker, entry.name());
            if inner.deployments.get(&key)
                .and_then(|s| s.scale.as_ref()).is_some_and(|s| s.pending() && c.scale_id() != Some(s.id())) {
                return Err(fail(409, "app scaling is already pending"));
            }
            // An operation still waiting for capacity was never sent to the node, so a newer one
            // replaces it. Without this an app that cannot be placed could not be disabled or scaled.
            let waiting: Vec<_> = inner.commands.open().filter(|o| o.changes_entry(worker, entry.name()) && !o.admitted)
                .map(|o| o.id.clone()).collect();
            for id in waiting {
                let replaced = inner.commands.update(&id, |o| {
                    o.done = true;
                    o.error = Some("replaced by a newer app operation before it was sent to the node".into());
                    o.clone()
                });
                if let Some(o) = replaced {
                    self.save("commands", &id, &o)?;
                }
            }
            if inner.commands.open().any(|o| o.changes_entry(worker, entry.name())) {
                return Err(fail(409, "an app operation is already pending"));
            }
            let intent = AppDeployment {
                worker: worker.into(),
                spec: entry.0.clone().into(),
                disabled: !c.starts(),
                scale: inner.deployments.get(&key)
                    .and_then(|s| s.scale.as_ref().filter(|_| c.scale_id().is_some() || c.scale_cleanup()).cloned()),
            };
            self.save("deployments", &key, &intent)?;
            inner.deployments.insert(key, intent);
        }
        self.save("commands", &c.id, &c)?;
        let id = c.id.clone();
        inner.commands.insert(id.clone(), c);
        self.notify.notify_waiters();
        Ok(id)
    }
    pub fn worker_status(&self) -> Vec<Value> {
        let proofs = self.fleet.status().nodes;
        let inner = self.inner.lock();
        inner.workers.iter().map(|(id, w)| {
            let busy = inner.jobs.open()
                .filter(|r| r.worker.as_deref() == Some(id) && !terminal(r.state()))
                .map(|r| r.id.clone())
                .chain(proofs.iter().filter(|n| n.machine == w.report.machine).filter_map(|n| n.busy.clone()),
                    )
                .collect::<Vec<_>>();
            let apps = w.report.entries().map(Entry::app).collect::<Vec<_>>();
            // What the node's enabled apps reserve, beside the hard limits of those that set
            // them: limits beyond its CPUs mean the node is overcommitted.
            let (mut reserved, mut cpu_limits, mut memory_limits) = (0.0, 0.0, 0.0);
            for e in w.report.entries().filter(|e| !e.disabled() && matches!(e.kind(), "app" | "ziren-gpu" | "ziren-cpu")) {
                let n = e.replicas() as f64;
                reserved += e.cpus() * n;
                cpu_limits += e.cpu_limit().unwrap_or(0.0) * n;
                memory_limits += e.memory_limit_gb().unwrap_or(0.0) * n;
            }
            json!({"id":id,"name":id,"backend":"shim",
                "reserved_cpus":reserved,"cpu_limits":cpu_limits,"memory_limits_gb":memory_limits,
                "gpus":w.report.total_gpus,"cpus":w.report.total_cpus,"machine":w.report.machine,
                "agent_version":w.report.agent_version,"hardware":w.report.hardware,
                // What decides which runtimes and settings the node can run.
                "runtime_capabilities":w.report.runtime_capabilities.iter().collect::<std::collections::BTreeSet<_>>(),
                "free_gpus":w.report.free_gpus,"free_cpus":w.report.free_cpus,
                "ready":w.report.ready && now()-w.seen<30.0 && !w.draining,"draining":w.draining,
                "busy":(!busy.is_empty()).then(||busy.join(", ")),"apps":apps,
                "batches":w.report.batches.keys().collect::<Vec<_>>(),
                "heartbeat_age_ms":((now()-w.seen)*1000.0) as u64})
        }).collect()
    }
    pub fn drain_worker(&self, id: &str, draining: bool) -> bool {
        let mut inner = self.inner.lock();
        let Some(worker) = inner.workers.get_mut(id) else { return false; };
        worker.draining = draining;
        self.fleet.set_machine_drain(&worker.report.machine, draining);
        true
    }
    fn visible(
        &self,
        namespace: &str,
        tag: Option<&str>,
        principal: Option<&Token>,
        q: &BTreeMap<String, String>,
    ) -> bool {
        if let Some(c) = principal {
            if c.namespace.as_deref() != Some(namespace) || c.tag.as_deref() != tag {
                return false;
            }
        }
        if let Some(n) = q.get("namespace") {
            if self.fleet.namespace(n).is_none_or(|n| n.id != namespace) {
                return false;
            }
        }
        if let Some(t) = q.get("tag") {
            if t.as_str() != tag.unwrap_or("") {
                return false;
            }
        }
        true
    }
    fn app_visible(&self, app: &WorkloadTemplate, principal: Option<&Token>, q: &BTreeMap<String, String>,
    ) -> bool {
        let selected = principal.and_then(|c| c.tag.as_deref())
            .or_else(|| q.get("tag").map(String::as_str));
        let fixed = app.fixed_tag();
        self.visible(&app.namespace, selected, principal, q)
            && fixed.is_none_or(|tag| {
                if principal.is_some() { selected == Some(tag) }
                else { selected.is_none_or(|selected| selected == tag)
                }
            })
    }
    fn scope(
        &self,
        principal: Option<&Token>,
        q: &BTreeMap<String, String>,
        reference: Option<&str>,
    ) -> anyhow::Result<(String, Option<String>)> {
        let reference = reference
            .or_else(|| q.get("namespace").map(String::as_str))
            .or_else(|| principal.and_then(|p| p.namespace.as_deref()))
            .ok_or_else(|| fail(400, "namespace: an existing namespace is required"))?;
        let n = self
            .fleet
            .namespace(reference)
            .ok_or_else(|| fail(404, "unknown namespace"))?;
        if n.suspended_ms.is_some() {
            return Err(fail(403, "namespace is suspended"));
        }
        let tag = principal
            .and_then(|p| p.tag.clone())
            .or_else(|| q.get("tag").filter(|t| !t.is_empty()).cloned());
        if !self.visible(&n.id, tag.as_deref(), principal, q) {
            return Err(fail(403, "another namespace or tag cannot be selected"));
        }
        if let Some(t) = &tag {
            fleet_proto::models::validate_tag(t).map_err(|e| fail(400, e.to_string()))?;
        }
        Ok((n.id, tag))
    }
    fn require_admin_settings(c: Option<&Token>, settings: &serde_json::Map<String, Value>, keys: &[&str]) -> anyhow::Result<()> {
        if c.is_some() {
            if let Some(key) = keys.iter().find(|key| settings.contains_key(**key)) {
                return Err(fail(403, format!("{key} requires administrator credentials")));
            }
        }
        Ok(())
    }
    fn require_deployment_scope(&self, c: Option<&Token>, namespace: &str, app: &str, node: Option<&str>,
    ) -> anyhow::Result<()> {
        if let Some(c) = c {
            // An app on no node yet is its template.
            let tag = match self.unplaced(namespace, app).filter(|_| node.is_none()) {
                Some(template) => template.entry().tag().map(str::to_owned),
                None => self.app_deployment(namespace, app, node)?.1.entry().tag().map(str::to_owned),
            };
            if tag.is_some_and(|tag| c.tag.as_deref() != Some(tag.as_str())) {
                return Err(fail(403, "another tag cannot be selected"));
            }
        }
        Ok(())
    }
    /// A token's tag must cover the app's template, or every deployment once it is placed.
    fn require_app_scope(&self, c: Option<&Token>, namespace: &str, app: &str) -> anyhow::Result<()> {
        let Some(c) = c else { return Ok(()) };
        let tags: Vec<Option<String>> = match self.unplaced(namespace, app) {
            Some(template) => vec![template.entry().tag().map(str::to_owned)],
            None => self.app_deployment_list(namespace, app, None).into_iter()
                .map(|(_, d)| d.entry().tag().map(str::to_owned)).collect(),
        };
        if tags.is_empty() {
            return Err(fail(404, "the app runs on no node (enable it to place it)"));
        }
        if tags.iter().flatten().any(|tag| c.tag.as_deref() != Some(tag.as_str())) {
            return Err(fail(403, "another tag cannot be selected"));
        }
        Ok(())
    }
    fn job(
        &self,
        id: &str,
        c: Option<&Token>,
        q: &BTreeMap<String, String>,
    ) -> anyhow::Result<Job> {
        let r = self
            .inner
            .lock()
            .jobs
            .get(id)
            .filter(|r| !r.purged)
            .cloned()
            .ok_or_else(|| fail(404, "no such batch job"))?;
        if !self.visible(&r.namespace, r.tag.as_deref(), c, q) {
            return Err(fail(404, "no such batch job"));
        }
        Ok(r)
    }
    /// The deployments among `keys` whose node is connected.
    fn online(&self, keys: &[String]) -> Vec<String> {
        let i = self.inner.lock();
        keys.iter().filter(|k| i.deployments.get(*k).and_then(|d| i.workers.get(&d.worker)).is_some_and(|w| now() - w.seen < 30.0)).cloned().collect()
    }

    /// What of app or batch `app` may still run, each with how to stop it; nothing when it can
    /// be deleted. Deleting an app or a batch is the same operation: it is refused while any
    /// of its work runs or may run. A batch's work is its jobs, queued or running. An app's
    /// is its replicas: it is disabled first, and every node that configures it confirms them
    /// stopped. An offline node can't, so it holds the delete until it's back.
    fn still_running(&self, app: &WorkloadTemplate) -> Vec<String> {
        let name = app.name.as_str();
        let i = self.inner.lock();
        let mut running = Vec::new();
        let jobs = i.jobs.open().filter(|r| r.batch == name && (!terminal(r.state()) || r.quota_held)).count();
        if jobs > 0 {
            running.push(format!("{jobs} job(s) queued or running: cancel them or let them finish"));
        }
        if !app.persistent {
            return running;
        }
        let pods = i.pods.values().filter(|m| m.app == name).count();
        if pods > 0 {
            running.push(format!("it has {pods} pod(s): delete them first"));
        }
        // A deleted app's nodes stop it as they remove it.
        if !app.disabled() && !app.removed {
            running.push(format!("it is enabled: disable it first (fleetctl app disable {name})"));
            return running;
        }
        for worker in &app.workers {
            match i.workers.get(worker).filter(|w| now() - w.seen < 30.0) {
                None => running.push(format!("node {worker} is offline, so it can't confirm its replicas stopped")),
                // A node that no longer configures it has nothing of it left.
                Some(w) => if w.report.entries().any(|e| e.name() == name && !e.cleaned()) {
                    running.push(format!("its replicas on node {worker} are still stopping"));
                },
            }
        }
        running
    }

    /// Whether `namespace` has an app or batch named `name`: one created here, a deleted one
    /// its nodes are still removing, one with pods, a registered proof app, or an entry a
    /// node configures.
    pub(crate) fn has_workload(&self, namespace: &str, name: &str) -> bool {
        let i = self.inner.lock();
        i.apps.get(name).is_some_and(|a| a.namespace == namespace)
            || i.pods.values().any(|m| m.namespace == namespace && m.app == name)
            || i.deployments.values().map(AppDeployment::entry)
                .any(|e| e.namespace() == namespace && (e.app() == name || e.name() == name))
            || self.fleet.app_known(namespace, name)
    }

    /// Holds off creating apps and batches, for a caller acting on a name being unused.
    pub(crate) async fn hold_creation(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.ops.lock().await
    }

    /// Refuses `name` while a deleted app or batch of that name is not gone yet.
    pub(super) fn ensure_name_free(&self, name: &str) -> anyhow::Result<()> {
        if self.inner.lock().apps.get(name).is_some_and(|a| a.removed) {
            return Err(fail(409, format!("{name} is deleted, but not gone yet: its nodes are still removing it, \
                or it keeps job records from an earlier release. Delete it again to finish, then reuse the name")));
        }
        Ok(())
    }

    /// Whether a batch still has job records (not purged).
    fn has_jobs(&self, batch: &str) -> bool {
        self.inner.lock().jobs.values().any(|r| r.batch == batch && !r.purged)
    }
    async fn submit(
        &self,
        batch: &str,
        mut request: Value,
        c: Option<&Token>,
        q: &BTreeMap<String, String>,
    ) -> anyhow::Result<Value> {
        let _ops = self.ops.lock().await;
        check_submission(&request)?;
        let name = batch.to_string();
        let app = self
            .inner
            .lock()
            .apps
            .get(&name)
            .filter(|a| !a.removed)
            .cloned()
            .ok_or_else(|| fail(404, "unknown batch"))?;
        // Only those who can see a batch submit to it: a batch fixed to a tag takes that tag's
        // jobs, which then run with its mounts, user and environment.
        if !self.app_visible(&app, c, q) {
            return Err(fail(404, "unknown batch"));
        }
        if app.persistent || app.disabled() {
            return Err(fail(409, "app does not accept batch jobs"));
        }
        let mut selectors = q.clone();
        selectors
            .entry("namespace".into())
            .or_insert(app.namespace.clone());
        // An admin's job on a tagged batch is that tag's, so it counts against that tag's quota.
        if let Some(tag) = app.fixed_tag() {
            selectors.entry("tag".into()).or_insert(tag.to_owned());
        }
        let (namespace, tag) = self.scope(c, &selectors, Some(&app.namespace))?;
        let submission = Submission(&request);
        if submission.command().is_none() {
            return Err(fail(400, "command: a non-empty list of strings"));
        }
        if submission.nodes() != 1 {
            return Err(fail(
                422,
                "a job runs on one machine; use one node",
            ));
        }
        let (gpus, cpus) = (submission.gpus(), submission.cpus());
        if !gpus.is_finite()
            || gpus < 0.0
            || cpus < 1
            || (gpus > 1.0 && gpus.fract() != 0.0)
            || gpus > app.batch().max_gpus()
        {
            return Err(fail(
                400,
                "invalid GPU/CPU request or batch GPU cap exceeded",
            ));
        }
        let n = self.fleet.namespace(&namespace).unwrap();
        let tq = n
            .tag_quotas
            .get(tag.as_deref().unwrap_or(""))
            .cloned()
            .unwrap_or_default();
        if !n.quota.fits(gpus, cpus as f64) || !tq.fits(gpus, cpus as f64) {
            return Err(fail(422, "job exceeds namespace/tag quota"));
        }
        if let Some(after) = submission.after() {
            self.job(after, c, &selectors)?;
        }
        let gpu_mem = submission.gpu_mem().unwrap_or_else(|| app.batch().default_gpu_mem_gb());
        if gpus > 0.0 && gpus < 1.0 && gpu_mem == 0 {
            return Err(fail(400, "fractional GPUs require a VRAM limit"));
        }
        if submission.mounts().iter().any(|m| {
            m.as_str()
                .is_none_or(|m| !path_allowed(m.split(':').next().unwrap_or(""), app.batch().allow()))
        }) {
            return Err(fail(403, "mount outside app allow roots"));
        }
        if c.is_some() && submission.names_log() {
            return Err(fail(403, "users must use job log storage"));
        }
        let waits = submission.after().is_some();
        SubmissionMut(&mut request).set_resources(gpus, cpus, gpu_mem);
        let base = Submission(&request).name();
        let base = if base.is_empty() { name.as_str() } else { base };
        let base: String = base
            .chars()
            .take(40)
            .map(|c| {
                if c.is_ascii_alphanumeric() || "_-".contains(c) {
                    c
                } else {
                    '-'
                }
            })
            .collect();
        let id = format!("{base}-{}", &uuid::Uuid::new_v4().simple().to_string()[..8]);
        let state = if waits { "waiting_dependency" } else { "waiting_quota" };
        let r = Job {
            id: id.clone(),
            lease: uuid::Uuid::new_v4().to_string(),
            owner: c.map_or("admin", |c| c.id.as_str()).into(),
            namespace,
            tag,
            batch: name,
            policy: app.spec,
            request: request.into(),
            worker: None,
            status: json!({"id":id,"state":state,"submitted_at":now(),"gpus_requested":gpus,"cpus":cpus,"gpu_mem_gb":gpu_mem,"gpus":[],"nodes":1,"priority":0}).into(),
            quota_held: false,
            stop: None,
            logs_ready: false,
            purged: false,
        };
        self.save("jobs", &id, &r)?;
        let v = r.value();
        self.inner.lock().jobs.insert(id, r);
        self.notify.notify_waiters();
        Ok(v)
    }
    /// Ends `worker`'s agent session `session`, which its agent sends as it stops: the agent
    /// that replaces it is admitted at once. Another session than the current one changes
    /// nothing, so one agent can't end another's.
    pub(crate) fn end_session(&self, worker: &str, session: &str) -> bool {
        let mut i = self.inner.lock();
        let Some(w) = i.workers.get_mut(worker).filter(|w| w.session == session) else {
            return false;
        };
        w.ended = true;
        tracing::info!(worker, "agent session ended; the next agent session takes over at once");
        true
    }
    async fn report(
        &self,
        worker_id: &str,
        session: &str,
        mut report: NodeReport,
    ) -> anyhow::Result<Vec<String>> {
        if !is_safe_id(worker_id)
            || worker_id.len() > 63
            || session.len() > 80
            || session.is_empty()
            || report.version != 3
        {
            return Err(fail(400, "invalid worker contract"));
        }
        if [
            report.total_gpus,
            report.total_cpus,
            report.free_gpus,
            report.free_cpus,
        ]
        .into_iter()
        .any(|v| !v.is_finite() || v < 0.0)
            || report.free_gpus > report.total_gpus + 1e-6
            || report.free_cpus > report.total_cpus + 1e-6
            || [(report.total_memory_bytes, report.free_memory_bytes), (report.total_disk_bytes, report.free_disk_bytes)]
                .iter().any(|(total, free)| free.is_some_and(|free| total.is_none_or(|total| free > total)))
        {
            return Err(fail(400, "invalid capacity"));
        }
        // A pod row it can't hold is dropped; the rest of the report still counts.
        report.pods.retain(|r| fleet_proto::workload::valid_pod_key(&r.key) && crate::fleet::valid_app_name(&r.app)
            && r.updated_at.is_finite() && r.error.as_ref().is_none_or(|e| e.len() <= 4096) && r.env_once_keys.len() <= 256);
        // Bad local runtime data withdraws that app's authority, but must not
        // suppress command acknowledgments or the other workloads' heartbeat.
        if report.runtime_instances.len() > 1024 { return Err(fail(400, "too many runtime instances")); }
        for raw in &mut report.apps {
            EntryMut(raw).redact_private_environment();
            let e = Entry(raw);
            let invalid = e.is_prover() && e.0.get("runtime").is_some() && e.0.as_object().is_none_or(|o|
                    fleet_proto::model::v1::RegisterAppRequest::validate_transport(o).is_err());
            if invalid && raw.is_object() {
                raw["runtime_error"] = json!("invalid runtime manifest; repair or drain this entry");
                raw["ready"] = json!(false);
                raw["cleaned"] = json!(false);
            }
        }
        let instances = std::mem::take(&mut report.runtime_instances);
        let mut probe = report.clone();
        for instance in &instances {
            probe.runtime_instances = vec![instance.clone()];
            let duplicate = instances.iter().filter(|other| other.execution.namespace == instance.execution.namespace
                && other.execution.allocation_id == instance.execution.allocation_id
                && other.execution.node_id == instance.execution.node_id).count() != 1;
            let refused = if duplicate { Some("another instance has its allocation".to_owned()) } else {
                probe.validate_runtime_instances().err().map(|e| e.to_string())
                    .or_else(|| report.entry(&instance.entry_name).is_none_or(|e| e.0.get("runtime_error").is_some())
                        .then(|| "its app's entry has a runtime error".to_owned()))
            };
            let Some(refused) = refused else {
                report.runtime_instances.push(instance.clone());
                continue;
            };
            // A pod's instance is its own: its app's other pods on the node stay reachable.
            if let Some(entry) = report.apps.iter_mut().find(|e| Entry(e).name() == instance.entry_name && Entry(e).pods().is_none()) {
                entry["ready"] = json!(false);
            }
            tracing::warn!(worker = worker_id, entry = %instance.entry_name, allocation = %instance.execution.allocation_id,
                generation = instance.execution.generation, reason = %refused, "quarantined invalid runtime observation");
        }
        for entry in &mut report.apps {
            let reference = Entry(entry).namespace_reference()
                .unwrap_or(crate::store::SYSTEM_NAMESPACE)
                .to_owned();
            let id = self.fleet.namespace(&reference).map(|n| n.id);
            EntryMut(entry).set_namespace(&reference, id.as_deref());
        }
        for spec in report.batches.values().chain(report.apps.iter()) {
            if let Some(tag) = Entry(spec).tag() {
                fleet_proto::models::validate_tag(tag).map_err(|e| fail(400, e.to_string()))?;
            }
        }
        let _ops = self.ops.lock().await;
        {
            let mut i = self.inner.lock();
            if i.workers
                .get(worker_id)
                .is_some_and(|w| w.session != session && !w.ended && now() - w.seen < 30.0)
            {
                return Err(fail(409, "another agent session is active for this worker"));
            }
            let draining = i.workers.get(worker_id).is_some_and(|w| w.draining);
            i.workers.insert(
                worker_id.into(),
                NodeSession {
                    session: session.into(),
                    seen: now(),
                    report: report.clone(),
                    draining,
                    ended: false,
                },
            );
        }
        for (name, mut spec) in report.batches.clone().into_iter().chain(
            report
                .apps
                .iter()
                .filter(|s| Entry(s).is_container() && s.get("runtime_error").is_none())
                .map(|s| (Entry(s).name().into(), s.clone())),
        ) {
            if !is_safe_id(&name) || !spec.is_object() {
                continue;
            }
            let reference = spec["namespace"]
                .as_str()
                .unwrap_or(crate::store::SYSTEM_NAMESPACE);
            let Some(namespace) = self.fleet.namespace(reference) else {
                continue;
            };
            spec["namespace"] = json!(namespace.id);
            EntryMut(&mut spec).default_priority();
            let persistent = Entry(&spec).is_container();
            let existing = self.inner.lock().apps.get(&name).cloned();
            // Apps and batches share one name space: a node's batch and app of the same
            // name would otherwise merge into one record. The one already known keeps the name.
            if existing.as_ref().is_some_and(|a| !a.removed && a.persistent != persistent) {
                tracing::warn!(app = %name, "node reports an app and a batch with the same name; ignoring the one that is not registered");
                continue;
            }
            let mut app = existing.unwrap_or(WorkloadTemplate {
                name: name.clone(),
                namespace: namespace.id.clone(),
                tag: None,
                spec,
                persistent,
                removed: false,
                workers: Vec::new(),
            });
            if app.namespace != namespace.id {
                continue;
            }
            if !app.workers.iter().any(|id| id == worker_id) {
                app.workers.push(worker_id.into());
            }
            self.save("apps", &name, &app)?;
            self.inner.lock().apps.insert(name, app);
        }
        for observed in report.entries() {
            let name = observed.name();
            if !is_safe_id(name)
                || observed.0.get("runtime_error").is_some()
                || !matches!(observed.kind(), "app" | "ziren-gpu" | "ziren-cpu")
                || observed.is_container() && self.inner.lock().apps.get(name).is_some_and(|a| !a.removed && !a.persistent)
            {
                continue;
            }
            let Some(namespace) = self.fleet.namespace(observed.namespace()) else {
                continue;
            };
            let key = format!("{worker_id}-{name}");
            let existing = { self.inner.lock().deployments.get(&key).cloned() };
            // An entry of a deleted app, which its node is about to remove.
            if existing.is_none() && self.inner.lock().apps.get(observed.app())
                .is_some_and(|a| a.removed && a.namespace == namespace.id) {
                continue;
            }
            let intent = if let Some(mut intent) = existing {
                // The app an entry runs, its program and its launch settings are the node's own
                // configuration, not resource-scale overrides.
                for field in Entry::NODE_OWNED {
                    match observed.0.get(field) {
                        Some(value) => intent.spec[field] = value.clone(),
                        // One the entry does not set is not null in the record: it is absent.
                        None => { intent.spec.as_object_mut().map(|spec| spec.remove(field)); }
                    }
                }
                self.save("deployments", &key, &intent)?;
                self.inner.lock().deployments.insert(key.clone(), intent.clone());
                intent
            } else {
                let mut spec = observed.0.clone();
                spec["namespace"] = json!(namespace.id);
                let intent = AppDeployment {
                    worker: worker_id.into(),
                    spec: spec.into(),
                    disabled: observed.disabled(),
                    scale: None,
                };
                self.save("deployments", &key, &intent)?;
                self.inner
                    .lock()
                    .deployments
                    .insert(key.clone(), intent.clone());
                intent
            };
            // An older/downgraded bridge cannot attest cleanup of a shim allocation.
            let supported = if intent.disabled { report.supports_cleanup(intent.entry()) } else { report.supports_runtime(intent.entry()) };
            if observed.is_container() {
                let id = format!("deployment:{key}");
                if observed.cleaned() && intent.disabled {
                    if supported {
                        self.fleet.release_job(&namespace.id, &id).await?;
                    }
                } else if observed.ready() || report.native_allocated(observed) {
                    // Resources the node reports in use stay accounted even while
                    // its capabilities are briefly incomplete: nothing else may be
                    // placed on them.
                    let need = observed.total(0.0);
                    self.fleet
                        .reserve_job(&namespace.id, observed.tag(), &id, need.gpus, need.cpus, true)
                        .await?;
                }
            }
            if !supported {
                continue;
            }
            let mismatch = observed.disabled() != intent.disabled
                || if intent.disabled { !observed.cleaned() } else { !observed.ready() && !report.native_allocated(observed) };
            let pending = {
                self.inner.lock().commands.open().any(|c| {
                    c.changes_entry(worker_id, name)
                        || !c.done && c.worker == worker_id && c.is(NodeOperation::App) && c.changed_entry() == name
                        // A start placed on another node: its own node removes its entry.
                        || !c.done && c.worker == worker_id && c.removes_app(observed.app())
                })
            };
            if !pending && !intent.scale.as_ref().is_some_and(ScaleStatus::pending)
                && !intent.scale.as_ref().is_some_and(ScaleStatus::failed)
                && !observed.same_resources(intent.entry())
            {
                // A node restart or local edit cannot replace the control plane's
                // desired allocation. Repair drift with the same drain/cleanup fences.
                let mut repaired = intent.clone();
                repaired.scale = Some(scaling::new_scale(self.with_priority(intent.spec.clone()), intent.disabled));
                self.save("deployments", &key, &repaired)?;
                self.inner.lock().deployments.insert(key.clone(), repaired);
                continue;
            }
            if mismatch && !pending && !intent.scale.as_ref().is_some_and(ScaleStatus::pending) {
                if intent.scale.as_ref().is_some_and(ScaleStatus::failed) {
                    // After a failed change the app stays down, its failure still shown.
                    if !observed.disabled() {
                        self.tell_nodes([&worker_id.to_owned()], message::entry(name), message::set(json!({"disabled": true})))?;
                    }
                    // Clean it up while any replica is still up, even once its allocation reads
                    // cleaned: a permanently refused launch reports its allocation cleaned but its
                    // actor stays alive holding the placement group's GPUs, which only a stop frees.
                    if !observed.cleaned() || observed.started() {
                        self.command(worker_id, NodeOperation::SetApp, message::clean_up(&intent.spec))?;
                    }
                } else if observed.disabled() != intent.disabled {
                    // The node's configuration drifted from the desired one: write it back like a scale.
                    let mut repaired = intent.clone();
                    repaired.scale = Some(scaling::new_scale(self.with_priority(intent.spec.clone()), intent.disabled));
                    self.save("deployments", &key, &repaired)?;
                    self.inner.lock().deployments.insert(key.clone(), repaired);
                } else if intent.disabled || !(observed.started() && observed.0["runtime"]["executor"] == "shim") {
                    // Configured as desired but not running as desired: start or stop it. A
                    // shim app whose replicas are started is its runtime's to make ready: its
                    // node keeps what runs until it is stopped, and would refuse a start.
                    self.command(worker_id, NodeOperation::SetApp,
                        message::set_app(&self.with_priority(intent.spec.clone()), intent.disabled))?;
                }
            }
        }
        self.forget_unreported_deployments(worker_id, &report.entries().map(|e| e.name().to_owned()).collect::<Vec<_>>())?;
        for incoming in &report.jobs {
            if !is_safe_id(&incoming.id) || !incoming.status.is_object() {
                continue;
            }
            let existing = { self.inner.lock().jobs.get(&incoming.id).cloned() };
            let mut r = if let Some(r) = existing.clone() {
                r
            } else {
                let batch = incoming.batch().to_string();
                let Some(app) = self.inner.lock().apps.get(&batch).filter(|a| !a.removed).cloned() else {
                    continue;
                };
                Job {
                    id: incoming.id.clone(),
                    lease: incoming.lease.clone(),
                    owner: incoming.owner().into(),
                    namespace: app.namespace,
                    tag: incoming.tag().map(str::to_owned),
                    batch,
                    policy: incoming.policy().clone().into(),
                    request: incoming.submission().into(),
                    worker: Some(worker_id.into()),
                    status: incoming.status.clone(),
                    quota_held: false,
                    stop: None,
                    logs_ready: incoming.logs_ready,
                    purged: false,
                }
            };
            if r.purged || r.worker.as_deref() != Some(worker_id) || r.lease != incoming.lease {
                continue;
            }
            let accepted = [
                "queued",
                "waiting_quota",
                "waiting_vram",
                "running",
                "retrying",
                "succeeded",
                "failed",
                "cancelled",
                "preempted",
                "lost",
            ];
            if !accepted.contains(&incoming.state()) {
                continue;
            }
            // A reconnect cannot regress terminal state or cancel/preemption intent.
            if !terminal(r.state()) || r.stop.is_some() {
                r.status = incoming.status.clone();
            }
            r.logs_ready |= incoming.logs_ready;
            if r.stop.as_deref() == Some("preempt") && terminal(r.state()) {
                r.stop = None;
            }
            if (terminal(r.state()) || r.state() == "preempted") && incoming.cleaned {
                if r.quota_held {
                    self.fleet.release_job(&r.namespace, &r.id).await?;
                    r.quota_held = false;
                }
                if r.stop.as_deref() == Some("preempt") {
                    r.lease = uuid::Uuid::new_v4().to_string();
                    r.worker = None;
                    r.logs_ready = false;
                    r.requeue();
                    r.stop = None;
                } else if r.stop.as_deref() == Some("cancel") {
                    r.set_state("cancelled");
                    r.stop = None;
                }
            } else if !r.quota_held
                && (!incoming.cleaned || !terminal(r.state()) && r.state() != "preempted")
            {
                self.fleet
                    .reserve_job(
                        &r.namespace,
                        r.tag.as_deref(),
                        &r.id,
                        r.gpus(),
                        r.cpus(),
                        true,
                    )
                    .await?;
                r.quota_held = true;
            }
            // A node reports each of its jobs every heartbeat; most are unchanged since the last.
            if existing.as_ref() == Some(&r) {
                continue;
            }
            self.save("jobs", &r.id, &r)?;
            self.inner.lock().jobs.insert(r.id.clone(), r);
        }
        let (mut acknowledged, mut removals) = (vec![], false);
        for result in &report.results {
            let Some(mut c) = self.inner.lock().commands.get(&result.id).cloned() else {
                acknowledged.push(result.id.clone());
                continue;
            };
            if c.worker != worker_id {
                return Err(fail(403, "command belongs to another worker"));
            }
            if !c.done {
                c.done = true;
                c.result = result.result.clone();
                c.error = result.error.clone();
                if c.is(NodeOperation::LaunchJob) && c.error.is_some() {
                    let job = { c.job_id().and_then(|id| self.inner.lock().jobs.get(id).cloned()) };
                    if let Some(mut r) = job {
                        if r.lease == c.lease()
                            && r.worker.as_deref() == Some(worker_id)
                        {
                            // A node with no room started nothing: the job waits here again,
                            // under a new lease, for a node that reports room.
                            let requeue = c.no_room() && c.cleaned() && r.stop.is_none();
                            if requeue {
                                r.lease = uuid::Uuid::new_v4().to_string();
                                r.worker = None;
                                r.logs_ready = false;
                                r.requeue();
                                r.set_detail(&format!("{worker_id} had no room; waiting for a node with room"));
                            } else {
                                r.fail(&c.error, now());
                            }
                            if c.cleaned() && r.quota_held {
                                self.fleet.release_job(&r.namespace, &r.id).await?;
                                r.quota_held = false;
                                r.logs_ready = !requeue;
                            }
                            self.save("jobs", &r.id, &r)?;
                            self.inner.lock().jobs.insert(r.id.clone(), r);
                        }
                    }
                }
                if matches!(
                    NodeOperation::try_from(c.operation),
                    Ok(NodeOperation::CancelJob | NodeOperation::PreemptJob)
                ) && c.error.is_none()
                    && c.cleaned()
                {
                    let existing = { c.job_id().and_then(|id| self.inner.lock().jobs.get(id).cloned()) };
                    if let Some(mut r) = existing {
                        if r.lease == c.lease()
                            && r.worker.as_deref() == Some(worker_id)
                            && r.stop.is_some()
                        {
                            if r.quota_held {
                                self.fleet.release_job(&r.namespace, &r.id).await?;
                                r.quota_held = false;
                            }
                            if r.stop.as_deref() == Some("preempt") {
                                r.lease = uuid::Uuid::new_v4().to_string();
                                r.worker = None;
                                r.requeue();
                            } else {
                                r.finish("cancelled", now());
                            }
                            r.stop = None;
                            self.save("jobs", &r.id, &r)?;
                            self.inner.lock().jobs.insert(r.id.clone(), r);
                        }
                    }
                }
                if c.is(NodeOperation::SetApp) && c.error.is_none() {
                    let entry = c.entry();
                    if entry.is_container() && c.stops() && c.cleaned() {
                        self.fleet
                            .release_job(
                                entry.namespace(),
                                &format!("deployment:{}-{}", worker_id, entry.name()),
                            )
                            .await?;
                    }
                    if entry.kind() == "ziren-gpu" && c.starts() && c.scale_id().is_none() {
                        self.sync_app_record(entry, false).await?;
                    }
                }
                // A node removes an app's entries only once their containers are gone, so their
                // room is free. It reports them no more and a stop sent after finds nothing, so
                // nothing else releases it: a start placed on another node would wait on it.
                if let Some((namespace, app)) = c.removal().filter(|_| c.error.is_none()) {
                    if let Some(namespace) = self.fleet.namespace(namespace) {
                        let keys: Vec<String> = {
                            let i = self.inner.lock();
                            c.removed()
                                .map(|name| format!("{worker_id}-{name}"))
                                .filter(|key| i.deployments.get(key).is_some_and(|d| d.worker == worker_id
                                    && d.entry().app() == app && d.entry().is_container()))
                                .collect()
                        };
                        for key in keys {
                            self.fleet.release_job(&namespace.id, &format!("deployment:{key}")).await?;
                        }
                    }
                }
                if let Some(error) = c.created().filter(|e| e.pods().is_some()).and(c.error.as_deref()) {
                    self.pod_entry_failed(worker_id, c.created().map_or("", Entry::name), error)?;
                }
                if c.is(NodeOperation::SetPod) && self.pod_result(&mut c).await? {
                    // Its pod is gone, and the command with it.
                    self.inner.lock().commands.remove(&c.id);
                    remove_records(&self.dir, &[], &[c.id.clone()])?;
                    acknowledged.push(result.id.clone());
                    continue;
                }
                if let Some(name) = c.deletes() {
                    removals = true;
                    let kept = c.result["kept"].as_array().filter(|k| !k.is_empty());
                    if c.error.is_some() || kept.is_some() {
                        tracing::warn!(worker = worker_id, name, error = ?c.error, ?kept,
                            "a node did not remove all of a deleted app or batch; delete it again to retry");
                    } else {
                        tracing::info!(worker = worker_id, name, deleted = %c.result["deleted"], "a node removed a deleted app or batch");
                    }
                }
                self.save("commands", &c.id, &c)?;
                self.inner.lock().commands.insert(c.id.clone(), c);
            }
            acknowledged.push(result.id.clone());
        }
        self.report_pods(worker_id, &report).await?;
        if removals {
            self.forget_deleted()?;
        }
        self.notify.notify_waiters();
        Ok(acknowledged)
    }
    /// What `worker` has free for more work: what it reports free, less what it was handed
    /// that its report does not count yet. None when it takes no more work.
    fn capacity(&self, worker: &str) -> Option<Resources> {
        let i = self.inner.lock();
        let w = i.workers.get(worker)?;
        if !w.report.ready || w.draining || now() - w.seen > 30.0 {
            return None;
        }
        // A job the node already reports as started is in its free capacity.
        let started: HashSet<(&str, &str)> = w
            .report
            .jobs
            .iter()
            .filter(|s| !matches!(s.state(), "queued" | "waiting_quota"))
            .map(|s| (s.id.as_str(), s.lease.as_str()))
            .collect();
        let pending = i
            .jobs
            .open()
            .filter(|r| {
                r.worker.as_deref() == Some(worker)
                    && r.quota_held
                    && !terminal(r.state())
                    && !started.contains(&(r.id.as_str(), r.lease.as_str()))
            })
            .map(Job::claim);
        let starting = i
            .commands
            .open()
            .filter(|c| c.worker == worker && !c.done && c.admitted && c.is(NodeOperation::SetApp) && c.starts())
            .map(|c| c.entry().total(0.0));
        let claimed = Resources::sum(pending.chain(starting).chain([Self::pod_claims(&i, worker)]));
        Some(w.report.free().less(claimed))
    }
    async fn stop_job(&self, mut r: Job, preempt: bool) -> anyhow::Result<Job> {
        if terminal(r.state()) && (preempt || !r.quota_held) {
            return Err(fail(409, "job already finished"));
        }
        if let Some(worker) = &r.worker {
            r.stop = Some(if preempt { "preempt" } else { "cancel" }.into());
            self.save("jobs", &r.id, &r)?;
            self.inner.lock().jobs.insert(r.id.clone(), r.clone());
            self.command(
                worker,
                if preempt {
                    NodeOperation::PreemptJob
                } else {
                    NodeOperation::CancelJob
                },
                message::job(&r.id, &r.lease),
            )?;
        } else if !preempt {
            r.finish("cancelled", now());
            r.logs_ready = true;
            self.save("jobs", &r.id, &r)?;
            self.inner.lock().jobs.insert(r.id.clone(), r.clone());
        }
        Ok(r)
    }
    async fn preempt_for(
        &self,
        namespace: &str,
        tag: Option<&str>,
        priority: i32,
        gpus: f64,
        cpus: f64,
        pins: Vec<Option<String>>,
        exclude: Option<String>,
    ) -> anyhow::Result<bool> {
        let (workers, candidates) = {
            let i = self.inner.lock();
            let workers = i.workers.keys().cloned().collect::<Vec<_>>();
            let candidates = i
                .jobs
                .open()
                .filter(|r| {
                    r.quota_held
                        && r.stop.is_none()
                        && matches!(r.state(), "running" | "waiting_vram" | "retrying")
                })
                .filter_map(|r| {
                    r.worker.as_ref().map(|w| PreemptionCandidate {
                        id: r.id.clone(),
                        namespace: r.namespace.clone(),
                        priority: r.policy().priority() as i32,
                        node_ip: w.clone(),
                        gpus: r.gpus(),
                        cpus: r.cpus(),
                        started_at: r.started_at(),
                        preemptible: r.policy().preemptible(),
                        min_runtime_s: r.policy().min_runtime_s(),
                    })
                })
                .collect::<Vec<_>>();
            (workers, candidates)
        };
        let free = workers
            .into_iter()
            .filter_map(|w| {
                self.capacity(&w).map(|free| NodeCapacity {
                    node_ip: w,
                    gpus: free.gpus,
                    cpus: free.cpus,
                })
            })
            .collect();
        let plan = self.fleet.plan_preemption(PreemptionRequest {
            contract_version: 1,
            namespace: namespace.into(),
            tag: tag.map(str::to_owned),
            priority,
            gpus,
            cpus,
            nodes: 1,
            pins: pins.into_iter().map(Into::into).collect(),
            now: now(),
            free,
            candidates,
            quota_demand: Some(crate::quota::Usage { gpus, cpus }),
            exclude_allocation: exclude,
        })?;
        if !plan.possible || plan.jobs.is_empty() {
            return Ok(false);
        }
        for id in plan.jobs {
            let r = { self.inner.lock().jobs.get(&id).cloned() };
            if let Some(r) = r {
                self.stop_job(r, true).await?;
            }
        }
        Ok(true)
    }
    async fn dispatch(&self) -> anyhow::Result<()> {
        self.advance_apps().await?;
        self.advance_pods().await?;
        let waiting_job = |r: &Job| {
            r.worker.is_none() && matches!(r.state(), "waiting_quota" | "waiting_dependency") && r.stop.is_none()
        };
        let mut jobs = {
            self.inner
                .lock()
                .jobs
                .open()
                .filter(|r| waiting_job(r))
                .cloned()
                .collect::<Vec<_>>()
        };
        jobs.sort_by(|a, b| {
            b.policy().priority().cmp(&a.policy().priority())
                .then(a.submitted_at().unwrap_or(0.0).total_cmp(&b.submitted_at().unwrap_or(0.0)))
                .then(a.id.cmp(&b.id))
        });
        self.place_jobs(jobs, waiting_job).await
    }
    /// The next step of every app change, and the stops of jobs: what a pass does before it
    /// places jobs. A node's heartbeat that reports a command done runs it too, so the step
    /// that follows goes out in that heartbeat's answer.
    async fn advance_apps(&self) -> anyhow::Result<()> {
        let _ops = self.ops.lock().await;
        self.advance_scales().await?;
        let held = {
            self.inner
                .lock()
                .jobs
                .open()
                .filter(|r| r.quota_held)
                .cloned()
                .collect::<Vec<_>>()
        };
        for r in held {
            self.fleet
                .reserve_job(
                    &r.namespace,
                    r.tag.as_deref(),
                    &r.id,
                    r.gpus(),
                    r.cpus(),
                    true,
                )
                .await?;
        }
        let stopping = {
            self.inner
                .lock()
                .jobs
                .open()
                .filter(|r| r.stop.is_some() && r.worker.is_some())
                .cloned()
                .collect::<Vec<_>>()
        };
        for r in stopping {
            let operation = if r.stop.as_deref() == Some("preempt") {
                NodeOperation::PreemptJob
            } else {
                NodeOperation::CancelJob
            };
            let parameters = message::job(&r.id, &r.lease);
            let recorded = {
                self.inner.lock().commands.about(&r.id).any(|c| {
                    c.worker == *r.worker.as_ref().unwrap() && c.is(operation) && c.parameters == parameters
                })
            };
            if !recorded {
                self.command(r.worker.as_deref().unwrap(), operation, parameters)?;
            }
        }
        let waiting = {
            self.inner
                .lock()
                .commands
                .open()
                .filter(|c| !c.done && !c.admitted && c.is(NodeOperation::SetApp))
                .cloned()
                .collect::<Vec<_>>()
        };
        for mut c in waiting {
            let s = c.entry();
            let disabled = c.stops();
            // A start that names a superseded scale is stale: the deployment's current scale
            // (or its absence) is authoritative. Retire it instead of letting it place the app
            // on some other node, or evict the placement of the change that replaced it.
            if !disabled && c.scale_id().is_some() {
                let stale = {
                    let i = self.inner.lock();
                    i.deployments
                        .get(&format!("{}-{}", c.worker, s.name()))
                        .and_then(|d| d.scale.as_ref())
                        .is_none_or(|d| c.scale_id() != Some(d.id()))
                };
                if stale {
                    c.done = true;
                    c.error = Some("superseded by a newer change".into());
                    self.save("commands", &c.id, &c)?;
                    self.inner.lock().commands.insert(c.id.clone(), c);
                    continue;
                }
            }
            // Drain scheduler-owned executions before stopping an app, regardless of its
            // runtime. Persisted executions also fence stops while a replica is disconnected.
            if disabled {
                let names = (0..s.replicas())
                    .map(|n| format!("{}-{n}", s.name()))
                    .collect::<HashSet<_>>();
                if self
                    .fleet
                    .status()
                    .nodes
                    .iter()
                    .any(|n| names.contains(&n.name) && n.busy.is_some())
                {
                    continue;
                }
                let jobs = self
                    .fleet
                    .recent_jobs(
                        &crate::store::ProofJobFilter {
                            namespace: Some(s.namespace().into()),
                            app: Some(s.app().into()),
                            active: true,
                            ..Default::default()
                        },
                        usize::MAX,
                    )
                    .await?;
                if jobs
                    .iter()
                    .any(|j| j.node.is_some() && j.started_ms.is_some())
                {
                    continue;
                }
            }
            if !disabled {
                // An app runs its replica count, wherever the replicas are: a start that would
                // run more retires its deployment instead (a node back with a copy of an app
                // that runs elsewhere since, say).
                if self.beyond_replica_count(&c) {
                    self.retire(&format!("{}-{}", c.worker, s.name()))?;
                    continue;
                }
                let already_ready = {
                    let i = self.inner.lock();
                    i.workers.get(&c.worker).is_some_and(|w| {
                        w.report.entries().any(|v| v.name() == s.name() && (v.ready() || w.report.native_allocated(v)) && !v.disabled() && v.same_resources(s))
                    })
                };
                let need = s.total(0.0);
                let (g, cpu) = (need.gpus, need.cpus);
                let fits = already_ready || self.capacity(&c.worker).is_some_and(|free| free.fits(need));
                // Free room on any node first; preempting only when there is none.
                if self.place_start(&c, fits)? {
                    continue;
                }
                if !fits {
                    self.preempt_for(
                        s.namespace(),
                        s.tag(),
                        s.priority() as i32,
                        g,
                        cpu,
                        vec![Some(c.worker.clone())],
                        None,
                    )
                    .await?;
                    continue;
                }
                if s.is_container()
                    && self
                        .fleet
                        .reserve_job(
                            s.namespace(),
                            s.tag(),
                            &format!("deployment:{}-{}", c.worker, s.name()),
                            g,
                            cpu,
                            false,
                        )
                        .await
                        .is_err()
                {
                    continue;
                }
            }
            c.admitted = true;
            self.save("commands", &c.id, &c)?;
            self.inner.lock().commands.insert(c.id.clone(), c);
        }
        Ok(())
    }
    /// Places waiting `jobs`, in their order, and sends each assigned job's launch.
    async fn place_jobs(&self, jobs: Vec<Job>, waiting_job: impl Fn(&Job) -> bool) -> anyhow::Result<()> {
        for id in jobs.into_iter().map(|r| r.id) {
            // Each job is placed under its own hold of the operation lock: a node's report
            // or a request waiting for it goes between two jobs, not after the whole queue.
            let _ops = self.ops.lock().await;
            let Some(mut r) = self.inner.lock().jobs.get(&id).filter(|r| waiting_job(r)).cloned() else {
                continue;
            };
            let namespace = self
                .fleet
                .namespace(&r.namespace)
                .ok_or_else(|| fail(404, "job namespace disappeared"))?;
            let tag_quota = namespace
                .tag_quotas
                .get(r.tag.as_deref().unwrap_or(""))
                .cloned()
                .unwrap_or_default();
            if !namespace.quota.fits(r.gpus(), r.cpus()) || !tag_quota.fits(r.gpus(), r.cpus()) {
                r.fail("job exceeds current namespace/tag quota", now());
                self.save("jobs", &r.id, &r)?;
                self.inner.lock().jobs.insert(r.id.clone(), r);
                continue;
            }
            if let Some(after) = r.submission().after() {
                let state = self
                    .inner
                    .lock()
                    .jobs
                    .get(after)
                    .map(|r| r.state().to_owned());
                if state.as_deref() != Some("succeeded") {
                    if state.as_deref().is_some_and(terminal) {
                        r.fail("dependency did not succeed", now());
                        self.save("jobs", &r.id, &r)?;
                        self.inner.lock().jobs.insert(r.id.clone(), r);
                    }
                    continue;
                }
            }
            let allowed = {
                let i = self.inner.lock();
                let app = i.apps.get(&r.batch);
                i.workers
                    .iter()
                    .filter(|(id, w)| {
                        let pin = r.submission().machine();
                        let app_ok =
                            app.is_none_or(|a| a.workers.is_empty() || a.workers.contains(*id));
                        app_ok && pin.is_none_or(|p| p == id.as_str() || p == w.report.machine)
                            && w.report.runs_batch()
                    })
                    .map(|(id, _)| id.clone())
                    .collect::<Vec<_>>()
            };
            if allowed.is_empty() {
                // Say why a job waits where no node's shim runs batch jobs.
                let waiting = "waiting for a node whose shim runs batch jobs";
                if r.status["detail"] != waiting {
                    r.set_detail(waiting);
                    self.save("jobs", &r.id, &r)?;
                    self.inner.lock().jobs.insert(r.id.clone(), r.clone());
                }
                continue;
            }
            let worker = allowed
                .iter()
                .find(|w| {
                    self.capacity(w).is_some_and(|free| free.fits(r.claim()))
                })
                .cloned();
            let Some(worker) = worker else {
                self.preempt_for(
                    &r.namespace,
                    r.tag.as_deref(),
                    r.policy().priority() as i32,
                    r.gpus(),
                    r.cpus(),
                    allowed.into_iter().map(Some).take(1).collect(),
                    Some(format!("job:{}", r.id)),
                )
                .await?;
                continue;
            };
            // One its namespace or tag cannot take yet waits as it is: assigning it only to have
            // the reservation refused would write its record twice on every pass.
            if !self.fleet.fits_quota(&r.namespace, r.tag.as_deref(), &format!("job:{}", r.id), r.gpus(), r.cpus()) {
                if r.state() != "waiting_quota" {
                    r.set_state("waiting_quota");
                    self.save("jobs", &r.id, &r)?;
                    self.inner.lock().jobs.insert(r.id.clone(), r.clone());
                }
                self.preempt_for(
                    &r.namespace,
                    r.tag.as_deref(),
                    r.policy().priority() as i32,
                    r.gpus(),
                    r.cpus(),
                    vec![Some(worker)],
                    Some(format!("job:{}", r.id)),
                )
                .await?;
                continue;
            }
            r.quota_held = true;
            r.worker = Some(worker.clone());
            r.set_state("queued");
            r.set_detail("assigned; awaiting node acknowledgement");
            self.save("jobs", &r.id, &r)?;
            if self
                .fleet
                .reserve_job(
                    &r.namespace,
                    r.tag.as_deref(),
                    &r.id,
                    r.gpus(),
                    r.cpus(),
                    false,
                )
                .await
                .is_err()
            {
                r.quota_held = false;
                r.worker = None;
                r.set_state("waiting_quota");
                self.save("jobs", &r.id, &r)?;
                self.inner.lock().jobs.insert(r.id.clone(), r.clone());
                self.preempt_for(
                    &r.namespace,
                    r.tag.as_deref(),
                    r.policy().priority() as i32,
                    r.gpus(),
                    r.cpus(),
                    vec![Some(worker)],
                    Some(format!("job:{}", r.id)),
                )
                .await?;
                continue;
            }
            self.inner.lock().jobs.insert(r.id.clone(), r.clone());
            self.command(&worker, NodeOperation::LaunchJob, message::launch(&r))?;
        }
        // A durable assigned job whose process died before command persistence still
        // receives the same lease. Uncertain execution is never moved to another node.
        let _ops = self.ops.lock().await;
        let assigned = {
            self.inner
                .lock()
                .jobs
                .open()
                .filter(|r| r.worker.is_some() && r.state() == "queued" && r.stop.is_none())
                .cloned()
                .collect::<Vec<_>>()
        };
        for r in assigned {
            self.command(r.worker.as_deref().unwrap(), NodeOperation::LaunchJob, message::launch(&r))?;
        }
        Ok(())
    }
    pub async fn dispatch_loop(self: Arc<Self>) -> anyhow::Result<()> {
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            if let Err(e) = self.dispatch().await {
                tracing::error!(error=%e,"job dispatch retained durable intents");
            }
        }
    }
}

/// The most proofs an app may report in a UTC day; more stay on their node until the next.
const MAX_REPORTED_PER_DAY: u32 = 10_000;

impl WorkloadController {
    /// Stores the proofs `worker`'s apps proved and reported themselves, as jobs the explorer
    /// shows reported by their entry, and returns those to acknowledge as ENTRY/ID: each
    /// stored, already stored or malformed. One of an entry the scheduler does not know yet,
    /// or beyond its app's day, stays on the node.
    async fn record_proofs(&self, worker: &str, records: &[ProofRecord]) -> Vec<String> {
        let now = crate::fleet::now_ms();
        let mut acknowledged = vec![];
        for record in records.iter().take(64) {
            let Some(spec) = self.inner.lock().deployments.get(&format!("{worker}-{}", record.entry)).map(|d| d.spec.clone()) else {
                continue;
            };
            let entry = Entry(&spec);
            let key = format!("{}/{}", record.entry, record.id);
            let Some(job) = reported_job(worker, entry, record, now) else {
                tracing::warn!(worker, entry = %record.entry, "a malformed proof report was dropped");
                acknowledged.push(key);
                continue;
            };
            match self.fleet.store.get(&job.id).await {
                Ok(Some(_)) => { acknowledged.push(key); continue; }
                Ok(None) => {}
                Err(e) => { tracing::error!(error = %e, "reported proofs retained"); break; }
            }
            let app = format!("{}/{}", job.namespace, job.app);
            let day = now / 86_400_000;
            if self.reported.lock().get(&app).is_some_and(|&(d, n)| d == day && n >= MAX_REPORTED_PER_DAY) {
                continue;
            }
            if let Err(e) = self.fleet.store.upsert(&job).await {
                tracing::error!(error = %e, "reported proofs retained");
                break;
            }
            let mut counts = self.reported.lock();
            let count = counts.entry(app).or_insert((day, 0));
            *count = if count.0 == day { (day, count.1 + 1) } else { (day, 1) };
            acknowledged.push(key);
        }
        acknowledged
    }
}

/// The job that stands for a proof `entry` reported on `worker`, or None when the report
/// is malformed. Its id is derived from the app and the report's id, so a report sent again
/// is the same job.
fn reported_job(worker: &str, entry: Entry, r: &ProofRecord, now: u64) -> Option<ProofJob> {
    use sha2::Digest;
    let name = |v: &str, n: usize| (1..=n).contains(&v.len()) && v.bytes().all(|b| b.is_ascii_alphanumeric() || b"_.+-".contains(&b));
    let kind = ProofKind::from_str_name(&format!("PROOF_KIND_{}", r.kind.to_ascii_uppercase())).filter(|k| *k != ProofKind::Unspecified)?;
    let state = match r.state.as_str() { "succeeded" => ProofJobState::Succeeded, "failed" => ProofJobState::Failed, _ => return None };
    let program = r.program.as_deref().unwrap_or(entry.0["elf_id"].as_str().unwrap_or_default());
    let fits = [r.cycles, r.prove_ms, r.finished_ms].iter().all(|&v| i64::try_from(v).is_ok());
    if !name(&r.id, 128) || !name(&r.entry, 128) || r.entry.contains('+') || !(program.is_empty() || name(program, 64))
        || r.ziren.as_deref().is_some_and(|z| !name(z, 32)) || !fits || r.finished_ms > now + 60_000 || r.prove_ms > r.finished_ms {
        return None;
    }
    let (namespace, app) = (entry.namespace(), entry.app());
    let id = format!("r-{}", hex::encode(sha2::Sha256::digest(format!("{namespace}\0{app}\0{}", r.id))));
    let started = r.finished_ms - r.prove_ms;
    let job = ProofJob {
        client_id: id.clone(), id,
        app: app.into(), namespace: namespace.into(), tag: String::new(),
        // No token submitted it.
        owner: "0".repeat(40),
        elf_id: program.into(), priority: 0, kind: kind as i32, state: state as i32,
        fail_status: (state == ProofJobState::Failed).then_some(StageStatus::ProveError as i32),
        error: String::new(), node: Some(worker.into()), attempts: 1, failed_on: vec![],
        cycles: r.cycles, prove_ms: r.prove_ms, created_ms: started, started_ms: Some(started), finished_ms: Some(r.finished_ms),
        inputs: None, outputs: None, reported_by: Some(r.entry.clone()), zkm_version: r.ziren.clone(),
    };
    job.validate().ok().map(|_| job)
}

/// The commands one heartbeat hands `worker`: at most 16.
fn heartbeat_commands(i: &WorkloadState, worker: &str) -> Vec<NodeCommand> {
    i.commands.open()
        .filter(|c| c.worker == worker && !c.done && c.admitted)
        .filter(|c| i.workers.get(worker).is_some_and(|w| {
            let cleanup = c.stops() || c.parameters["remove"] == true || c.parameters["set"] == json!({"disabled":true});
            let supported = |entry| if cleanup { w.report.supports_cleanup(entry) } else { w.report.supports_runtime(entry) };
            supported(Entry(&c.parameters["app"]))
                && supported(Entry(&c.parameters["create"]))
                && supported(Entry(&c.parameters["set"]))
                && i.deployments.values().filter(|d| d.worker == worker
                    && (c.changes_entry(worker, d.entry().name()) || c.changed_entry() == d.entry().name()
                        || c.removes_app(d.entry().app())))
                    .all(|d| supported(d.entry()))
        }))
        .take(16)
        .map(|c| NodeCommand { id: c.id.clone(), operation: c.operation, parameters: Some(c.parameters.clone()) })
        .collect()
}

pub struct NodeControlService(pub Arc<WorkloadController>);
#[tonic::async_trait]
impl WorkerService for NodeControlService {
    async fn end_session(
        &self,
        request: tonic::Request<WorkerEndSessionRequest>,
    ) -> Result<tonic::Response<WorkerEndSessionResponse>, tonic::Status> {
        let r = request.into_inner();
        self.0.end_session(&r.worker_id, &r.session);
        Ok(tonic::Response::new(WorkerEndSessionResponse {}))
    }
    async fn heartbeat(
        &self,
        request: tonic::Request<WorkerHeartbeatRequest>,
    ) -> Result<tonic::Response<WorkerHeartbeatResponse>, tonic::Status> {
        let r = request.into_inner();
        let mut report = r.report
            .ok_or_else(|| tonic::Status::invalid_argument("missing worker report"))?;
        let machine = report.machine.clone();
        let records = std::mem::take(&mut report.proof_records);
        let reported = report
            .jobs
            .iter()
            .filter(|r| r.cleaned && r.logs_ready && terminal(r.state()))
            .map(|r| (r.id.clone(), r.lease.clone()))
            .collect::<Vec<_>>();
        let ack = self
            .0
            .report(&r.worker_id, &r.session, report)
            .await
            .map_err(|e| tonic::Status::failed_precondition(e.to_string()))?;
        let acknowledged_proofs = self.0.record_proofs(&r.worker_id, &records).await;
        let r_worker = r.worker_id.clone();
        if !ack.is_empty() {
            if let Err(e) = self.0.advance_apps().await {
                tracing::error!(error=%e, "app changes retained for the next dispatch pass");
            }
            if let Err(e) = self.0.advance_pods().await {
                tracing::error!(error=%e, "pod changes retained for the next dispatch pass");
            }
        }
        let commands = heartbeat_commands(&self.0.inner.lock(), &r.worker_id);
        Ok(tonic::Response::new(WorkerHeartbeatResponse {
            runtime_deliveries: if r.runtime_delivery_ready {
                self.0.deliveries.offers(&r.worker_id)
            } else { vec![] },
            proof_fetches: self.0.fleet.proof_fetch.heartbeat(&machine, &r.worker_id, &r.session, r.proof_fetch_ready,
            ),
            log_requests: self.0.fleet.log_relay.heartbeat(&r.worker_id, &r.session),
            // A node with a command to run is heard again sooner, for its result.
            heartbeat_secs: if commands.is_empty() { 2 } else { 1 },
            commands,
            acknowledged_results: ack,
            acknowledged_proofs,
            acknowledged_jobs: reported
                .into_iter()
                .filter(|(id, lease)| {
                    self.0.inner.lock().jobs.get(id).is_some_and(|r| {
                        !r.purged
                            && r.lease == *lease
                            && r.worker.as_deref() == Some(r_worker.as_str())
                            && terminal(r.state())
                            && r.logs_ready
                            && !r.quota_held
                    })
                })
                .map(|(id, lease)| format!("{id}/{lease}"))
                .collect(),
        }))
    }
}
fn load<T: serde::de::DeserializeOwned>(dir: &Path) -> anyhow::Result<Vec<T>> {
    fs::read_dir(dir)?
        .filter_map(|e| e.ok())
        .filter(|e| e.path().extension().is_some_and(|e| e == "json"))
        .map(|e| Ok(serde_json::from_slice(&fs::read(e.path())?)?))
        .collect()
}
pub(crate) fn atomic(path: &Path, bytes: &[u8]) -> anyhow::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    fs::create_dir_all(path.parent().unwrap())?;
    let tmp = path.with_extension(format!("{}.tmp", uuid::Uuid::new_v4()));
    let written = (|| -> std::io::Result<()> {
        let mut f = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
        fs::rename(&tmp, path)
    })();
    if let Err(e) = written {
        // A failed write (a full disk, say) must not leave its temporary file behind.
        let _ = fs::remove_file(&tmp);
        return Err(e.into());
    }
    fs::File::open(path.parent().unwrap())?.sync_all()?;
    Ok(())
}
fn path_allowed(path: &str, roots: &[Value]) -> bool {
    path.starts_with('/')
        && !path.split('/').any(|p| p == "..")
        && roots.iter().filter_map(Value::as_str).any(|r| {
            r != "/"
                && (path == r.trim_end_matches('/')
                    || path.starts_with(&format!("{}/", r.trim_end_matches('/'))))
        })
}

/// What a batch job submission's field takes.
enum Takes {
    Count,
    Number,
    Strings,
    /// A list of at most one machine.
    Machine,
    Text,
    /// Checked once the batch is known: `command: a non-empty list of strings`.
    Command,
}

/// A batch job submission's fields, in the order they are checked.
const SUBMISSION: [(&str, Takes); 15] = [
    ("cpus", Takes::Count), ("nodes", Takes::Count), ("gpu_mem", Takes::Count), ("vram_wait", Takes::Count),
    ("retry", Takes::Count), ("restart_on_oom", Takes::Count), ("gpus", Takes::Number),
    ("mount", Takes::Strings), ("env", Takes::Strings), ("machine", Takes::Machine),
    ("name", Takes::Text), ("after", Takes::Text), ("log", Takes::Text), ("workdir", Takes::Text),
    ("command", Takes::Command),
];

/// A submission has only the fields its owner may give, each of the type it takes.
fn check_submission(request: &Value) -> anyhow::Result<()> {
    let body = request.as_object().ok_or_else(|| fail(400, "expected object"))?;
    if body.keys().any(|k| !SUBMISSION.iter().any(|(key, _)| key == k)) {
        return Err(fail(400, "unknown or server-side submission fields"));
    }
    for (key, takes) in SUBMISSION {
        let value = &request[key];
        if value.is_null() {
            continue;
        }
        let strings = || value.as_array().is_some_and(|a| a.iter().all(Value::is_string));
        match takes {
            Takes::Count if value.as_u64().is_none() => return Err(fail(400, format!("{key}: expected non-negative integer"))),
            Takes::Number if value.as_f64().is_none() => return Err(fail(400, format!("{key}: expected number"))),
            Takes::Strings | Takes::Machine if !strings() => return Err(fail(400, format!("{key}: expected string array"))),
            Takes::Machine if value.as_array().is_some_and(|a| a.len() > 1) => {
                return Err(fail(422, "one machine may be selected for a local job"));
            }
            Takes::Text if !value.is_string() => return Err(fail(400, format!("{key}: expected string"))),
            _ => {}
        }
    }
    Ok(())
}

/// The checks every batch's settings pass, on create and on update.
fn check_batch_spec(spec: &Value) -> anyhow::Result<()> {
    if spec["priority"].as_i64().is_none_or(|p| i32::try_from(p).is_err())
        || spec["max_gpus"].as_u64().is_none()
        || !spec["allow"].is_array()
        || !spec["env"].is_object()
    {
        return Err(fail(400, "invalid batch"));
    }
    if ["disabled", "preemptible"].into_iter().any(|k| !spec[k].is_boolean())
        || ["default_gpu_mem_gb", "shm_gb", "min_runtime_s", "stop_timeout_s"]
            .into_iter()
            .any(|k| spec[k].as_u64().is_none())
        || spec["env"].as_object().is_none_or(|v| v.values().any(|v| !v.is_string()))
        || spec["allow"].as_array().is_none_or(|v| {
            v.iter().any(|v| {
                v.as_str().is_none_or(|p| !p.starts_with('/') || p == "/" || p.split('/').any(|s| s == ".."))
            })
        })
        || !spec["user"].is_null() && !spec["user"].is_string()
        || text(spec, "image").is_empty() || text(spec, "image").starts_with('-')
    {
        return Err(fail(400, "invalid batch settings"));
    }
    // Its jobs run through the shim's Docker driver, with or without the setting.
    let runtime = &spec["runtime"];
    if !runtime.is_null() && runtime != &json!({"executor":"shim","driver":"docker"}) {
        return Err(fail(400, r#"runtime: {"executor":"shim","driver":"docker"} or null"#));
    }
    Ok(())
}

/// What a new batch's request gives beside the settings that have a default.
const BATCH_IDENTITY: [&str; 4] = ["name", "namespace", "image", "user"];

/// A new batch's settings that have a default, with it.
fn batch_defaults() -> [(&'static str, Value); 11] {
    [
        ("max_gpus", json!(8)),
        ("default_gpu_mem_gb", json!(0)),
        ("shm_gb", json!(16)),
        ("priority", json!(0)),
        ("allow", json!([])),
        ("env", json!({})),
        ("disabled", json!(false)),
        ("preemptible", json!(true)),
        ("min_runtime_s", json!(300)),
        ("stop_timeout_s", json!(30)),
        ("runtime", Value::Null),
    ]
}

/// Settings an update may change on a batch (its name, namespace, priority and enabled state
/// have their own operations).
const BATCH_SETTINGS: [&str; 11] = ["image", "user", "max_gpus", "default_gpu_mem_gb", "shm_gb", "allow", "env",
    "preemptible", "min_runtime_s", "stop_timeout_s", "runtime"];
const BATCH_ADMIN_SETTINGS: [&str; 3] = ["user", "allow", "runtime"];

/// The apps and batches API. `crate::http::router` authorizes each request first.
pub fn router(control: Arc<WorkloadController>) -> Router {
    let mut router = Router::new();
    for root in ["apps", "batches"] {
        router = router
            .route(&format!("/{root}"), any(handle))
            .route(&format!("/{root}/*path"), any(handle));
    }
    router.with_state(control)
}

/// The nodes' batch log uploads, authenticated by the cluster token.
pub fn internal_router(control: Arc<WorkloadController>) -> Router {
    Router::new()
        .route("/internal/jobs/*path", any(internal_handle))
        .with_state(control)
}

async fn handle(State(s): State<Arc<WorkloadController>>, request: Request) -> Response {
    match handle_result(s, request).await {
        Ok(r) => r,
        Err(e) => response_error(e),
    }
}

async fn internal_handle(State(s): State<Arc<WorkloadController>>, request: Request) -> Response {
    let uri = request.uri().clone();
    let parts: Vec<&str> = uri.path().trim_matches('/').split('/').collect();
    let result = match query(&uri) {
        Ok(q) => internal_logs(s, request, &parts, &q).await,
        Err(e) => Err(e),
    };
    result.unwrap_or_else(response_error)
}

fn query(uri: &axum::http::Uri) -> anyhow::Result<BTreeMap<String, String>> {
    Ok(reqwest::Url::parse(&format!("http://localhost{uri}"))?
        .query_pairs()
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect())
}

async fn handle_result(s: Arc<WorkloadController>, request: Request) -> anyhow::Result<Response> {
    let uri = request.uri().clone();
    let method = request.method().clone();
    let q = query(&uri)?;
    if q.contains_key("group") {
        return Err(fail(400, "use optional tag; groups are not a resource"));
    }
    let mut parts: Vec<_> = uri.path().trim_matches('/').split('/').collect();
    // The token `crate::http::router` admitted: None for an administrator's.
    let principal = request.extensions().get::<Option<Token>>().cloned()
        .ok_or_else(|| fail(401, "missing or wrong token"))?;
    let c = principal.as_ref();
    // Scope selectors never widen a token's namespace or tag.
    if let Some(c) = c {
        s.scope(Some(c), &q, None)?;
    }
    if parts.first() == Some(&"apps") {
        if parts.len() >= 2 {
            if let Some(app) = s.proof_app(c, &q, parts[1])? {
                return s.proof_app_request(c, &q, app, &method, &parts[2..], request).await;
            }
        }
        if parts.get(2) == Some(&"jobs") {
            return Err(fail(404, format!("no proof app {} (only proof apps have jobs; a batch's are under /batches)", parts[1])));
        }
    }
    // /batches/{name}/jobs[/{id}] are one batch's jobs; the other /batches routes are batch
    // definitions, which share the app template routes.
    let batch_jobs = parts.first() == Some(&"batches") && parts.get(2) == Some(&"jobs");
    let batch = parts.first() == Some(&"batches") && !batch_jobs;
    if batch { parts[0] = "apps"; }
    if batch && parts.len() == 3 && parts[2] == "scale" {
        return Err(fail(400, "batch resources are selected per job with batch submit --gpus and --cpus",
        ));
    }
    let action = match parts.as_slice() {
        ["apps", _, action] if matches!(*action, "scale" | "settings" | "policy" | "exec" | "approvals") && !batch => Some(*action),
        ["apps", _, "replicas", _, "logs"] if !batch => Some("replicas"),
        ["apps", _, "approvals", _] if !batch => Some("approvals"),
        ["apps", _, "pods", ..] if !batch && parts.len() <= 5 => Some("pods"),
        _ => None,
    };
    if let Some(action) = action {
        let (namespace, _) = s.scope(c, &q, None)?;
        let app = s.inner.lock().apps.get(parts[1]).filter(|a| !a.removed && a.namespace == namespace && s.app_visible(a, c, &q))
            .cloned().ok_or_else(|| fail(404, "unknown app"))?;
        if !app.persistent { return Err(fail(400, "batch job resources are selected with batch submit --gpus and --cpus",
            )); }
        if action == "exec" {
            return app_exec(&s, c, &q, &namespace, &app.name, &method, request).await;
        }
        if action == "approvals" {
            return app_approvals(&s, c, &namespace, &app.name, parts.get(3).copied(), &method, request).await;
        }
        if action == "pods" {
            return s.pod_request(&app, &parts[3..], &q, &method, request).await;
        }
        if action == "replicas" {
            if method != Method::GET {
                return Err(fail(405, "GET required"));
            }
            return s.replica_logs(c, &namespace, &app.name, parts[3], &q).await;
        }
        return s.app_action(c, &q, &namespace, &app.name, action, &method, request).await;
    }
    if method == Method::GET && parts == ["apps"] {
        if q.contains_key("tag") { s.scope(c, &q, None)?; }
        let templates = {
            let i = s.inner.lock();
            let with_jobs: HashSet<&str> = i.jobs.values().filter(|r| !r.purged).map(|r| r.batch.as_str()).collect();
            i.apps
                .values()
                .filter(|a| {
                    (!a.removed || batch && with_jobs.contains(a.name.as_str()))
                        && a.persistent != batch
                        // A proof app is listed with its proof record.
                        && !s.fleet.app_known(&a.namespace, &a.name)
                        && s.app_visible(a, c, &q)
                })
                .cloned()
                .collect::<Vec<_>>()
        };
        let tag = c.map(|c| c.tag.as_deref().unwrap_or("")).or_else(|| q.get("tag").map(String::as_str));
        if batch {
            return Ok(Json(templates.iter().map(|a| s.batch_value(a, tag)).collect::<Vec<_>>()).into_response());
        }
        let mut apps: Vec<Value> = templates.iter().map(|a| s.app_value(a, tag)).collect();
        apps.extend(s.proof_app_values(c, &q, tag).await?);
        let last = |a: &Value| a["jobs"]["last_at"].as_f64().unwrap_or(0.0);
        apps.sort_by(|a, b| last(b).total_cmp(&last(a)));
        return Ok(Json(apps).into_response());
    }
    if method == Method::POST && parts == ["apps"] {
        if !batch {
            let mut body: fleet_proto::model::v1::RegisterAppRequest =
                serde_json::from_slice(&to_bytes(request.into_body(), 4 << 20).await?)
                    .map_err(|e| fail(400, format!("invalid app registration: {e}")))?;
            // A policy selects the native path: on a driver other than OpenShell's own,
            // the entry admits exactly the policy's native rules.
            if let Some(policy) = &body.policy {
                if body.spec["runtime"]["driver"] != "openshell" && body.spec["access_policy_sha256"].is_null() && body.spec.is_object() {
                    body.spec.0["access_policy_sha256"] = json!(crate::openshell::native_rules_hash(policy)
                        .map_err(|_| fail(400, "invalid policy: native_policy_base64 is not a SandboxPolicy"))?);
                }
            }
            body.validate().map_err(|e| fail(400, e.to_string()))?;
            return s.create_app(c, &q, body).await;
        }
        let mut body: Value =
            serde_json::from_slice(&to_bytes(request.into_body(), 1 << 20).await?)?;
        let name = text(&body, "name").to_string();
        if !crate::fleet::valid_app_name(&name) {
            return Err(fail(400, "invalid batch name"));
        }
        let (namespace, tag) = s.scope(c, &q, body["namespace"].as_str())?;
        if !body["image"].is_string() {
            return Err(fail(400, "image is required"));
        }
        let defaults = batch_defaults();
        if body.as_object().is_none_or(|o| {
            o.keys().any(|k| !BATCH_IDENTITY.contains(&k.as_str()) && !defaults.iter().any(|(key, _)| key == k))
        }) {
            return Err(fail(400, "unknown batch fields"));
        }
        for (key, default) in defaults {
            if body[key].is_null() {
                body[key] = default;
            }
        }
        check_batch_spec(&body)?;
        if c.is_some() && (!Batch(&body).allow().is_empty() || Batch(&body).user().is_some() || !body["runtime"].is_null()) {
            return Err(fail(403, "batch host mount roots, runtime user and runtime require administrator credentials"));
        }
        body["namespace"] = json!(namespace);
        body.as_object_mut().unwrap().remove("name");
        let _ops = s.ops.lock().await;
        s.ensure_name_free(&name)?;
        if s.inner.lock().apps.contains_key(&name) || s.fleet.app_known(&namespace, &name) {
            return Err(fail(409, format!("an app or batch named {name} exists")));
        }
        let app = WorkloadTemplate {
            name: name.clone(),
            namespace,
            tag,
            spec: body.into(),
            persistent: false,
            removed: false,
            workers: Vec::new(),
        };
        s.save("apps", &name, &app)?;
        s.inner.lock().apps.insert(name, app.clone());
        return Ok((StatusCode::CREATED, Json(s.batch_value(&app, app.tag.as_deref())),
        ).into_response());
    }
    if parts.first() == Some(&"apps") && parts.len() >= 2 {
        let name = parts[1];
        // A batch an earlier release deleted stays readable while it has job records; deleting
        // a deleted app or batch again removes those and retries its nodes' removal.
        let readable_deleted = batch && method == Method::GET && parts.len() == 2 && s.has_jobs(name)
            || method == Method::DELETE && parts.len() == 2;
        let mut app = s
            .inner
            .lock()
            .apps
            .get(name)
            .filter(|a| (!a.removed || readable_deleted) && a.persistent != batch)
            .cloned()
            .ok_or_else(|| fail(404, if batch { "unknown batch" } else { "unknown app" }))?;
        if !s.app_visible(&app, c, &q) {
            return Err(fail(404, if batch { "unknown batch" } else { "unknown app" }));
        }
        let tag = c.map(|c| c.tag.as_deref().unwrap_or("")).or_else(|| q.get("tag").map(String::as_str));
        let view = |s: &WorkloadController, app: &WorkloadTemplate| if batch { s.batch_value(app, tag) } else { s.app_value(app, tag) };
        if method == Method::GET && parts.len() == 2 {
            return Ok(Json(view(&s, &app)).into_response());
        }
        if method == Method::DELETE && parts.len() == 2 {
            let ops = s.ops.lock().await;
            s.ensure_not_scaling(&app.namespace, name)?;
            let running = s.still_running(&app);
            if !running.is_empty() {
                let kind = if batch { "batch" } else { "app" };
                return Err(fail(409, format!("{kind} {name} still runs: {}; delete it once nothing of it does", running.join("; "))));
            }
            let (deleted, files) = s.delete(&app.namespace, name, vec![])?;
            drop(ops);
            s.remove_files(files).await?;
            return Ok(Json(deleted).into_response());
        }
        if batch && parts.len() == 3 && parts[2] == "settings" && method == Method::PUT {
            let set: Value = serde_json::from_slice(&to_bytes(request.into_body(), 1 << 20).await?)?;
            let set = set.as_object().filter(|o| !o.is_empty()).cloned()
                .ok_or_else(|| fail(400, "set at least one setting"))?;
            if let Some(key) = set.keys().find(|k| !BATCH_SETTINGS.contains(&k.as_str())) {
                return Err(fail(400, format!("{key} cannot be updated; settings: {}", BATCH_SETTINGS.join(", "))));
            }
            WorkloadController::require_admin_settings(c, &set, &BATCH_ADMIN_SETTINGS)?;
            let _ops = s.ops.lock().await;
            app = s.inner.lock().apps.get(name).filter(|a| !a.removed && !a.persistent).cloned()
                .ok_or_else(|| fail(404, "unknown batch"))?;
            for (k, v) in &set {
                app.spec[k.as_str()] = v.clone();
            }
            check_batch_spec(&app.spec)?;
            s.save("apps", name, &app)?;
            s.inner.lock().apps.insert(name.into(), app.clone());
            // Jobs already accepted keep the settings they were submitted with.
            s.tell_nodes(&app.workers, json!({"batch":{"name":name}}), json!({"set": set}))?;
            return Ok(Json(s.batch_value(&app, tag)).into_response());
        }
        if parts.len() == 3 && parts[2] == "priority" && method == Method::PUT {
            let p = priority_of(request).await?;
            let _ops = s.ops.lock().await;
            app = s
                .inner
                .lock()
                .apps
                .get(name)
                .filter(|a| !a.removed && a.persistent != batch)
                .cloned()
                .ok_or_else(|| fail(404, "unknown app"))?;
            app.set_priority(p.into());
            s.save("apps", name, &app)?;
            s.inner.lock().apps.insert(name.into(), app.clone());
            return Ok(Json(view(&s, &app)).into_response());
        }
        // A restart is a disable, then an enable: every replica comes back as a new generation.
        let restart = parts.len() == 3 && parts[2] == "restart" && method == Method::POST && app.persistent;
        if restart && app.disabled() {
            return Err(fail(409, "the app is disabled; enable it instead"));
        }
        if restart
            || parts.len() == 3 && parts[2] == "disabled" && matches!(method, Method::PUT | Method::DELETE)
        {
            let steps: &[bool] = if restart { &[true, false] } else if method == Method::PUT { &[true] } else { &[false] };
            for &disabled in steps {
                if app.persistent && !disabled {
                    s.deploy(&app.namespace, name).await?;
                }
                let ids = {
                    let _ops = s.ops.lock().await;
                    app = s
                        .inner
                        .lock()
                        .apps
                        .get(name)
                        .filter(|a| !a.removed && a.persistent != batch)
                        .cloned()
                        .ok_or_else(|| fail(404, "unknown app"))?;
                    app.set_disabled(disabled);
                    s.save("apps", name, &app)?;
                    s.inner.lock().apps.insert(name.into(), app.clone());
                    if app.persistent {
                        // Every deployment changes; an offline node's waits until it reconnects.
                        let keys = s.app_deployments(&app.namespace, name);
                        s.begin_toggle(&keys, disabled)?;
                        s.online(&keys)
                    } else {
                        vec![]
                    }
                };
                s.wait_scales(&ids).await?;
            }
            app = s.inner.lock().apps.get(name).cloned().unwrap_or(app);
            return Ok(Json(view(&s, &app)).into_response());
        }
    }
    if batch_jobs {
        let batch = parts[1];
        if method == Method::GET && parts.len() == 3 {
            let limit = q
                .get("limit")
                .and_then(|n| n.parse::<usize>().ok())
                .unwrap_or(50)
                .min(10000);
            let active = q.get("active").is_some_and(|a| a == "1" || a == "true");
            let mut jobs = {
                s.inner
                    .lock()
                    .jobs
                    .values()
                    .filter(|r| {
                        !r.purged
                            && r.batch == batch
                            && s.visible(&r.namespace, r.tag.as_deref(), c, &q)
                            && (!active || !terminal(r.state()))
                    })
                    .cloned()
                    .collect::<Vec<_>>()
            };
            jobs.sort_by(|a, b| b.submitted_at().unwrap_or(0.0).total_cmp(&a.submitted_at().unwrap_or(0.0)));
            return Ok(Json(
                jobs.into_iter()
                    .take(limit)
                    .map(|r| r.value())
                    .collect::<Vec<_>>(),
            )
            .into_response());
        }
        if method == Method::POST && parts.len() == 3 {
            let body = serde_json::from_slice(&to_bytes(request.into_body(), 1 << 20).await?)?;
            return Ok((StatusCode::CREATED, Json(s.submit(batch, body, c, &q).await?)).into_response());
        }
        if parts.len() >= 4 {
            let id = parts[3];
            let job = |s: &WorkloadController| {
                Some(s.job(id, c, &q)?).filter(|r| r.batch == batch).ok_or_else(|| fail(404, "unknown batch job"))
            };
            let r = job(&s)?;
            if method == Method::GET && parts.len() == 4 {
                // One job also shows the submission it was accepted with; listings stay status only.
                let mut v = r.value();
                v["request"] = r.request.0.clone();
                return Ok(Json(v).into_response());
            }
            if method == Method::POST && parts.len() == 5 && matches!(parts[4], "cancel" | "preempt") {
                let preempt = parts[4] == "preempt";
                let _ops = s.ops.lock().await;
                let r = job(&s)?;
                return Ok(Json(s.stop_job(r, preempt).await?.value()).into_response());
            }
            if method == Method::GET && parts.len() == 5 && parts[4] == "logs" {
                return log_response(&s, &r, &q).await;
            }
        }
    }
    Err(fail(404, "unknown workload API operation"))
}

/// A `{"priority": N}` body's priority.
async fn priority_of(request: Request) -> anyhow::Result<i32> {
    let body: Value = serde_json::from_slice(&to_bytes(request.into_body(), 1 << 20).await?)?;
    body["priority"]
        .as_i64()
        .and_then(|p| i32::try_from(p).ok())
        .ok_or_else(|| fail(400, "priority must be a signed 32-bit integer"))
}

impl WorkloadController {
    /// The keys of `app`'s deployment records in `namespace`, but those being retired.
    pub(crate) fn app_deployments(&self, namespace: &str, app: &str) -> Vec<String> {
        let i = self.inner.lock();
        i.deployments.iter()
            .filter(|(_, d)| d.entry().app() == app && d.entry().namespace() == namespace && !scaling::retiring(&i, d))
            .map(|(k, _)| k.clone())
            .collect()
    }

    /// The registered proof app `name` the caller selects: in its namespace (a token's, or the
    /// one `?namespace=` gives), or for an administrator who gives none, the one of that name.
    fn proof_app(&self, c: Option<&Token>, q: &BTreeMap<String, String>, name: &str) -> anyhow::Result<Option<crate::store::App>> {
        if c.is_some() || q.contains_key("namespace") {
            let (namespace, _) = self.scope(c, q, None)?;
            return Ok(self.fleet.app(&namespace, name));
        }
        let all: Vec<_> = self.fleet.namespaces().into_iter().filter_map(|n| self.fleet.app(&n.id, name)).collect();
        match all.len() {
            0 | 1 => Ok(all.into_iter().next()),
            n => Err(fail(400, format!("{n} namespaces have an app {name}: select one with --namespace"))),
        }
    }

    /// The registered app `name` of the namespace as it is now, with its job counts.
    async fn stored_proof_app(&self, namespace: &str, name: &str, tag: Option<&str>) -> anyhow::Result<Value> {
        let (app, anchored) = self.fleet.apps().await?.into_iter()
            .find(|(a, _)| a.namespace == namespace && a.name == name)
            .ok_or_else(|| fail(404, "unknown app"))?;
        self.proof_app_value(&app, anchored.as_deref(), tag).await
    }

    /// A scale, policy or settings request for `app`'s deployments.
    #[allow(clippy::too_many_arguments)]
    async fn app_action(&self, c: Option<&Token>, q: &BTreeMap<String, String>, namespace: &str, app: &str,
        action: &str, method: &Method, request: Request,
    ) -> anyhow::Result<Response> {
        if action == "policy" {
            self.require_app_scope(c, namespace, app)?;
            return self.app_policy_request(namespace, app, method, request).await;
        }
        if action == "settings" {
            if method != Method::PUT {
                return Err(fail(405, "PUT required"));
            }
            let node = q.get("node").map(String::as_str);
            self.require_deployment_scope(c, namespace, app, node)?;
            let set: Value = serde_json::from_slice(&to_bytes(request.into_body(), 1 << 20).await?)?;
            if let Some(settings) = set.as_object() {
                Self::require_admin_settings(c, settings, &Self::ADMIN_APP_SETTINGS)?;
            }
            if q.get("dry_run").is_some_and(|v| v == "true") {
                return Ok(Json(self.check_update(namespace, app, node, set).await?).into_response());
            }
            return Ok((StatusCode::ACCEPTED, Json(self.request_update(namespace, app, node, set).await?)).into_response());
        }
        if method == Method::GET {
            self.require_deployment_scope(c, namespace, app, q.get("node").map(String::as_str))?;
            return Ok(Json(self.scale_status(namespace, app, q.get("node").map(String::as_str))?).into_response());
        }
        if method == Method::PUT {
            let body: fleet_proto::model::v1::ScaleRequest = serde_json::from_slice(&to_bytes(request.into_body(), 4096).await?)?;
            self.require_deployment_scope(c, namespace, app, body.node.as_deref())?;
            return Ok((StatusCode::ACCEPTED, Json(self.request_scale(namespace, app, body).await?)).into_response());
        }
        Err(fail(405, "GET or PUT required"))
    }

    /// `/apps/NAME/policy`: a native OpenShell app's policy, which the scheduler launches
    /// every replica generation with. Its owner sets, reads and removes it.
    async fn app_policy_request(&self, namespace: &str, app: &str, method: &Method, request: Request,
    ) -> anyhow::Result<Response> {
        use trusted_shim::rail::Error;
        let rejected = |e: Error| match e {
            Error::Unavailable => fail(503, "this scheduler has no OpenShell compute extension with its gateway settings, or its storage failed"),
            Error::Rejected => fail(400, "only a native OpenShell app takes a policy, and its access_policy_sha256, if set, must be the policy's native rules"),
            _ => fail(400, "invalid policy: a Rail policy bundle with its digest, a context object, native_policy_base64, a principal and a positive cost"),
        };
        let result = match *method {
            Method::GET => crate::openshell::app_policy(self, namespace, app)
                .map_err(|e| if matches!(e, Error::Rejected) { fail(404, "the app has no policy") } else { rejected(e) })?,
            Method::PUT => {
                let policy: fleet_proto::model::v1::AppPolicy =
                    serde_json::from_slice(&to_bytes(request.into_body(), 4 << 20).await?)
                        .map_err(|e| fail(400, format!("invalid policy: {e}")))?;
                // An app with pods runs it from its next revision, which each pod moves to at its next start.
                if self.pod_app(namespace, app).is_some() {
                    let _ops = self.ops.lock().await;
                    let pods = self.pod_app(namespace, app).ok_or_else(|| fail(404, "unknown app"))?;
                    let target = self.bound_template(&pods, &policy)?;
                    crate::openshell::set_app_policy(self, namespace, app, &target, policy, true).await.map_err(rejected)?;
                    self.set_pod_template(pods, target)?;
                    let result = crate::openshell::app_policy(self, namespace, app).map_err(rejected)?;
                    return Ok(([(axum::http::header::CACHE_CONTROL, "no-store")], Json(result)).into_response());
                }
                // The settings each node runs the app with, or its template before it is placed.
                let specs: Vec<Value> = match self.unplaced(namespace, app) {
                    Some(template) => vec![template.spec.0],
                    None => self.app_deployment_list(namespace, app, None).into_iter().map(|(_, d)| d.spec.0).collect(),
                };
                for (i, spec) in specs.iter().enumerate() {
                    crate::openshell::set_app_policy(self, namespace, app, spec, policy.clone(), i + 1 == specs.len()).await.map_err(rejected)?;
                }
                if specs.is_empty() {
                    return Err(fail(404, "the app runs on no node"));
                }
                crate::openshell::app_policy(self, namespace, app).map_err(rejected)?
            }
            Method::DELETE => {
                let _ops = self.ops.lock().await;
                // A pod that ran under it has its disk in the native driver's keeping, which no
                // unbound launch takes back.
                let pods = self.pod_app(namespace, app);
                if let Some(pods) = &pods {
                    let bound = self.pods_bound(pods);
                    if !bound.is_empty() {
                        return Err(fail(409, format!("pods {} run under the policy: delete them first", bound.join(", "))));
                    }
                }
                crate::openshell::unset_app_policy(self, namespace, app).await.map_err(rejected)?;
                // Its next revision is unbound again.
                if let Some(pods) = pods.filter(|p| p.spec.0["runtime"]["driver"] != "openshell") {
                    let mut spec = pods.spec.0.clone();
                    if let Some(fields) = spec.as_object_mut() {
                        fields.remove("access_policy_sha256");
                    }
                    self.set_pod_template(pods, spec)?;
                }
                json!({})
            }
            _ => return Err(fail(405, "GET, PUT or DELETE required")),
        };
        Ok(([(axum::http::header::CACHE_CONTROL, "no-store")], Json(result)).into_response())
    }

    /// A request for a registered proof app: `rest` is the path after `/apps/NAME`.
    async fn proof_app_request(&self, c: Option<&Token>, q: &BTreeMap<String, String>, app: crate::store::App,
        method: &Method, rest: &[&str], request: Request,
    ) -> anyhow::Result<Response> {
        let tag = c.map(|c| c.tag.clone().unwrap_or_default()).or_else(|| q.get("tag").cloned());
        if c.is_some_and(|c| app.namespace != c.namespace.clone().unwrap_or_default()) {
            return Err(fail(404, "unknown app"));
        }
        let (namespace, name) = (app.namespace.clone(), app.name.clone());
        // Changing the app changes every deployment of it: a token's tag must cover them.
        let changes = !matches!((method, rest), (&Method::GET, _) | (&Method::POST, ["jobs"]) | (_, ["scale" | "settings"]));
        if changes {
            if let Some(c) = c {
                let i = self.inner.lock();
                // So must the tag the app was created for: until the app is placed, no deployment
                // records it.
                let owner = i.apps.get(&name).filter(|t| !t.removed && t.namespace == namespace)
                    .and_then(WorkloadTemplate::fixed_tag);
                if owner.is_some_and(|tag| c.tag.as_deref() != Some(tag)) {
                    return Err(fail(403, "another tag owns this app"));
                }
                if i.deployments.values().map(AppDeployment::entry).any(|d| d.namespace() == namespace && d.app() == name
                    && d.tag().is_some_and(|tag| c.tag.as_deref() != Some(tag))) {
                    return Err(fail(403, "another tag's deployments run this app"));
                }
            }
        }
        match (method, rest) {
            (&Method::GET, []) => Ok(Json(self.stored_proof_app(&namespace, &name, tag.as_deref()).await?).into_response()),
            (&Method::DELETE, []) => {
                let guard = self.app_lifecycle_guard(&namespace, &name).await?;
                let (mut deleted, files) = self.fleet.delete_app(&namespace, &name).await?;
                let (removed, records) = self.delete(&namespace, &name, files)?;
                drop(guard);
                self.remove_files(records).await?;
                deleted["nodes"] = removed["nodes"].clone();
                Ok(Json(deleted).into_response())
            }
            (&Method::PUT, ["priority"]) => {
                let p = priority_of(request).await?;
                Ok(Json(self.fleet.set_app_priority(&namespace, &name, p).await?).into_response())
            }
            (&Method::PUT | &Method::DELETE, ["disabled"]) | (&Method::POST, ["restart"]) => {
                // A restart is a disable, then an enable: every replica comes back as a new generation.
                let steps: &[bool] = match *method {
                    Method::POST if app.disabled => return Err(fail(409, "the app is disabled; enable it instead")),
                    Method::POST => &[true, false],
                    Method::PUT => &[true],
                    _ => &[false],
                };
                for &disabled in steps {
                    if !disabled {
                        self.deploy(&namespace, &name).await?;
                    }
                    // Every deployment changes; an offline node's waits until it reconnects.
                    let keys = self.app_deployments(&namespace, &name);
                    {
                        let _ops = self.ops.lock().await;
                        // Refused while another change is under way, before anything changes.
                        self.begin_toggle(&keys, disabled)?;
                        // Its jobs are refused until its prover is up again, which re-enables it.
                        self.fleet.set_app_disabled(&namespace, &name, disabled || !keys.is_empty()).await?;
                    }
                    self.wait_scales(&self.online(&keys)).await?;
                }
                Ok(Json(self.stored_proof_app(&namespace, &name, tag.as_deref()).await?).into_response())
            }
            (_, [action]) if matches!(*action, "scale" | "settings") => {
                self.app_action(c, q, &namespace, &name, action, method, request).await
            }
            (&Method::GET, ["replicas", replica, "logs"]) => self.replica_logs(c, &namespace, &name, replica, q).await,
            (_, ["replicas", _, "logs"]) => Err(fail(405, "GET required")),
            (_, ["jobs", jobs @ ..]) => {
                crate::proof_api::app_jobs(self, c, q, &app, tag.as_deref(), method, jobs, request).await
            }
            _ => Err(fail(404, "unknown app operation")),
        }
    }
}
/// `POST /apps/NAME/exec[?replica=ALLOCATION]`: the owner runs a command in one replica of
/// its native OpenShell app. The replica's activated policy decides each call.
async fn app_exec(s: &Arc<WorkloadController>, c: Option<&Token>, q: &BTreeMap<String, String>, namespace: &str, app: &str,
    method: &Method, request: Request,
) -> anyhow::Result<Response> {
    use trusted_shim::rail::Error;
    if method != Method::POST {
        return Err(fail(405, "POST required"));
    }
    use crate::openshell::Refusal;
    s.require_app_scope(c, namespace, app)?;
    let input: crate::openshell::ExecInput = serde_json::from_slice(&to_bytes(request.into_body(), 90 << 20).await?)
        .map_err(|e| fail(400, format!("invalid exec: {e}")))?;
    let replica = q.get("replica").map(String::as_str);
    let caller = crate::openshell::Caller { token: c.map(|c| c.id.clone()), approval: q.get("approval").cloned() };
    let private = [(axum::http::header::CACHE_CONTROL, "no-store")];
    let output = match crate::openshell::app_exec(s, namespace, app, replica, caller, input).await {
        Ok(output) => output,
        // The policy's answer, and the approval request to approve when it asked for one.
        Err(Refusal::Policy(mut answer)) => {
            answer["error"] = json!(if answer["approval"].is_object() {
                "the app's policy requires an approval for this exec: POST /apps/NAME/approvals/ID, then send it again with ?approval=ID"
            } else {
                "the app's policy does not allow this exec"
            });
            return Ok((StatusCode::FORBIDDEN, private, Json(answer)).into_response());
        }
        Err(Refusal::Replica) => return Err(fail(409, "select one replica of the app with ?replica=ALLOCATION; GET /apps/NAME/policy lists them")),
        Err(Refusal::Approval) => return Err(fail(409, "the approval is not approved, is used or expired, or is for another exec or generation")),
        Err(Refusal::Rail(Error::InvalidInput)) => return Err(fail(400, "invalid exec: 1 to 256 arguments, base64 stdin and timeout_seconds of 1 to 600")),
        Err(Refusal::Rail(Error::Unavailable)) => return Err(fail(503, "exec is unavailable: it needs the scheduler's gateway settings, a free exec slot and the gateway's answer")),
        Err(Refusal::Rail(_)) => return Err(fail(409, "the replica takes no exec: its launch must be created and current, its policy active with budget left, and user its policy's run_as_user")),
    };
    Ok((private, Json(output)).into_response())
}

/// `GET /apps/NAME/approvals` and `POST /apps/NAME/approvals/ID`: the requests to approve an
/// exec the app's policy answered `approval_required`, and the decision on one.
async fn app_approvals(s: &Arc<WorkloadController>, c: Option<&Token>, namespace: &str, app: &str, id: Option<&str>,
    method: &Method, request: Request,
) -> anyhow::Result<Response> {
    use trusted_shim::rail::Error;
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Decision { approver: String, approve: bool }
    s.require_app_scope(c, namespace, app)?;
    let result = match (method, id) {
        (&Method::GET, None) => crate::openshell::app_approvals(s, namespace, app),
        (&Method::POST, Some(id)) => {
            let d: Decision = serde_json::from_slice(&to_bytes(request.into_body(), 4096).await?)
                .map_err(|e| fail(400, format!("invalid approval: {e}")))?;
            crate::openshell::decide_approval(s, namespace, app, id, &d.approver, d.approve, c.map(|c| c.id.as_str()))
        }
        _ => return Err(fail(405, "GET /apps/NAME/approvals, or POST /apps/NAME/approvals/ID")),
    };
    let value = result.map_err(|e| match e {
        Error::InvalidInput => fail(400, "approver: 1 to 256 characters"),
        Error::Rejected => fail(404, "the app has no such approval request"),
        Error::Conflict => fail(409, "the approval request is decided already, or expired"),
        _ => fail(503, "this scheduler has no OpenShell compute extension, or its storage failed"),
    })?;
    Ok(([(axum::http::header::CACHE_CONTROL, "no-store")], Json(value)).into_response())
}

/// A log read as every log API answers it: its text, the offset a read of what follows
/// starts at, and whether nothing more will follow.
pub(super) fn log_reply(chunk: LogChunk, done: bool) -> Response {
    Json(json!({"data": String::from_utf8_lossy(&chunk.data), "offset": chunk.offset, "done": done})).into_response()
}

async fn log_response(
    s: &WorkloadController,
    r: &Job,
    q: &BTreeMap<String, String>,
) -> anyhow::Result<Response> {
    if q.get("rank").is_some_and(|rank| rank != "0") {
        return Err(fail(400, "batch logs are local to one machine; only rank 0 exists",
        ));
    }
    use tokio::io::{AsyncReadExt, AsyncSeekExt};
    let path = s
        .dir
        .join("artifacts")
        .join(&r.id)
        .join(&r.lease)
        .join("logs");
    let mut file = match tokio::fs::File::open(path).await {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Ok(log_reply(LogChunk { data: vec![], offset: 0 }, terminal(r.state()) && r.logs_ready))
        }
        Err(e) => return Err(e.into()),
    };
    let length = file.metadata().await?.len();
    let tail = q.get("offset").is_none();
    let offset = q
        .get("offset")
        .and_then(|o| o.parse::<u64>().ok())
        .unwrap_or(length.saturating_sub(256 << 10))
        .min(length);
    file.seek(std::io::SeekFrom::Start(offset)).await?;
    let mut bytes = vec![];
    file.take(1 << 20).read_to_end(&mut bytes).await?;
    let end = offset + bytes.len() as u64;
    let mut data = String::from_utf8_lossy(&bytes).into_owned();
    if tail {
        let lines = q
            .get("lines")
            .and_then(|n| n.parse::<usize>().ok())
            .unwrap_or(100)
            .min(10000);
        let chunks = data.lines().collect::<Vec<_>>();
        data = chunks[chunks.len().saturating_sub(lines)..].join("\n");
        if !data.is_empty() {
            data.push('\n');
        }
    }
    Ok(log_reply(LogChunk { data: data.into_bytes(), offset: end }, terminal(r.state()) && r.logs_ready && end == length))
}
async fn internal_logs(
    s: Arc<WorkloadController>,
    request: Request,
    parts: &[&str],
    q: &BTreeMap<String, String>,
) -> anyhow::Result<Response> {
    if !token::bearer_matches(
        request
            .headers()
            .get(token::HEADER)
            .and_then(|v| v.to_str().ok()),
        &s.cluster,
    ) {
        return Err(fail(401, "internal token required"));
    }
    if parts.len() != 4 || parts[1] != "jobs" {
        return Err(fail(404, "unknown artifact"));
    }
    let id = parts[2];
    let name = parts[3];
    let r = s
        .inner
        .lock()
        .jobs
        .get(id)
        .cloned()
        .ok_or_else(|| fail(404, "unknown job"))?;
    if request
        .headers()
        .get("x-fleet-worker")
        .and_then(|v| v.to_str().ok())
        != r.worker.as_deref()
        || request
            .headers()
            .get("x-fleet-lease")
            .and_then(|v| v.to_str().ok())
            != Some(r.lease.as_str())
    {
        return Err(fail(409, "stale or wrong execution lease"));
    }
    if !matches!(name, "logs" | "logs-offset") {
        return Err(fail(404, "unknown log operation"));
    }
    let path = s.dir.join("artifacts").join(id).join(&r.lease).join("logs");
    if request.method() == Method::GET && name == "logs-offset" {
        return Ok(Json(
            json!({"offset":tokio::fs::metadata(path).await.map(|m|m.len()).unwrap_or(0)}),
        )
        .into_response());
    }
    if request.method() != Method::PUT {
        return Err(fail(405, "PUT required"));
    }
    if name == "logs" {
        use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
        let _ops = s.ops.lock().await;
        tokio::fs::create_dir_all(path.parent().unwrap()).await?;
        let mut file = tokio::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)
            .await?;
        let offset = q
            .get("offset")
            .and_then(|n| n.parse::<u64>().ok())
            .ok_or_else(|| fail(400, "offset required"))?;
        let bytes = to_bytes(request.into_body(), 1 << 20).await?;
        let length = file.metadata().await?.len();
        if offset > length {
            return Err(fail(409, "log offset mismatch"));
        }
        file.seek(std::io::SeekFrom::Start(offset)).await?;
        if offset < length {
            let mut existing = vec![0; bytes.len()];
            file.read_exact(&mut existing).await?;
            if existing != bytes {
                return Err(fail(409, "log contents conflict"));
            }
        } else {
            file.write_all(&bytes).await?;
            file.sync_all().await?;
        }
        return Ok(Json(json!({"offset":offset+bytes.len() as u64})).into_response());
    }
    Err(fail(405, "unsupported log operation"))
}

#[cfg(test)]
#[path = "../tests/workloads/mod.rs"]
mod tests;

#[path = "workloads_scale.rs"]
mod scaling;

#[path = "workloads_views.rs"]
mod views;
pub(crate) use views::Deployed;

#[path = "workloads_records.rs"]
mod records;

#[path = "workloads_policy.rs"]
mod policy;

#[path = "workloads_pods.rs"]
mod pods;
