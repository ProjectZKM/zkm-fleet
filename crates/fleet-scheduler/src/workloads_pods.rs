//! Pods of apps with pods. A pod is a keyed workload of its app with its own
//! environment, labels, shape, disk and, over its app's template, its own launch
//! (image, command, user, home...), started and stopped on its own. The
//! scheduler places it once, on the node its disk then stays on, keeps what it should be, and
//! sends that node one SET_POD command whenever that changes; the node reports how it is.
use super::*;
use fleet_proto::model::v1::PodReport;
use fleet_proto::workload::{disk_image_bytes, pod_effective, pod_extensions_allowed, pod_launchable, pod_template, revision,
    valid_pod_key, validate_pod_launch, Resources, Shape, POD_DISK_ADOPTION_CAPABILITY, POD_LAUNCH};
use serde::Deserialize;

/// The most environment variables and labels a pod has.
const MAX_ENV: usize = 256;
const MAX_LABELS: usize = 64;

/// A pod's record: what it should be, and what its node last said of it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub(super) struct Pod {
    pub app: String,
    pub key: String,
    pub namespace: String,
    pub tag: Option<String>,
    /// The node it was placed on when it was created: its disk is there.
    pub node: String,
    pub shape: String,
    pub env: BTreeMap<String, String>,
    pub labels: BTreeMap<String, String>,
    /// Its own launch fields (`POD_LAUNCH`), over its revision's template.
    #[serde(skip_serializing_if = "serde_json::Map::is_empty")]
    pub launch: serde_json::Map<String, Value>,
    /// The revision of its app's template it runs; a start with `revision: latest` moves it on.
    pub revision: String,
    /// The revision of what it last ran, its effective template: the app's template with its
    /// launch over it.
    pub spec: Option<String>,
    /// The user and disk_target its disk was made for, from its first start on.
    pub disk_owner: Option<(Value, Value)>,
    /// `running`, `stopped` or `deleted`.
    pub desired: String,
    /// Environment for its next start only, until that start is sent.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub env_once: BTreeMap<String, String>,
    /// The digest of the parameters its node was last sent, and that command.
    pub sent: Option<String>,
    pub command: Option<String>,
    /// As its node reports it: empty until the node holds it.
    pub state: String,
    pub generation: u64,
    pub error: Option<String>,
    pub exit: Option<Value>,
    pub env_once_keys: Vec<String>,
    /// Since when its node has seen it answer its health check idle while running.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idle_since: Option<f64>,
    /// When its node last changed it.
    pub updated_at: f64,
    pub created_at: f64,
}

/// A revision of the template an app's pods run: its app, and when a pod last moved to it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub(super) struct Revision {
    pub app: String,
    pub pinned_at: f64,
    pub template: Value,
}

/// How many revisions an app keeps: the newest, by when a pod last moved to each.
pub(super) const KEPT_REVISIONS: usize = 2;

/// A pod's record id, unique as app names are.
pub(super) fn pod_id(app: &str, key: &str) -> String {
    format!("{app}.{key}")
}

impl Pod {
    fn id(&self) -> String {
        pod_id(&self.app, &self.key)
    }
    /// Its share of its namespace's quota while it is to run.
    fn allocation(&self) -> String {
        format!("pod:{}", self.id())
    }
    /// Whether its container may be up: it is to run, or its node has not stopped it yet.
    fn up(&self) -> bool {
        self.desired == "running" || matches!(self.state.as_str(), "starting" | "running" | "stopping")
    }
    /// Its runtime instance while it runs ready on a live node: the execution identity
    /// (allocation `key`, its generation) and services the data router reaches it by.
    /// A policy-bound pod's also needs its launch's policy route ready (`routed`).
    fn instance(&self, i: &WorkloadState, routed: impl Fn(&fleet_proto::model::v1::RuntimeInstance) -> bool) -> Option<Value> {
        if self.state != "running" {
            return None;
        }
        let worker = i.workers.get(&self.node).filter(|w| !w.ended && w.report.ready && now() - w.seen < 30.0)?;
        worker.report.runtime_instances.iter()
            .find(|r| r.ready && r.entry_name == self.app && r.execution.namespace == self.namespace
                && r.execution.allocation_id == self.key && r.execution.generation == self.generation && routed(r))
            .map(|r| json!({"execution": r.execution, "services": r.services}))
    }
    fn value(&self, latest: &str, instance: Option<Value>) -> Value {
        json!({"runtime_instance": instance,"app": self.app, "key": self.key, "namespace": self.namespace, "tag": self.tag, "node": self.node,
            "shape": self.shape, "env": self.env.keys().collect::<Vec<_>>(), "labels": self.labels,
            "launch": self.launch, "revision": self.revision,
            "latest": self.revision == latest, "desired": self.desired,
            "state": if self.state.is_empty() { "pending" } else { &self.state },
            "generation": self.generation, "error": self.error, "exit": self.exit, "env_once_keys": self.env_once_keys,
            "idle_since": self.idle_since, "updated_at": (self.updated_at > 0.0).then_some(self.updated_at), "created_at": self.created_at})
    }
}

/// What Fleet admits a policy-bound pod's launch on `worker` as, with the quota allocation
/// it runs under: its pod's effective template with its own environment, its shape's limits
/// and its disk, as the shim's own drivers run a pod. None unless pod `key` of app `entry`
/// in `namespace` is to run on `worker`, policy-bound.
pub(super) fn native_pod_launch(i: &WorkloadState, worker: &str, entry: &str, namespace: &str, key: &str)
    -> Option<(Value, String)> {
    let m = i.pods.get(&pod_id(entry, key)).filter(|m| m.node == worker && m.namespace == namespace && m.desired == "running")?;
    let effective = pod_effective(&i.revisions.get(&m.revision)?.template, &m.launch);
    if !Entry(&effective).native_access() {
        return None;
    }
    let pods = Entry(&effective).pods()?;
    let shape = pods.shape(&m.shape)?;
    let mut env = effective["env"].as_object().cloned().unwrap_or_default();
    env.extend(m.env.iter().map(|(k, v)| (k.clone(), json!(v))));
    // Its home and temporary files are on its disk.
    for name in ["HOME", "TMPDIR"] {
        env.entry(name).or_insert_with(|| json!(pods.disk_target()));
    }
    let mut spec = effective.clone();
    spec["env"] = Value::Object(env);
    spec["cpus"] = json!(shape.0["cpu_limit"].as_f64().unwrap_or(shape.cpus()));
    spec["memory_gb"] = json!(shape.memory_limit_gb());
    spec["disks"] = json!([{"name": "home", "target": pods.disk_target(),
        "bytes": disk_image_bytes(shape.disk_gb(), shape.bytes_per_inode()), "bytes_per_inode": shape.bytes_per_inode()}]);
    Some((spec, m.allocation()))
}

/// Why a pod of app `app` can't launch as `effective` with its own `env` when that is
/// policy-bound: what registering it as an app refuses, which the node and shim refuse at its
/// launch too.
fn bound_launch_refused(app: &str, effective: &Value, env: &BTreeMap<String, String>) -> Option<String> {
    // Its app's entry also holds what the scheduler keeps of the app, such as its name.
    use fleet_proto::model::v1::RegisterAppRequest as App;
    let mut spec = effective.clone();
    if let Some(all) = spec.get_mut("env").and_then(Value::as_object_mut) {
        all.extend(env.iter().map(|(k, v)| (k.clone(), json!(v))));
    } else if !env.is_empty() {
        spec["env"] = json!(env);
    }
    spec.as_object_mut()?.retain(|k, _| App::SPEC_SETTINGS.contains(&k.as_str()) || App::CONTAINER_SETTINGS.contains(&k.as_str()));
    Entry(effective).native_access().then(|| App {
        name: app.into(), spec: spec.into(), ..Default::default()
    }.validate().err().map(|e| e.to_string())).flatten()
}

impl WorkloadController {
    /// Why app `app` of namespace `namespace` (its id) may not give `spec`'s extension payloads:
    /// each of an extension the gateway runs must name an issuer bound to it
    /// (`policy_gateway.openshell.extension_issuers`). On a `template`, an empty payload is
    /// one each pod gives.
    pub(super) fn issuer_refused(&self, namespace: &str, app: &str, spec: &Value, template: bool) -> Option<String> {
        let o = self.fleet.cfg.policy_gateway.as_ref().and_then(|p| p.openshell.as_ref())?;
        let checked: Vec<&str> = o.extensions.keys().map(String::as_str).collect();
        let name = self.fleet.namespace(namespace).map(|n| n.name);
        let known: Vec<&str> = [Some(namespace), name.as_deref()].into_iter().flatten().collect();
        fleet_proto::workload::extension_issuer_refused(&spec["extensions"], &checked, &o.extension_issuers, &known, app, template)
    }
}

/// Whether pod `m` is on a policy-bound revision: its disk may be the native driver's by now.
fn bound_now(i: &WorkloadState, m: &Pod) -> bool {
    i.revisions.get(&m.revision).is_some_and(|r| Entry(&pod_effective(&r.template, &m.launch)).native_access())
}

/// What `node` lacks to launch a pod of `entry` policy-bound and, when `moves`, to hand a
/// pod's disk over from its unbound launch to it; None when it has both.
fn lacks_bound(i: &WorkloadState, node: &str, entry: Entry<'_>, moves: bool) -> Option<String> {
    let Some(w) = i.workers.get(node).filter(|w| !w.ended) else {
        return Some(format!("{node}, which holds its pods, is not connected"));
    };
    let mut missing = w.report.missing_runtime(entry);
    if moves && !w.report.runtime_capabilities.iter().any(|c| c == POD_DISK_ADOPTION_CAPABILITY) {
        missing.push(POD_DISK_ADOPTION_CAPABILITY.into());
    }
    (!missing.is_empty()).then(|| format!("{node}, which holds its pods, lacks {}", missing.join(" and ")))
}

/// A pod's settings, as `PUT /apps/{app}/pods/{key}` gives them. A new pod needs
/// its shape; a change keeps what it does not give. A launch field set to null returns
/// to its template's, and a null `env` or `labels` clears it.
#[derive(Default)]
struct PodSettings {
    shape: Option<String>,
    env: Option<BTreeMap<String, String>>,
    labels: Option<BTreeMap<String, String>>,
    launch: serde_json::Map<String, Value>,
}

impl PodSettings {
    fn parse(body: &[u8]) -> anyhow::Result<Self> {
        let invalid = |e: String| fail(400, format!("invalid pod: {e}"));
        let mut fields: serde_json::Map<String, Value> = serde_json::from_slice(body).map_err(|e| invalid(e.to_string()))?;
        if fields.get("shape").is_some_and(Value::is_null) {
            return Err(invalid("a pod always has a shape".into()));
        }
        // A null map clears it, as a null launch field returns to the template's.
        let mut take = |key: &str| fields.remove(key).map(|v| if v.is_null() { json!({}) } else { v });
        let shape = take("shape").map(serde_json::from_value).transpose().map_err(|e| invalid(e.to_string()))?;
        let env = take("env").map(serde_json::from_value).transpose().map_err(|e| invalid(e.to_string()))?;
        let labels = take("labels").map(serde_json::from_value).transpose().map_err(|e| invalid(e.to_string()))?;
        if let Some(key) = fields.keys().find(|k| !POD_LAUNCH.contains(&k.as_str())) {
            return Err(invalid(format!("unknown field {key}: a pod takes shape, env, labels and {}", POD_LAUNCH.join(", "))));
        }
        validate_pod_launch(&fields.iter().filter(|(_, v)| !v.is_null()).map(|(k, v)| (k.clone(), v.clone())).collect())
            .map_err(|e| fail(400, e))?;
        Ok(Self { shape, env, labels, launch: fields })
    }
}

/// The user and home its disk was made for: they can't change while it has one.
fn disk_owner(effective: &Value) -> (Value, Value) {
    (effective["user"].clone(), effective["pods"]["disk_target"].clone())
}

/// `POST /apps/{app}/pods/{key}/start`: environment for this start only, and
/// `revision: latest` to run the app's current template.
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct StartRequest {
    #[serde(default)]
    env_once: BTreeMap<String, String>,
    revision: Option<String>,
}

fn valid_env(env: &BTreeMap<String, String>) -> bool {
    env.len() <= MAX_ENV
        && env.keys().all(|k| {
            !k.is_empty() && k.len() <= 128 && !k.as_bytes()[0].is_ascii_digit()
                && k.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        })
        && env.iter().map(|(k, v)| k.len() + v.len()).sum::<usize>() <= 65536
}

fn valid_labels(labels: &BTreeMap<String, String>) -> bool {
    labels.len() <= MAX_LABELS
        && labels.iter().all(|(k, v)| {
            !k.is_empty() && k.len() <= 63 && k.as_bytes()[0].is_ascii_alphanumeric()
                && k.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"._/-".contains(&b))
                && v.len() <= 256 && !v.chars().any(char::is_control)
        })
}

impl WorkloadController {
    /// App `app` of `namespace` when it runs pods.
    pub(super) fn pod_app(&self, namespace: &str, app: &str) -> Option<WorkloadTemplate> {
        self.inner.lock().apps.get(app)
            .filter(|a| a.persistent && !a.removed && a.namespace == namespace && a.entry().pods().is_some())
            .cloned()
    }

    /// The pods of app `app`, how many.
    pub(super) fn pod_count(&self, app: &str) -> usize {
        self.inner.lock().pods.values().filter(|m| m.app == app).count()
    }

    fn save_pod(&self, m: &Pod) -> anyhow::Result<()> {
        self.save("pods", &m.id(), m)?;
        self.inner.lock().pods.insert(m.id(), m.clone());
        Ok(())
    }

    /// Forgets a deleted pod and its last command.
    fn forget_pod(&self, m: &Pod) -> anyhow::Result<()> {
        self.inner.lock().pods.remove(&m.id());
        gone(fs::remove_file(self.dir.join("pods").join(format!("{}.json", m.id()))))?;
        if let Some(id) = &m.command {
            self.forget_command(id)?;
        }
        Ok(())
    }

    /// Forgets a done command nothing reads any more.
    fn forget_command(&self, id: &str) -> anyhow::Result<()> {
        let done = { self.inner.lock().commands.get(id).is_some_and(|c| c.done) };
        if done {
            self.inner.lock().commands.remove(id);
            remove_records(&self.dir, &[], &[id.to_owned()])?;
        }
        Ok(())
    }

    /// Keeps `app`'s template as its newest revision and names it; of its older revisions,
    /// it keeps KEPT_REVISIONS - 1.
    pub(super) fn pin(&self, app: &WorkloadTemplate) -> anyhow::Result<String> {
        let template = pod_template(&app.spec);
        let name = revision(&template);
        let newest = {
            let i = self.inner.lock();
            i.revisions.iter().filter(|(_, r)| r.app == app.name)
                .max_by(|a, b| a.1.pinned_at.total_cmp(&b.1.pinned_at)).map(|(n, _)| n.clone())
        };
        if newest.as_deref() != Some(name.as_str()) {
            let r = Revision { app: app.name.clone(), pinned_at: now(), template };
            self.save("revisions", &name, &r)?;
            self.inner.lock().revisions.insert(name.clone(), r);
            self.forget_revisions(&app.name, KEPT_REVISIONS)?;
        }
        Ok(name)
    }

    /// Drops app `app`'s revisions but the newest `kept`, whichever pods run them.
    pub(super) fn forget_revisions(&self, app: &str, kept: usize) -> anyhow::Result<()> {
        let old: Vec<String> = {
            let i = self.inner.lock();
            let mut mine: Vec<(&String, &Revision)> = i.revisions.iter().filter(|(_, r)| r.app == app).collect();
            mine.sort_by(|a, b| b.1.pinned_at.total_cmp(&a.1.pinned_at));
            mine.into_iter().skip(kept).map(|(n, _)| n.clone()).collect()
        };
        for name in old {
            self.inner.lock().revisions.remove(&name);
            gone(fs::remove_file(self.dir.join("revisions").join(format!("{name}.json"))))?;
        }
        Ok(())
    }

    /// The template app `app`'s pods run once `policy` is its policy: its own, admitting the
    /// policy's native rules on a driver other than OpenShell's. A pod moves to it at its next
    /// start with `revision: latest`. Refused unless each pod runs as the policy's user, who
    /// owns its disk, and each node holding them launches it policy-bound and, for a pod whose
    /// disk an unbound launch made, hands that disk over to the bound one.
    pub(super) fn bound_template(&self, app: &WorkloadTemplate, policy: &fleet_proto::model::v1::AppPolicy) -> anyhow::Result<Value> {
        let mut target = app.spec.0.clone();
        if target["runtime"]["driver"] != "openshell" {
            target["access_policy_sha256"] = json!(crate::openshell::native_rules_hash(policy)
                .map_err(|_| fail(400, "invalid policy: native_policy_base64 is not a SandboxPolicy"))?);
        }
        let template = pod_template(&target);
        let i = self.inner.lock();
        // A pod with `bound: false` stays unbound under the policy.
        let pods: Vec<&Pod> = i.pods.values()
            .filter(|m| m.app == app.name && m.namespace == app.namespace && m.desired != "deleted")
            .filter(|m| Entry(&pod_effective(&template, &m.launch)).native_access()).collect();
        let mut problems = Vec::new();
        for m in &pods {
            let effective = pod_effective(&template, &m.launch);
            let user = &effective["user"];
            if !crate::openshell::runs_as(&policy.native_policy_base64, user) {
                problems.push(format!("pod {} runs as {user}, which its policy's run_as_user and run_as_group must be: its disk is theirs", m.key));
            }
            if let Some(refused) = bound_launch_refused(&app.name, &effective, &m.env) {
                problems.push(format!("pod {} can't launch policy-bound: {refused}", m.key));
            }
        }
        let nodes: std::collections::BTreeSet<&str> = pods.iter().map(|m| m.node.as_str()).collect();
        for node in nodes {
            let moves = pods.iter().any(|m| m.node == node && m.disk_owner.is_some() && !bound_now(&i, m));
            problems.extend(lacks_bound(&i, node, Entry(&target), moves));
        }
        if !problems.is_empty() {
            return Err(fail(409, format!("the app's pods can't run under this policy: {}", problems.join("; "))));
        }
        Ok(target)
    }

    /// Makes `spec` app `app`'s template, the revision its pods move to at their next start.
    pub(super) fn set_pod_template(&self, mut app: WorkloadTemplate, spec: Value) -> anyhow::Result<()> {
        if app.spec.0 != spec {
            app.spec = spec.into();
            self.save("apps", &app.name, &app)?;
            self.inner.lock().apps.insert(app.name.clone(), app);
        }
        Ok(())
    }

    /// The keys of app `app`'s pods on a policy-bound revision: their disks may be the
    /// native driver's by now.
    pub(super) fn pods_bound(&self, app: &WorkloadTemplate) -> Vec<String> {
        let i = self.inner.lock();
        i.pods.values()
            .filter(|m| m.app == app.name && m.namespace == app.namespace && m.desired != "deleted")
            .filter(|m| bound_now(&i, m))
            .map(|m| m.key.clone()).collect()
    }

    /// The template of revision `name`, if it is kept.
    fn template_of(&self, name: &str) -> Option<Value> {
        self.inner.lock().revisions.get(name).map(|r| r.template.clone())
    }

    /// The node a new pod of `app` in `shape` goes to, for good: a live, ready node that runs
    /// pods and the app, is not draining and has room for its disk; of those, the one with
    /// room for the most pods of that shape running.
    fn place_pod(&self, app: &WorkloadTemplate, shape: Shape<'_>) -> anyhow::Result<String> {
        let (running, disk) = (shape.claim(true), shape.claim(false));
        let candidates: Vec<String> = self.inner.lock().workers.iter()
            .filter(|(_, w)| w.report.runs_pods() && w.report.supports_runtime(app.entry()))
            .map(|(id, _)| id.clone()).collect();
        // How many more of the shape fit: by the scarcest of what it claims.
        let room = |free: Resources| [(free.cpus, running.cpus), (free.memory, running.memory), (free.disk, running.disk)]
            .into_iter().filter(|(_, need)| *need > 0.0).map(|(have, need)| (have / need).floor()).fold(f64::INFINITY, f64::min);
        candidates.into_iter()
            .filter_map(|id| self.capacity(&id).filter(|free| free.fits(disk)).map(|free| (room(free), id)))
            .max_by(|a, b| a.0.total_cmp(&b.0).then(b.1.cmp(&a.1)))
            .map(|(_, id)| id)
            .ok_or_else(|| fail(503, format!("no ready node that runs pods has room for one of {}", running.describe())))
    }

    /// Has `node` create the app's entry, which its pods run under, unless it reports it or
    /// is creating it.
    fn ensure_pod_entry(&self, app: &WorkloadTemplate, node: &str) -> anyhow::Result<()> {
        let present = {
            let i = self.inner.lock();
            i.workers.get(node).is_some_and(|w| w.report.entry(&app.name).is_some())
                || i.commands.open().any(|c| c.worker == node && c.created().is_some_and(|e| e.name() == app.name))
        };
        if present {
            return Ok(());
        }
        let create = message::with(self.app_message(&app.namespace, &app.name), &message::create(&app.spec));
        self.command(node, NodeOperation::App, create)?;
        if !app.workers.iter().any(|w| w == node) {
            let mut app = app.clone();
            app.workers.push(node.into());
            self.save("apps", &app.name, &app)?;
            self.inner.lock().apps.insert(app.name.clone(), app);
        }
        Ok(())
    }

    fn pod(&self, app: &str, key: &str) -> anyhow::Result<Pod> {
        self.inner.lock().pods.get(&pod_id(app, key)).cloned().ok_or_else(|| fail(404, "unknown pod"))
    }

    /// Creates pod `key` of `app` with `settings`, stopped, on the node with the most room
    /// for its shape; or changes its settings, which a running pod runs with at once.
    async fn put_pod(&self, app: &WorkloadTemplate, key: &str, settings: PodSettings) -> anyhow::Result<(bool, Pod)> {
        let _ops = self.ops.lock().await;
        let app = self.pod_app(&app.namespace, &app.name).ok_or_else(|| fail(404, "unknown app"))?;
        let existing = self.inner.lock().pods.get(&pod_id(&app.name, key)).cloned();
        if existing.as_ref().is_some_and(|m| m.desired == "deleted") {
            return Err(fail(409, "the pod is being deleted"));
        }
        let created = existing.is_none();
        let mut m = match existing {
            Some(m) => m,
            None => {
                let max = app.entry().pods().map_or(0, |m| m.max()) as usize;
                if self.pod_count(&app.name) >= max {
                    return Err(fail(409, format!("{} has its most pods, {max}", app.name)));
                }
                Pod { app: app.name.clone(), key: key.into(), namespace: app.namespace.clone(), tag: app.fixed_tag().map(str::to_owned),
                    desired: "stopped".into(), created_at: now(), ..Default::default() }
            }
        };
        let reshaped = settings.shape.as_ref().is_some_and(|s| *s != m.shape);
        if let Some(shape) = settings.shape {
            m.shape = shape;
        }
        m.env = settings.env.unwrap_or(m.env);
        m.labels = settings.labels.unwrap_or(m.labels);
        if !valid_env(&m.env) || !valid_labels(&m.labels) {
            return Err(fail(400, format!("env: at most {MAX_ENV} variables, named with letters, digits and _, 64 KiB in all; \
                labels: at most {MAX_LABELS}, keys of lowercase letters, digits and ._/-")));
        }
        // A new pod's template is its app's latest; a pod's, its revision's. A running pod
        // whose revision is gone moves to the latest when that runs what it runs now.
        let template = if created { pod_template(&app.spec) } else {
            match self.template_of(&m.revision) {
                Some(t) => t,
                None if m.desired == "running" => {
                    let latest = pod_template(&app.spec);
                    if m.spec.as_deref() != Some(revision(&pod_effective(&latest, &m.launch)).as_str()) {
                        return Err(fail(409, "the pod runs a revision the app no longer keeps: start it with revision latest first"));
                    }
                    m.revision = self.pin(&app)?;
                    latest
                }
                None => pod_template(&app.spec),
            }
        };
        let was_bound = !created && bound_now(&self.inner.lock(), &m);
        let binds = settings.launch.get("bound").and_then(Value::as_bool);
        if binds == Some(true) && !Entry(&pod_template(&app.spec)).native_access() {
            return Err(fail(400, "bound: true needs an app with a policy or extensions"));
        }
        for (key, value) in settings.launch {
            if value.is_null() {
                m.launch.remove(&key);
            } else {
                m.launch.insert(key, value);
            }
        }
        if m.launch.get("bound") == Some(&Value::Bool(false)) {
            if template["runtime"]["driver"] == "openshell" {
                return Err(fail(400, "bound: false: an app on the OpenShell driver runs every pod policy-bound"));
            }
            if m.launch.contains_key("extensions") {
                return Err(fail(400, "extensions: an unbound pod's payloads would be enforced by nothing: reset them or bind it"));
            }
        }
        if !pod_extensions_allowed(&template, &m.launch) {
            return Err(fail(400, "extensions: a pod gives payloads only for the extensions its app's template names"));
        }
        let effective = pod_effective(&template, &m.launch);
        // A payload not given yet is checked when the pod starts.
        if let Some(refused) = self.issuer_refused(&m.namespace, &app.name, &effective, true) {
            return Err(fail(400, refused));
        }
        let bound = Entry(&effective).native_access();
        if m.disk_owner.is_some() && was_bound && !bound {
            return Err(fail(409, "the pod's disk is its policy-bound launch's: it can't become unbound; delete it and create it anew"));
        }
        if m.disk_owner.is_some() && !was_bound && bound {
            if let Some(problem) = lacks_bound(&self.inner.lock(), &m.node, Entry(&effective), true) {
                return Err(fail(409, format!("the pod can't become policy-bound: {problem}")));
            }
        }
        if !pod_launchable(&effective) {
            return Err(fail(400, "a pod runs an image as a numeric user other than root: give image and user, or have the app's template give them; \
                a policy-bound pod runs its image's own entrypoint and workdir"));
        }
        if let Some(refused) = bound_launch_refused(&app.name, &effective, &m.env) {
            return Err(fail(409, format!("the pod can't launch policy-bound: {refused}")));
        }
        // A pod that has started has its disk, made for its user at its home.
        if m.disk_owner.as_ref().is_some_and(|owner| *owner != disk_owner(&effective)) {
            return Err(fail(409, "the pod has its disk: its user and disk_target can't change; delete it and create it anew"));
        }
        let shape = Entry(&effective).pods().and_then(|s| s.shape(&m.shape))
            .ok_or_else(|| fail(400, format!("shape: one of the app's shapes, not {:?}", m.shape)))?;
        if created {
            m.node = self.place_pod(&app, shape)?;
        }
        if reshaped && m.desired == "running" {
            self.fleet.reserve_job(&m.namespace, m.tag.as_deref(), &m.allocation(), 0.0, shape.cpus(), false).await?;
        }
        if created {
            m.revision = self.pin(&app)?;
            self.ensure_pod_entry(&app, &m.node)?;
        }
        self.save_pod(&m)?;
        self.notify.notify_waiters();
        Ok((created, m))
    }

    /// Starts pod `key`, or restarts it with `env_once`, once its node has room for it
    /// and its namespace quota its CPUs.
    async fn start_pod(&self, app: &WorkloadTemplate, key: &str, start: StartRequest) -> anyhow::Result<Pod> {
        let _ops = self.ops.lock().await;
        let app = self.pod_app(&app.namespace, &app.name).ok_or_else(|| fail(404, "unknown app"))?;
        let mut m = self.pod(&app.name, key)?;
        if app.disabled() {
            return Err(fail(409, format!("{} is disabled: enable it to start its pods", app.name)));
        }
        if m.desired == "deleted" {
            return Err(fail(409, "the pod is being deleted"));
        }
        if !valid_env(&start.env_once) {
            return Err(fail(400, format!("env_once: at most {MAX_ENV} variables, named with letters, digits and _, 64 KiB in all")));
        }
        // A pod whose revision the app no longer keeps starts on its latest.
        let latest = match start.revision.as_deref() {
            None => self.template_of(&m.revision).is_none(),
            Some("latest") => true,
            Some(_) => return Err(fail(400, "revision: latest, or none to keep the pod's")),
        };
        if latest {
            if app.entry().pods().and_then(|s| s.shape(&m.shape)).is_none() {
                return Err(fail(409, format!("the app's latest revision has no shape {}: change the pod's shape first", m.shape)));
            }
            let effective = pod_effective(&pod_template(&app.spec), &m.launch);
            if m.disk_owner.as_ref().is_some_and(|owner| *owner != disk_owner(&effective)) {
                return Err(fail(409, "the app's latest revision gives the pod another user or disk_target than its disk's: \
                    set the pod's own user and disk_target to its disk's first"));
            }
            m.revision = self.pin(&app)?;
        }
        let template = self.template_of(&m.revision).ok_or_else(|| fail(409, "the pod's revision is gone"))?;
        if !pod_extensions_allowed(&template, &m.launch) {
            return Err(fail(409, "the pod gives payloads for extensions its revision's template does not name: \
                set its extensions anew first"));
        }
        let effective = pod_effective(&template, &m.launch);
        if let Some(refused) = self.issuer_refused(&m.namespace, &app.name, &effective, false) {
            return Err(fail(409, format!("the pod can't start: {refused}")));
        }
        if !pod_launchable(&effective) {
            return Err(fail(409, "the pod has no image or user, or is policy-bound with an entrypoint or workdir: give it an image and user, \
                or have the app's template give them"));
        }
        if let Some(refused) = bound_launch_refused(&app.name, &effective, &m.env) {
            return Err(fail(409, format!("the pod can't launch policy-bound: {refused}")));
        }
        // Fleet holds a policy-bound pod's launch to what it keeps of it, which a one-off environment is not.
        if Entry(&effective).native_access() && !start.env_once.is_empty() {
            return Err(fail(400, "env_once: a policy-bound pod starts with its own environment only"));
        }
        let shape = Entry(&effective).pods().and_then(|s| s.shape(&m.shape)).ok_or_else(|| fail(409, "the pod's shape is gone"))?;
        // A pod its node holds has its disk there already; one already up has its room.
        if !m.up() || m.state == "failed" {
            let need = shape.claim(true).less(if m.state.is_empty() { Resources::default() } else { shape.claim(false) });
            let free = self.capacity(&m.node).ok_or_else(|| fail(503, format!("node {} is offline, unready or draining", m.node)))?;
            if !free.fits(need) {
                return Err(fail(503, format!("node {} has no room for it: it needs {}, the node has {} free",
                    m.node, need.describe(), free.describe())));
            }
        }
        self.fleet.reserve_job(&m.namespace, m.tag.as_deref(), &m.allocation(), 0.0, shape.cpus(), false).await?;
        self.ensure_pod_entry(&app, &m.node)?;
        m.desired = "running".into();
        m.env_once = start.env_once;
        // Sent again even when unchanged: a failed or lost pod starts anew.
        m.sent = None;
        m.error = None;
        self.save_pod(&m)?;
        self.notify.notify_waiters();
        Ok(m)
    }

    /// Stops pod `key`: its container goes, its disk stays.
    async fn stop_pod(&self, app: &WorkloadTemplate, key: &str) -> anyhow::Result<Pod> {
        let _ops = self.ops.lock().await;
        let mut m = self.pod(&app.name, key)?;
        if m.desired == "deleted" {
            return Err(fail(409, "the pod is being deleted"));
        }
        m.desired = "stopped".into();
        m.env_once.clear();
        m.sent = None;
        self.save_pod(&m)?;
        self.notify.notify_waiters();
        Ok(m)
    }

    /// Deletes pod `key` with its disk. A running pod is stopped first.
    async fn delete_pod(&self, app: &WorkloadTemplate, key: &str) -> anyhow::Result<Pod> {
        let _ops = self.ops.lock().await;
        let mut m = self.pod(&app.name, key)?;
        if m.up() {
            return Err(fail(409, format!("pod {key} is {}: stop it first", if m.desired == "running" { "running" } else { "stopping" })));
        }
        if m.desired != "deleted" {
            m.desired = "deleted".into();
            m.sent = None;
            self.save_pod(&m)?;
            self.notify.notify_waiters();
        }
        Ok(m)
    }

    /// Sends each pod's node what the pod should be now, one command per pod at a
    /// time: once its node reports the app's entry, settled and, for a start, enabled. A pod
    /// whose app is disabled was stopped with it, so its next enable starts it again.
    pub(super) async fn advance_pods(&self) -> anyhow::Result<()> {
        let _ops = self.ops.lock().await;
        let pods: Vec<Pod> = self.inner.lock().pods.values().cloned().collect();
        for mut m in pods {
            // A pod that has answered idle as long as its app allows is stopped; a route
            // request for it wakes it again.
            let idle_stop = self.inner.lock().apps.get(&m.app).and_then(|a| a.entry().pods()?.idle_stop_s());
            if m.desired == "running" && m.state == "running"
                && m.idle_since.zip(idle_stop).is_some_and(|(since, after)| now() - since >= after as f64) {
                tracing::info!(pod = %m.id(), "stopping a pod idle for its app's idle_stop_s");
                m.desired = "stopped".into();
                m.env_once.clear();
                m.sent = None;
                self.save_pod(&m)?;
            }
            let running = m.desired == "running";
            let disabled = self.inner.lock().apps.get(&m.app).is_none_or(|a| a.disabled());
            if running && disabled {
                if m.sent.take().is_some() {
                    self.save_pod(&m)?;
                }
                continue;
            }
            let (ready, open, template) = {
                let i = self.inner.lock();
                let reported = i.workers.get(&m.node).and_then(|w| w.report.entry(&m.app)).is_some();
                let settled = i.deployments.get(&format!("{}-{}", m.node, m.app))
                    .is_some_and(|d| !d.scale.as_ref().is_some_and(ScaleStatus::pending) && !(running && d.disabled));
                let open = m.command.as_ref().and_then(|id| i.commands.get(id)).is_some_and(|c| !c.done);
                (reported && settled, open, i.revisions.get(&m.revision).map(|r| r.template.clone()))
            };
            if !ready || open {
                continue;
            }
            let settings = json!({"env": m.env, "labels": m.labels});
            // The node runs the pod's effective template, named by its own hash: a new revision
            // that changes nothing the pod runs is no new generation.
            let effective = template.as_ref().map(|t| pod_effective(t, &m.launch));
            let shape = effective.as_ref().and_then(|t| Entry(t).pods()?.shape(&m.shape).map(|s| s.0.clone()));
            // A stop or a delete needs no template: one whose revision is gone still goes.
            let spec = effective.as_ref().map(revision);
            let mut parameters = match (&effective, shape, &spec) {
                (Some(effective), Some(shape), Some(spec)) =>
                    message::set_pod(&m.app, &m.key, spec, effective, &shape, &settings, &m.desired),
                _ if !running => message::set_pod(&m.app, &m.key, m.spec.as_deref().unwrap_or(&m.revision), &Value::Null,
                    &Value::Null, &settings, &m.desired),
                _ => {
                    tracing::warn!(pod = %m.id(), "a pod's revision or shape is gone");
                    continue;
                }
            };
            let digest = revision(&parameters);
            if m.sent.as_deref() == Some(digest.as_str()) {
                continue;
            }
            if running && !m.env_once.is_empty() {
                parameters["env_once"] = json!(m.env_once);
            }
            let id = self.command(&m.node, NodeOperation::SetPod, parameters)?;
            // Only a pod's last command is kept.
            if let Some(previous) = m.command.replace(id).filter(|previous| Some(previous) != m.command.as_ref()) {
                self.forget_command(&previous)?;
            }
            (m.sent, m.error) = (Some(digest), None);
            if spec.is_some() {
                m.spec = spec;
            }
            if running && m.disk_owner.is_none() {
                m.disk_owner = effective.as_ref().map(disk_owner);
            }
            m.env_once.clear();
            self.save_pod(&m)?;
        }
        Ok(())
    }

    /// What open pod commands claim of `worker` that its report does not count yet: a start's
    /// CPUs and memory, and the disk of a pod its node does not hold yet.
    pub(super) fn pod_claims(i: &WorkloadState, worker: &str) -> Resources {
        Resources::sum(i.commands.open().filter(|c| c.worker == worker && !c.done).filter_map(|c| {
            let (app, key) = c.pod()?;
            let shape = Shape(&c.parameters["shape"]);
            let held = i.pods.get(&pod_id(app, key)).is_some_and(|m| !m.state.is_empty());
            let disk = if held { Resources::default() } else { shape.claim(false) };
            match c.desired() {
                "running" => Some(Resources::sum([shape.claim(true).less(shape.claim(false)), disk])),
                "stopped" => Some(disk),
                _ => None,
            }
        }))
    }

    /// Takes in what node `worker` says of its pods: each row it carries, and with a full
    /// listing which pods it does not hold. A pod whose command is still open is left
    /// to that command's result.
    pub(super) async fn report_pods(&self, worker: &str, report: &NodeReport) -> anyhow::Result<()> {
        let mine: Vec<Pod> = self.inner.lock().pods.values().filter(|m| m.node == worker).cloned().collect();
        for mut m in mine {
            let row = report.pods.iter().find(|r| r.app == m.app && r.key == m.key);
            let open = { let i = self.inner.lock(); m.command.as_ref().and_then(|id| i.commands.get(id)).is_some_and(|c| !c.done) };
            let before = m.clone();
            match row {
                Some(row) if row.state == "deleted" && m.desired == "deleted" => {
                    self.release_pod(&m).await?;
                    self.forget_pod(&m)?;
                    continue;
                }
                Some(row) if row.updated_at >= m.updated_at => take_row(&mut m, row),
                Some(_) => {}
                None if report.pods_full == Some(true) && !open && m.sent.is_some() => {
                    if m.desired == "deleted" {
                        self.release_pod(&m).await?;
                        self.forget_pod(&m)?;
                        continue;
                    }
                    if !m.state.is_empty() {
                        m.state = "failed".into();
                        m.error = Some(format!("node {worker} no longer holds it; start it to create it anew"));
                        m.sent = None;
                    }
                }
                None => {}
            }
            if m != before {
                self.save_pod(&m)?;
            }
        }
        Ok(())
    }

    /// Takes in a pod command's result; true when its pod is gone, and the command
    /// with it. A start's `env_once` is not kept: the node keeps only its names.
    pub(super) async fn pod_result(&self, c: &mut CommandRecord) -> anyhow::Result<bool> {
        if let Some(parameters) = c.parameters.as_object_mut() {
            parameters.remove("env_once");
        }
        let Some((app, key)) = c.pod() else { return Ok(false) };
        let Some(mut m) = self.inner.lock().pods.get(&pod_id(app, key)).cloned()
            .filter(|m| m.command.as_deref() == Some(c.id.as_str())) else {
            return Ok(false);
        };
        if let Some(error) = &c.error {
            m.error = Some(error.clone());
            if c.desired() == "running" {
                m.state = "failed".into();
                self.release_pod(&m).await?;
            }
        } else if c.result["deleted"] == true {
            self.release_pod(&m).await?;
            self.forget_pod(&m)?;
            return Ok(true);
        } else {
            m.state = c.result["state"].as_str().unwrap_or(&m.state).to_owned();
            m.generation = c.result["generation"].as_u64().unwrap_or(m.generation);
            m.error = None;
            if c.desired() == "stopped" {
                self.release_pod(&m).await?;
            }
        }
        self.save_pod(&m)?;
        Ok(false)
    }

    /// Marks the pods of app `app` on `worker`, whose entry its node could not create:
    /// they say why they wait.
    pub(super) fn pod_entry_failed(&self, worker: &str, app: &str, error: &str) -> anyhow::Result<()> {
        let waiting: Vec<Pod> = self.inner.lock().pods.values().filter(|m| m.node == worker && m.app == app).cloned().collect();
        for mut m in waiting {
            m.error = Some(format!("node {worker} could not create the app's entry: {error}; start the pod to try again"));
            self.save_pod(&m)?;
        }
        Ok(())
    }

    async fn release_pod(&self, m: &Pod) -> anyhow::Result<()> {
        self.fleet.release_job(&m.namespace, &m.allocation()).await
    }

    /// Pod `m` as its client sees it: with its runtime instance once that is reachable, a
    /// policy-bound pod's once its launch's policy route is ready too.
    fn pod_value(&self, m: &Pod, latest: &str, i: &WorkloadState) -> Value {
        let native = i.revisions.get(&m.revision).is_some_and(|r| Entry(&pod_effective(&r.template, &m.launch)).native_access());
        let mut value = m.value(latest, m.instance(i, |r| !native || self.native_route_ready(i, r)));
        // Whether its revision is policy-bound: a pod moves to its app's policy at its next start.
        value["bound"] = json!(native);
        value
    }

    /// `/apps/{app}/pods[/{key}[/start|/stop|/wake]]` of app `app`, an app with pods.
    pub(super) async fn pod_request(&self, app: &WorkloadTemplate, path: &[&str], q: &BTreeMap<String, String>,
        method: &Method, request: Request,
    ) -> anyhow::Result<Response> {
        if app.entry().pods().is_none() {
            return Err(fail(404, format!("{} runs replicas, not pods", app.name)));
        }
        let latest = revision(&pod_template(&app.spec));
        let key = path.first().copied();
        if let Some(key) = key.filter(|k| !valid_pod_key(k)) {
            return Err(fail(400, format!("invalid pod key {key:?}: lowercase letters, digits and -, at most 63")));
        }
        let body = |limit| async move { to_bytes(request.into_body(), limit).await.map_err(anyhow::Error::from) };
        let view = |m: &Pod| Json(self.pod_value(m, &latest, &self.inner.lock())).into_response();
        match (method, key, path.get(1).copied()) {
            (&Method::GET, None, None) => {
                let label = q.get("label").map(|l| l.split_once('=').unwrap_or((l, "")));
                let i = self.inner.lock();
                let pods: Vec<Value> = i.pods.values()
                    .filter(|m| m.app == app.name && label.is_none_or(|(k, v)| m.labels.get(k).is_some_and(|l| l == v)))
                    .map(|m| self.pod_value(m, &latest, &i)).collect();
                Ok(Json(pods).into_response())
            }
            (&Method::GET, Some(key), None) => Ok(view(&self.pod(&app.name, key)?)),
            (&Method::PUT, Some(key), None) => {
                let settings = PodSettings::parse(&body(1 << 20).await?)?;
                let (created, m) = self.put_pod(app, key, settings).await?;
                Ok((if created { StatusCode::CREATED } else { StatusCode::OK }, view(&m)).into_response())
            }
            (&Method::POST, Some(key), Some("start")) => {
                let bytes = body(1 << 20).await?;
                let start: StartRequest = if bytes.is_empty() { StartRequest::default() } else {
                    serde_json::from_slice(&bytes).map_err(|e| fail(400, format!("invalid start: {e}")))?
                };
                Ok((StatusCode::ACCEPTED, view(&self.start_pod(app, key, start).await?)).into_response())
            }
            (&Method::POST, Some(key), Some("stop")) => Ok((StatusCode::ACCEPTED, view(&self.stop_pod(app, key).await?)).into_response()),
            // A route requested for a stopped pod: start it as it is; a running one stays as it is.
            (&Method::POST, Some(key), Some("wake")) => {
                let m = self.pod(&app.name, key)?;
                let m = if m.desired == "running" { m } else { self.start_pod(app, key, StartRequest::default()).await? };
                Ok((StatusCode::ACCEPTED, view(&m)).into_response())
            }
            (&Method::DELETE, Some(key), None) => Ok((StatusCode::ACCEPTED, view(&self.delete_pod(app, key).await?)).into_response()),
            // Its node log, read on its node: the pod is `ENTRY@KEY` there.
            (&Method::GET, Some(key), Some("logs")) => {
                let m = self.pod(&app.name, key)?;
                let chunk = self.read_log(&m.node, &format!("{}@{key}", app.entry().name()), q).await?;
                let done = !m.up() && chunk.data.is_empty();
                Ok(log_reply(chunk, done))
            }
            _ => Err(fail(405, "pods: GET or a key's GET, PUT, DELETE, GET logs, POST start, POST stop or POST wake")),
        }
    }
}

/// A pod as a report row says it is.
fn take_row(m: &mut Pod, row: &PodReport) {
    m.state = row.state.clone();
    m.generation = row.generation;
    m.error = row.error.clone().or_else(|| m.error.take().filter(|_| row.state == "failed"));
    m.exit = row.exit.as_ref().map(|e| json!({"code": e.code, "oom_killed": e.oom_killed, "finished_at": e.finished_at}));
    m.env_once_keys = row.env_once_keys.clone();
    m.idle_since = row.idle_since;
    m.updated_at = row.updated_at;
}
