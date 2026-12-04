//! Members of member-mode apps. A member is a keyed workload of its app with its own
//! environment, labels, shape and disk, started and stopped on its own. The
//! scheduler places it once, on the node its disk then stays on, keeps what it should be, and
//! sends that node one SET_MEMBER command whenever that changes; the node reports how it is.
use super::*;
use fleet_proto::model::v1::MemberReport;
use fleet_proto::workload::{member_template, revision, valid_member_key, Resources, Shape};
use serde::Deserialize;

/// The most environment variables and labels a member has.
const MAX_ENV: usize = 256;
const MAX_LABELS: usize = 64;

/// A member's record: what it should be, and what its node last said of it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub(super) struct Member {
    pub app: String,
    pub key: String,
    pub namespace: String,
    pub tag: Option<String>,
    /// The node it was placed on when it was created: its disk is there.
    pub node: String,
    pub shape: String,
    pub env: BTreeMap<String, String>,
    pub labels: BTreeMap<String, String>,
    /// The revision of its app's template it runs; a start with `revision: latest` moves it on.
    pub revision: String,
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
    /// When its node last changed it.
    pub updated_at: f64,
    pub created_at: f64,
}

/// A revision of a member-mode app's template: its app, and when a member last moved to it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub(super) struct Revision {
    pub app: String,
    pub pinned_at: f64,
    pub template: Value,
}

/// How many revisions an app keeps: the newest, by when a member last moved to each.
pub(super) const KEPT_REVISIONS: usize = 2;

/// A member's record id, unique as app names are.
pub(super) fn member_id(app: &str, key: &str) -> String {
    format!("{app}.{key}")
}

impl Member {
    fn id(&self) -> String {
        member_id(&self.app, &self.key)
    }
    /// Its share of its namespace's quota while it is to run.
    fn allocation(&self) -> String {
        format!("member:{}", self.id())
    }
    /// Whether its container may be up: it is to run, or its node has not stopped it yet.
    fn up(&self) -> bool {
        self.desired == "running" || matches!(self.state.as_str(), "starting" | "running" | "stopping")
    }
    fn value(&self, latest: &str) -> Value {
        json!({"app": self.app, "key": self.key, "namespace": self.namespace, "tag": self.tag, "node": self.node,
            "shape": self.shape, "env": self.env.keys().collect::<Vec<_>>(), "labels": self.labels,
            "revision": self.revision,
            "latest": self.revision == latest, "desired": self.desired,
            "state": if self.state.is_empty() { "pending" } else { &self.state },
            "generation": self.generation, "error": self.error, "exit": self.exit, "env_once_keys": self.env_once_keys,
            "updated_at": (self.updated_at > 0.0).then_some(self.updated_at), "created_at": self.created_at})
    }
}

/// A member's settings, as `PUT /apps/{app}/members/{key}` gives them. A new member needs
/// its shape; a change keeps what it does not give.
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct MemberSettings {
    shape: Option<String>,
    env: Option<BTreeMap<String, String>>,
    labels: Option<BTreeMap<String, String>>,
}

/// `POST /apps/{app}/members/{key}/start`: environment for this start only, and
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
    /// App `app` of `namespace` when it runs members.
    pub(super) fn member_app(&self, namespace: &str, app: &str) -> Option<WorkloadTemplate> {
        self.inner.lock().apps.get(app)
            .filter(|a| a.persistent && !a.removed && a.namespace == namespace && a.entry().members().is_some())
            .cloned()
    }

    /// The members of app `app`, how many.
    pub(super) fn member_count(&self, app: &str) -> usize {
        self.inner.lock().members.values().filter(|m| m.app == app).count()
    }

    fn save_member(&self, m: &Member) -> anyhow::Result<()> {
        self.save("members", &m.id(), m)?;
        self.inner.lock().members.insert(m.id(), m.clone());
        Ok(())
    }

    /// Forgets a deleted member and its last command.
    fn forget_member(&self, m: &Member) -> anyhow::Result<()> {
        self.inner.lock().members.remove(&m.id());
        gone(fs::remove_file(self.dir.join("members").join(format!("{}.json", m.id()))))?;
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
        let template = member_template(&app.spec);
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

    /// Drops app `app`'s revisions but the newest `kept`, whichever members run them.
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

    /// The template of revision `name`, if it is kept.
    fn template_of(&self, name: &str) -> Option<Value> {
        self.inner.lock().revisions.get(name).map(|r| r.template.clone())
    }

    /// The node a new member of `app` in `shape` goes to, for good: a live, ready node that runs
    /// members and the app, is not draining and has room for its disk; of those, the one with
    /// room for the most members of that shape running.
    fn place_member(&self, app: &WorkloadTemplate, shape: Shape<'_>) -> anyhow::Result<String> {
        let (running, disk) = (shape.claim(true), shape.claim(false));
        let candidates: Vec<String> = self.inner.lock().workers.iter()
            .filter(|(_, w)| w.report.runs_members() && w.report.supports_runtime(app.entry()))
            .map(|(id, _)| id.clone()).collect();
        // How many more of the shape fit: by the scarcest of what it claims.
        let room = |free: Resources| [(free.cpus, running.cpus), (free.memory, running.memory), (free.disk, running.disk)]
            .into_iter().filter(|(_, need)| *need > 0.0).map(|(have, need)| (have / need).floor()).fold(f64::INFINITY, f64::min);
        candidates.into_iter()
            .filter_map(|id| self.capacity(&id).filter(|free| free.fits(disk)).map(|free| (room(free), id)))
            .max_by(|a, b| a.0.total_cmp(&b.0).then(b.1.cmp(&a.1)))
            .map(|(_, id)| id)
            .ok_or_else(|| fail(503, format!("no ready node that runs members has room for one of {}", running.describe())))
    }

    /// Has `node` create the app's entry, which its members run under, unless it reports it or
    /// is creating it.
    fn ensure_member_entry(&self, app: &WorkloadTemplate, node: &str) -> anyhow::Result<()> {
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

    fn member(&self, app: &str, key: &str) -> anyhow::Result<Member> {
        self.inner.lock().members.get(&member_id(app, key)).cloned().ok_or_else(|| fail(404, "unknown member"))
    }

    /// Creates member `key` of `app` with `settings`, stopped, on the node with the most room
    /// for its shape; or changes its settings, which a running member runs with at once.
    async fn put_member(&self, app: &WorkloadTemplate, key: &str, settings: MemberSettings) -> anyhow::Result<(bool, Member)> {
        let _ops = self.ops.lock().await;
        let app = self.member_app(&app.namespace, &app.name).ok_or_else(|| fail(404, "unknown app"))?;
        let existing = self.inner.lock().members.get(&member_id(&app.name, key)).cloned();
        if existing.as_ref().is_some_and(|m| m.desired == "deleted") {
            return Err(fail(409, "the member is being deleted"));
        }
        let created = existing.is_none();
        let mut m = match existing {
            Some(m) => m,
            None => {
                let max = app.entry().members().map_or(0, |m| m.max()) as usize;
                if self.member_count(&app.name) >= max {
                    return Err(fail(409, format!("{} has its most members, {max}", app.name)));
                }
                Member { app: app.name.clone(), key: key.into(), namespace: app.namespace.clone(), tag: app.fixed_tag().map(str::to_owned),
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
        // A new member's shape is its app's latest template's; a member's, its revision's.
        let template = if created { member_template(&app.spec) } else {
            match self.template_of(&m.revision) {
                Some(t) => t,
                None if m.desired == "running" => return Err(fail(409,
                    "the member runs a revision the app no longer keeps: start it with revision latest first")),
                None => member_template(&app.spec),
            }
        };
        let shape = Entry(&template).members().and_then(|s| s.shape(&m.shape))
            .ok_or_else(|| fail(400, format!("shape: one of the app's shapes, not {:?}", m.shape)))?;
        if created {
            m.node = self.place_member(&app, shape)?;
        }
        if reshaped && m.desired == "running" {
            self.fleet.reserve_job(&m.namespace, m.tag.as_deref(), &m.allocation(), 0.0, shape.cpus(), false).await?;
        }
        if created {
            m.revision = self.pin(&app)?;
            self.ensure_member_entry(&app, &m.node)?;
        }
        self.save_member(&m)?;
        self.notify.notify_waiters();
        Ok((created, m))
    }

    /// Starts member `key`, or restarts it with `env_once`, once its node has room for it
    /// and its namespace quota its CPUs.
    async fn start_member(&self, app: &WorkloadTemplate, key: &str, start: StartRequest) -> anyhow::Result<Member> {
        let _ops = self.ops.lock().await;
        let app = self.member_app(&app.namespace, &app.name).ok_or_else(|| fail(404, "unknown app"))?;
        let mut m = self.member(&app.name, key)?;
        if app.disabled() {
            return Err(fail(409, format!("{} is disabled: enable it to start its members", app.name)));
        }
        if m.desired == "deleted" {
            return Err(fail(409, "the member is being deleted"));
        }
        if !valid_env(&start.env_once) {
            return Err(fail(400, format!("env_once: at most {MAX_ENV} variables, named with letters, digits and _, 64 KiB in all")));
        }
        // A member whose revision the app no longer keeps starts on its latest.
        let latest = match start.revision.as_deref() {
            None => self.template_of(&m.revision).is_none(),
            Some("latest") => true,
            Some(_) => return Err(fail(400, "revision: latest, or none to keep the member's")),
        };
        if latest {
            if app.entry().members().and_then(|s| s.shape(&m.shape)).is_none() {
                return Err(fail(409, format!("the app's latest revision has no shape {}: change the member's shape first", m.shape)));
            }
            m.revision = self.pin(&app)?;
        }
        let template = self.template_of(&m.revision).ok_or_else(|| fail(409, "the member's revision is gone"))?;
        let shape = Entry(&template).members().and_then(|s| s.shape(&m.shape)).ok_or_else(|| fail(409, "the member's shape is gone"))?;
        // A member its node holds has its disk there already; one already up has its room.
        if !m.up() || m.state == "failed" {
            let need = shape.claim(true).less(if m.state.is_empty() { Resources::default() } else { shape.claim(false) });
            let free = self.capacity(&m.node).ok_or_else(|| fail(503, format!("node {} is offline, unready or draining", m.node)))?;
            if !free.fits(need) {
                return Err(fail(503, format!("node {} has no room for it: it needs {}, the node has {} free",
                    m.node, need.describe(), free.describe())));
            }
        }
        self.fleet.reserve_job(&m.namespace, m.tag.as_deref(), &m.allocation(), 0.0, shape.cpus(), false).await?;
        self.ensure_member_entry(&app, &m.node)?;
        m.desired = "running".into();
        m.env_once = start.env_once;
        // Sent again even when unchanged: a failed or lost member starts anew.
        m.sent = None;
        m.error = None;
        self.save_member(&m)?;
        self.notify.notify_waiters();
        Ok(m)
    }

    /// Stops member `key`: its container goes, its disk stays.
    async fn stop_member(&self, app: &WorkloadTemplate, key: &str) -> anyhow::Result<Member> {
        let _ops = self.ops.lock().await;
        let mut m = self.member(&app.name, key)?;
        if m.desired == "deleted" {
            return Err(fail(409, "the member is being deleted"));
        }
        m.desired = "stopped".into();
        m.env_once.clear();
        m.sent = None;
        self.save_member(&m)?;
        self.notify.notify_waiters();
        Ok(m)
    }

    /// Deletes member `key` with its disk. A running member is stopped first.
    async fn delete_member(&self, app: &WorkloadTemplate, key: &str) -> anyhow::Result<Member> {
        let _ops = self.ops.lock().await;
        let mut m = self.member(&app.name, key)?;
        if m.up() {
            return Err(fail(409, format!("member {key} is {}: stop it first", if m.desired == "running" { "running" } else { "stopping" })));
        }
        if m.desired != "deleted" {
            m.desired = "deleted".into();
            m.sent = None;
            self.save_member(&m)?;
            self.notify.notify_waiters();
        }
        Ok(m)
    }

    /// Sends each member's node what the member should be now, one command per member at a
    /// time: once its node reports the app's entry, settled and, for a start, enabled. A member
    /// whose app is disabled was stopped with it, so its next enable starts it again.
    pub(super) async fn advance_members(&self) -> anyhow::Result<()> {
        let _ops = self.ops.lock().await;
        let members: Vec<Member> = self.inner.lock().members.values().cloned().collect();
        for mut m in members {
            let running = m.desired == "running";
            let disabled = self.inner.lock().apps.get(&m.app).is_none_or(|a| a.disabled());
            if running && disabled {
                if m.sent.take().is_some() {
                    self.save_member(&m)?;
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
            let shape = template.as_ref().and_then(|t| Entry(t).members()?.shape(&m.shape).map(|s| s.0.clone()));
            // A stop or a delete needs no template: one whose revision is gone still goes.
            let mut parameters = match (&template, shape) {
                (Some(template), Some(shape)) =>
                    message::set_member(&m.app, &m.key, &m.revision, template, &shape, &settings, &m.desired),
                _ if !running => message::set_member(&m.app, &m.key, &m.revision, &Value::Null, &Value::Null, &settings, &m.desired),
                _ => {
                    tracing::warn!(member = %m.id(), "a member's revision or shape is gone");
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
            let id = self.command(&m.node, NodeOperation::SetMember, parameters)?;
            // Only a member's last command is kept.
            if let Some(previous) = m.command.replace(id).filter(|previous| Some(previous) != m.command.as_ref()) {
                self.forget_command(&previous)?;
            }
            (m.sent, m.error) = (Some(digest), None);
            m.env_once.clear();
            self.save_member(&m)?;
        }
        Ok(())
    }

    /// What open member commands claim of `worker` that its report does not count yet: a start's
    /// CPUs and memory, and the disk of a member its node does not hold yet.
    pub(super) fn member_claims(i: &WorkloadState, worker: &str) -> Resources {
        Resources::sum(i.commands.open().filter(|c| c.worker == worker && !c.done).filter_map(|c| {
            let (app, key) = c.member()?;
            let shape = Shape(&c.parameters["shape"]);
            let held = i.members.get(&member_id(app, key)).is_some_and(|m| !m.state.is_empty());
            let disk = if held { Resources::default() } else { shape.claim(false) };
            match c.desired() {
                "running" => Some(Resources::sum([shape.claim(true).less(shape.claim(false)), disk])),
                "stopped" => Some(disk),
                _ => None,
            }
        }))
    }

    /// Takes in what node `worker` says of its members: each row it carries, and with a full
    /// listing which members it does not hold. A member whose command is still open is left
    /// to that command's result.
    pub(super) async fn report_members(&self, worker: &str, report: &NodeReport) -> anyhow::Result<()> {
        let mine: Vec<Member> = self.inner.lock().members.values().filter(|m| m.node == worker).cloned().collect();
        for mut m in mine {
            let row = report.members.iter().find(|r| r.app == m.app && r.key == m.key);
            let open = { let i = self.inner.lock(); m.command.as_ref().and_then(|id| i.commands.get(id)).is_some_and(|c| !c.done) };
            let before = m.clone();
            match row {
                Some(row) if row.state == "deleted" && m.desired == "deleted" => {
                    self.release_member(&m).await?;
                    self.forget_member(&m)?;
                    continue;
                }
                Some(row) if row.updated_at >= m.updated_at => take_row(&mut m, row),
                Some(_) => {}
                None if report.members_full == Some(true) && !open && m.sent.is_some() => {
                    if m.desired == "deleted" {
                        self.release_member(&m).await?;
                        self.forget_member(&m)?;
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
                self.save_member(&m)?;
            }
        }
        Ok(())
    }

    /// Takes in a member command's result; true when its member is gone, and the command
    /// with it. A start's `env_once` is not kept: the node keeps only its names.
    pub(super) async fn member_result(&self, c: &mut CommandRecord) -> anyhow::Result<bool> {
        if let Some(parameters) = c.parameters.as_object_mut() {
            parameters.remove("env_once");
        }
        let Some((app, key)) = c.member() else { return Ok(false) };
        let Some(mut m) = self.inner.lock().members.get(&member_id(app, key)).cloned()
            .filter(|m| m.command.as_deref() == Some(c.id.as_str())) else {
            return Ok(false);
        };
        if let Some(error) = &c.error {
            m.error = Some(error.clone());
            if c.desired() == "running" {
                m.state = "failed".into();
                self.release_member(&m).await?;
            }
        } else if c.result["deleted"] == true {
            self.release_member(&m).await?;
            self.forget_member(&m)?;
            return Ok(true);
        } else {
            m.state = c.result["state"].as_str().unwrap_or(&m.state).to_owned();
            m.generation = c.result["generation"].as_u64().unwrap_or(m.generation);
            m.error = None;
            if c.desired() == "stopped" {
                self.release_member(&m).await?;
            }
        }
        self.save_member(&m)?;
        Ok(false)
    }

    /// Marks the members of app `app` on `worker`, whose entry its node could not create:
    /// they say why they wait.
    pub(super) fn member_entry_failed(&self, worker: &str, app: &str, error: &str) -> anyhow::Result<()> {
        let waiting: Vec<Member> = self.inner.lock().members.values().filter(|m| m.node == worker && m.app == app).cloned().collect();
        for mut m in waiting {
            m.error = Some(format!("node {worker} could not create the app's entry: {error}; start the member to try again"));
            self.save_member(&m)?;
        }
        Ok(())
    }

    async fn release_member(&self, m: &Member) -> anyhow::Result<()> {
        self.fleet.release_job(&m.namespace, &m.allocation()).await
    }

    /// `/apps/{app}/members[/{key}[/start|/stop]]` of member-mode app `app`.
    pub(super) async fn member_request(&self, app: &WorkloadTemplate, path: &[&str], q: &BTreeMap<String, String>,
        method: &Method, request: Request,
    ) -> anyhow::Result<Response> {
        if app.entry().members().is_none() {
            return Err(fail(404, format!("{} runs replicas, not members", app.name)));
        }
        let latest = revision(&member_template(&app.spec));
        let key = path.first().copied();
        if let Some(key) = key.filter(|k| !valid_member_key(k)) {
            return Err(fail(400, format!("invalid member key {key:?}: lowercase letters, digits and -, at most 63")));
        }
        let body = |limit| async move { to_bytes(request.into_body(), limit).await.map_err(anyhow::Error::from) };
        let view = |m: &Member| Json(m.value(&latest)).into_response();
        match (method, key, path.get(1).copied()) {
            (&Method::GET, None, None) => {
                let label = q.get("label").map(|l| l.split_once('=').unwrap_or((l, "")));
                let i = self.inner.lock();
                let members: Vec<Value> = i.members.values()
                    .filter(|m| m.app == app.name && label.is_none_or(|(k, v)| m.labels.get(k).is_some_and(|l| l == v)))
                    .map(|m| m.value(&latest)).collect();
                Ok(Json(members).into_response())
            }
            (&Method::GET, Some(key), None) => Ok(view(&self.member(&app.name, key)?)),
            (&Method::PUT, Some(key), None) => {
                let settings: MemberSettings = serde_json::from_slice(&body(1 << 20).await?)
                    .map_err(|e| fail(400, format!("invalid member: {e}")))?;
                let (created, m) = self.put_member(app, key, settings).await?;
                Ok((if created { StatusCode::CREATED } else { StatusCode::OK }, view(&m)).into_response())
            }
            (&Method::POST, Some(key), Some("start")) => {
                let bytes = body(1 << 20).await?;
                let start: StartRequest = if bytes.is_empty() { StartRequest::default() } else {
                    serde_json::from_slice(&bytes).map_err(|e| fail(400, format!("invalid start: {e}")))?
                };
                Ok((StatusCode::ACCEPTED, view(&self.start_member(app, key, start).await?)).into_response())
            }
            (&Method::POST, Some(key), Some("stop")) => Ok((StatusCode::ACCEPTED, view(&self.stop_member(app, key).await?)).into_response()),
            (&Method::DELETE, Some(key), None) => Ok((StatusCode::ACCEPTED, view(&self.delete_member(app, key).await?)).into_response()),
            _ => Err(fail(405, "members: GET or a key's GET, PUT, DELETE, POST start or POST stop")),
        }
    }
}

/// A member as a report row says it is.
fn take_row(m: &mut Member, row: &MemberReport) {
    m.state = row.state.clone();
    m.generation = row.generation;
    m.error = row.error.clone().or_else(|| m.error.take().filter(|_| row.state == "failed"));
    m.exit = row.exit.as_ref().map(|e| json!({"code": e.code, "oom_killed": e.oom_killed, "finished_at": e.finished_at}));
    m.env_once_keys = row.env_once_keys.clone();
    m.updated_at = row.updated_at;
}
