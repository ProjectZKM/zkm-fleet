//! The JSON shapes the scheduler and the nodes exchange about workloads. Records keep them as
//! JSON, as a node configured or reported them, so keys the scheduler does not know pass
//! through untouched; these views read and write the keys it does know, each in one place.
use crate::fleet::v1::NodeOperation;
use crate::model::v1::{AppDeployment, CommandRecord, Job, JobReport, NodeReport, ScaleRequest, ScaleStatus, WorkloadTemplate};
use serde_json::{json, Value};

fn text<'a>(v: &'a Value, key: &str) -> &'a str {
    v[key].as_str().unwrap_or("")
}

const GIB: f64 = (1u64 << 30) as f64;
const MIB: f64 = (1u64 << 20) as f64;

/// What a node has, or what a workload claims of it: GPUs, CPUs, and memory and disk in
/// bytes. A node that reports no memory or disk has unlimited room in them, so nothing is
/// checked against it there.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Resources {
    pub gpus: f64,
    pub cpus: f64,
    pub memory: f64,
    pub disk: f64,
}

impl Resources {
    /// Whether `need` fits in this room.
    pub fn fits(self, need: Resources) -> bool {
        let fits = |have: f64, want: f64| want <= have + 1e-6;
        fits(self.gpus, need.gpus) && fits(self.cpus, need.cpus) && fits(self.memory, need.memory) && fits(self.disk, need.disk)
    }
    /// This room less `claim`, none of it below zero.
    pub fn less(self, claim: Resources) -> Resources {
        let less = |a: f64, b: f64| (a - b).max(0.0);
        Resources { gpus: less(self.gpus, claim.gpus), cpus: less(self.cpus, claim.cpus),
            memory: less(self.memory, claim.memory), disk: less(self.disk, claim.disk) }
    }
    /// The sum of the claims.
    pub fn sum(claims: impl IntoIterator<Item = Resources>) -> Resources {
        claims.into_iter().fold(Resources::default(), |a, b| Resources { gpus: a.gpus + b.gpus, cpus: a.cpus + b.cpus,
            memory: a.memory + b.memory, disk: a.disk + b.disk })
    }
    /// How it reads in a message: GPUs, CPUs, and memory and disk in GiB where there are any
    /// and they are limited.
    pub fn describe(self) -> String {
        let mut parts = vec![format!("{} GPUs", self.gpus), format!("{} CPUs", self.cpus)];
        for (name, bytes) in [("memory", self.memory), ("disk", self.disk)] {
            if bytes.is_finite() && bytes > 0.0 {
                parts.push(format!("{:.2} GiB {name}", bytes / GIB));
            }
        }
        let last = parts.pop().unwrap_or_default();
        format!("{} and {last}", parts.join(", "))
    }
}

/// A pod disk's bytes per file slot (ext4 inode) unless its shape sets another.
pub const DEFAULT_BYTES_PER_INODE: u64 = 8192;

/// The image a pod's disk of `disk_gb` usable GiB, with a file slot per `bytes_per_inode`,
/// takes: its filesystem's overhead (a 256-byte inode per slot, and the journal) and slack
/// included. The node's ledger counts the same.
pub fn disk_image_bytes(disk_gb: f64, bytes_per_inode: u64) -> u64 {
    let overhead = 1.0 + 256.0 / bytes_per_inode as f64 + 0.0175;
    (disk_gb * GIB * overhead / MIB).ceil() as u64 * (1 << 20) + (64 << 20)
}

/// A node's `apps.yaml` entry for one app, as a deployment, an app's template, a change's
/// target or a start carries it. In a node's report it also says how the app runs there.
#[derive(Clone, Copy, Debug)]
pub struct Entry<'a>(pub &'a Value);

impl<'a> Entry<'a> {
    /// What a scale changes: the GPUs and CPUs of each replica, how many replicas run, and the
    /// hard limits of a shim replica's container.
    pub const RESOURCES: [&'static str; 5] = ["gpus", "cpus", "replicas", "cpu_limit", "memory_limit_gb"];
    /// The hard limits among them: an entry without one has none, so its container has no
    /// such limit on the Docker driver.
    pub const LIMITS: [&'static str; 2] = ["cpu_limit", "memory_limit_gb"];
    /// The node's own configuration of an entry: the app it runs, its program, its machine
    /// and its storage. No change the scheduler sends replaces them.
    pub const NODE_OWNED: [&'static str; 5] = ["app", "elf_id", "machine", "proof_storage_root", "reports"];
    /// What a report says about an entry beside its configuration, and the namespace reference
    /// the scheduler keeps from it.
    pub const REPORTED: [&'static str; 4] = ["ready", "logs", "cleaned", "namespace_ref"];

    pub fn native_access(self) -> bool {
        // Retired bindings retain native cleanup routing; supports_runtime rejects relaunch.
        !self.0["mandates"].is_null() || self.0["extensions"].as_object().is_some_and(|v| !v.is_empty())
            || self.0["access_policy_sha256"].is_string() || self.0["runtime"]["driver"] == "openshell"
    }

    /// What a node must report to run the entry. A record without a selection needs nothing.
    pub fn runtime_capability(self) -> Option<&'static str> {
        if self.native_access() {
            if self.0["service_protocol"] == "tcp" {
                return Some("shim-openshell-tcp-services-v1");
            }
            return Some(if self.0["services"].as_array().is_some_and(|s| !s.is_empty()) { "shim-openshell-services-v1" } else { "shim-openshell-provisioning-v1" });
        }
        if self.is_prover() && self.0["runtime"] == json!({"executor":"shim", "driver":"docker"}) {
            return Some("shim-prover-v1");
        }
        match self.0.get("runtime") {
            None => None,
            Some(v) if v == &json!({"executor":"shim", "driver":"tee"}) => Some("shim-tee-v1"),
            Some(v) if v == &json!({"executor":"shim", "driver":"tee-simulation"}) => Some("shim-tee-simulation-v1"),
            Some(v) if v == &json!({"executor":"shim", "driver":"docker"}) => Some(
                if self.0["service_protocol"] == "tcp" { "shim-tcp-v1" }
                else if self.0["ingress"].as_object().is_some_and(|i| i.values().any(|v|v["single_use"]==true)) { "shim-single-use-ingress-v1" }
                else if self.0["ingress"].as_object().is_some_and(|i| !i.is_empty()) || self.0["services"].as_array().is_some_and(|s| s.iter().any(|v| v == "control")) { "shim-management-v1" }
                else if self.0["port_base"].as_u64() == Some(0) { "shim-automatic-port-v1" }
                else if self.0["services"].as_array().is_some_and(|s| !s.is_empty()) { "shim-network-v1" }
                else if self.0.get("container_port").is_some_and(|v| !v.is_null()) || self.0.get("entrypoint").is_some_and(|v| !v.is_null()) { "shim-runtime-v2" }
                else { "shim-docker-v1" }),
            Some(_) => Some("unsupported-runtime"),
        }
    }

    /// The entry's own name, unique on its node.
    pub fn name(self) -> &'a str {
        text(self.0, "name")
    }
    /// The app the entry runs.
    pub fn app(self) -> &'a str {
        text(self.0, "app")
    }
    /// The namespace's id once the scheduler has resolved it.
    pub fn namespace(self) -> &'a str {
        text(self.0, "namespace")
    }
    /// How the node's configuration names the namespace, by id or by name.
    pub fn namespace_reference(self) -> Option<&'a str> {
        self.0["namespace_ref"].as_str().or_else(|| self.0["namespace"].as_str())
    }
    pub fn tag(self) -> Option<&'a str> {
        self.0["tag"].as_str()
    }
    /// `app` for a container, `ziren-gpu` or `ziren-cpu` for a prover.
    pub fn kind(self) -> &'a str {
        text(self.0, "kind")
    }
    pub fn image(self) -> &'a str {
        text(self.0, "image")
    }
    /// The machine the node's configuration anchors the entry to.
    pub fn machine(self) -> &'a str {
        text(self.0, "machine")
    }
    pub fn priority(self) -> i64 {
        self.0["priority"].as_i64().unwrap_or(0)
    }
    pub fn disabled(self) -> bool {
        self.0["disabled"].as_bool() == Some(true)
    }
    /// In a report: every replica runs and is healthy.
    pub fn ready(self) -> bool {
        self.0["ready"].as_bool() == Some(true)
    }
    /// In a report: every replica has been started, ready or not.
    pub fn started(self) -> bool {
        self.0["started"].as_bool() == Some(true)
    }
    /// In a report: nothing of the app is left running on the node.
    pub fn cleaned(self) -> bool {
        self.0["cleaned"].as_bool() == Some(true)
    }
    /// A permanent launch refusal the node reports for this entry: the shim rejected the
    /// launch as a bad request (an invalid contract), so retrying it cannot help.
    pub fn launch_error(self) -> Option<&'a str> {
        self.0["error"].as_str().filter(|s| !s.is_empty())
    }
    /// A native replica's durable named volumes, each `{name, target, read_only?}`.
    pub fn durable_mounts(self) -> &'a [Value] {
        self.0["mounts"].as_array().map(Vec::as_slice).unwrap_or_default()
    }
    /// The GPUs of each replica, when the entry gives them.
    pub fn gpus(self) -> Option<f64> {
        self.0["gpus"].as_f64()
    }
    /// The GPUs of each replica: one where the entry gives none, none for a CPU prover.
    pub fn gpus_or_default(self) -> f64 {
        self.gpus().unwrap_or(if self.kind() == "ziren-cpu" { 0.0 } else { 1.0 })
    }
    /// The CPUs of each replica, one where the entry gives none.
    pub fn cpus(self) -> f64 {
        self.0["cpus"].as_f64().unwrap_or(1.0)
    }
    /// Whether its replicas reserve no CPU (`cpus: 0`); `cpu_limit` caps each instead.
    pub fn unreserved(self) -> bool {
        self.0["cpus"].as_f64() == Some(0.0)
    }
    /// The memory the node reserves for each replica, in GiB, when the entry gives it.
    pub fn memory_gb(self) -> Option<f64> {
        self.0["memory_gb"].as_f64()
    }
    /// The hard CPU limit of each replica's container, when the entry sets one.
    pub fn cpu_limit(self) -> Option<f64> {
        self.0["cpu_limit"].as_f64()
    }
    /// The hard memory limit of each replica's container, in GiB, when the entry sets one.
    pub fn memory_limit_gb(self) -> Option<f64> {
        self.0["memory_limit_gb"].as_f64()
    }
    /// How many replicas run, one where the entry gives none.
    pub fn replicas(self) -> u64 {
        self.0["replicas"].as_u64().unwrap_or(1)
    }
    fn replica_count(self) -> f64 {
        self.0["replicas"].as_f64().unwrap_or(1.0)
    }
    /// What all its replicas claim of a node: a replica counts `gpus` GPUs where the entry
    /// gives none, and its hard memory limit, else its reserved memory.
    pub fn total(self, gpus: f64) -> Resources {
        let n = self.replica_count();
        let memory = self.memory_limit_gb().or(self.memory_gb()).unwrap_or(0.0);
        Resources { gpus: self.gpus().unwrap_or(gpus) * n, cpus: self.cpus() * n, memory: memory * GIB * n, disk: 0.0 }
    }
    /// An app's pods: it runs them instead of replicas.
    pub fn pods(self) -> Option<Pods<'a>> {
        self.0.get("pods").filter(|m| !m.is_null()).map(Pods)
    }
    /// Whether `other` gives it the same resources. A missing setting is one, and no GPU when
    /// `other` is a CPU prover; a missing hard limit is none.
    pub fn same_resources(self, other: Entry) -> bool {
        let gpus = if other.kind() == "ziren-cpu" { 0.0 } else { 1.0 };
        let same = |a: Option<f64>, b: Option<f64>| match (a, b) {
            (Some(a), Some(b)) => (a - b).abs() < 1e-9,
            (a, b) => a.is_none() && b.is_none(),
        };
        (self.gpus().unwrap_or(gpus) - other.gpus().unwrap_or(gpus)).abs() < 1e-9
            && (self.cpus() - other.cpus()).abs() < 1e-9
            && (self.replica_count() - other.replica_count()).abs() < 1e-9
            && same(self.cpu_limit(), other.cpu_limit())
            && same(self.memory_limit_gb(), other.memory_limit_gb())
    }
    /// How long its replicas take to become ready before a start fails.
    pub fn ready_timeout_s(self) -> f64 {
        self.0["ready_timeout_s"].as_f64().unwrap_or(600.0)
    }
    pub fn is_container(self) -> bool {
        self.kind() == "app"
    }
    pub fn is_prover(self) -> bool {
        self.kind().starts_with("ziren-")
    }
}

/// An app's `pods` setting: how many it may have, where each one's disk is
/// mounted, and the shapes they take.
#[derive(Clone, Copy, Debug)]
pub struct Pods<'a>(pub &'a Value);

impl<'a> Pods<'a> {
    /// The most pods the app has.
    pub fn max(self) -> u64 {
        self.0["max"].as_u64().unwrap_or(0)
    }
    pub fn disk_target(self) -> &'a str {
        text(self.0, "disk_target")
    }
    /// How long a pod may answer its health check idle before the scheduler stops it.
    pub fn idle_stop_s(self) -> Option<u64> {
        self.0["idle_stop_s"].as_u64()
    }
    pub fn shape(self, name: &str) -> Option<Shape<'a>> {
        self.0["shapes"].get(name).map(Shape)
    }
    pub fn shapes(self) -> impl Iterator<Item = (&'a String, Shape<'a>)> {
        self.0["shapes"].as_object().into_iter().flatten().map(|(name, v)| (name, Shape(v)))
    }
}

/// What one pod reserves and may use: its CPUs, memory, limits and disk.
#[derive(Clone, Copy, Debug)]
pub struct Shape<'a>(pub &'a Value);

impl Shape<'_> {
    pub fn cpus(self) -> f64 {
        self.0["cpus"].as_f64().unwrap_or(0.0)
    }
    pub fn memory_limit_gb(self) -> f64 {
        self.0["memory_limit_gb"].as_f64().unwrap_or(0.0)
    }
    pub fn disk_gb(self) -> f64 {
        self.0["disk_gb"].as_f64().unwrap_or(0.0)
    }
    /// One file slot of its disk per this many bytes.
    pub fn bytes_per_inode(self) -> u64 {
        self.0["bytes_per_inode"].as_u64().unwrap_or(DEFAULT_BYTES_PER_INODE)
    }
    /// What a pod of this shape claims of its node: its disk image, and while it runs its
    /// CPUs and its hard memory limit. A node that overcommits memory counts less, its
    /// request; this is the most a pod takes.
    pub fn claim(self, running: bool) -> Resources {
        let disk = disk_image_bytes(self.disk_gb(), self.bytes_per_inode()) as f64;
        if !running {
            return Resources { disk, ..Resources::default() };
        }
        Resources { gpus: 0.0, cpus: self.cpus(), memory: self.memory_limit_gb() * GIB, disk }
    }
}

/// A node whose bridge runs pods of apps with pods: its shim isolates and gives disks,
/// and it has a disk budget for them.
pub const PODS_CAPABILITY: &str = "shim-pods-v1";
/// A node that reports how long a pod has answered its health check idle.
pub const POD_IDLE_CAPABILITY: &str = "shim-pods-idle-v1";
/// A node whose shim launches with `isolation` and on its isolated network.
pub const ISOLATION_CAPABILITY: &str = "shim-isolation-v1";
/// A node whose shim gives a policy-bound pod (an access policy or extensions) its disk
/// through the native OpenShell driver.
pub const POD_NATIVE_DISKS_CAPABILITY: &str = "shim-openshell-disks-v1";
/// A node whose shim hands a pod's disk from its unbound launch over to its policy-bound one.
pub const POD_DISK_ADOPTION_CAPABILITY: &str = "shim-openshell-disk-adoption-v1";

/// A pod's key, which its client picks: lowercase letters, digits and `-`, at most 63.
/// It is its execution's allocation id.
/// Fills `text` as a node fills an unbound launch's command and environment (Python's
/// `str.format`): `{{` and `}}` are braces and `{NAME}` is `value(NAME)`. Err names the
/// template it can't fill.
pub fn fill_template(text: &str, value: impl Fn(&str) -> Option<String>) -> Result<String, String> {
    let (mut out, mut rest) = (String::with_capacity(text.len()), text);
    while let Some(i) = rest.find(['{', '}']) {
        out.push_str(&rest[..i]);
        let tail = &rest[i..];
        rest = if let Some(after) = tail.strip_prefix("{{") {
            out.push('{');
            after
        } else if let Some(after) = tail.strip_prefix("}}") {
            out.push('}');
            after
        } else if tail.starts_with('}') {
            return Err("a single } (write }} for a brace)".into());
        } else {
            let end = tail.find('}').ok_or("a single { (write {{ for a brace)")?;
            let name = &tail[1..end];
            out.push_str(&value(name).ok_or_else(|| format!("{{{name}}}, which a policy-bound launch has no value for"))?);
            &tail[end + 1..]
        };
    }
    out.push_str(rest);
    Ok(out)
}

/// Fills the command and environment of `spec`, a policy-bound launch of replica `name`
/// (number `index`), as its node fills an unbound one's. Its templates are the launch's own
/// settings and `name`, `index`, `port`, `cpu_count`, `gpu_count` and `gpus`; the node's own
/// (`machine`, `scheduler`, its CA and token files) are none of a policy-bound launch's.
pub fn fill_bound_launch(spec: &mut Value, name: &str, index: u64) -> Result<(), String> {
    let gpus = spec["gpus"].as_f64().unwrap_or(0.0) as u64;
    let own = spec.clone();
    let value = |key: &str| -> Option<String> {
        Some(match key {
            "name" => name.into(),
            "index" => index.to_string(),
            "port" => own["container_port"].as_u64()?.to_string(),
            "cpu_count" => (own["cpus"].as_f64().unwrap_or(1.0) as u64).max(1).to_string(),
            "gpu_count" => gpus.to_string(),
            "gpus" => (0..gpus).map(|i| i.to_string()).collect::<Vec<_>>().join(","),
            "machine" | "scheduler" | "scheduler_ca_file" | "cluster_token_file" => return None,
            _ => match &own[key] {
                Value::String(s) => s.clone(),
                Value::Number(n) => n.to_string(),
                Value::Bool(b) => if *b { "True" } else { "False" }.into(),
                _ => return None,
            },
        })
    };
    // Settings it does not give stay absent.
    if let Some(command) = spec.get_mut("command").and_then(Value::as_array_mut) {
        for arg in command.iter_mut() {
            if let Some(text) = arg.as_str() {
                *arg = Value::String(fill_template(text, &value).map_err(|e| format!("command: {e}"))?);
            }
        }
    }
    if let Some(env) = spec.get_mut("env").and_then(Value::as_object_mut) {
        for (key, v) in env.iter_mut() {
            if let Some(text) = v.as_str() {
                *v = Value::String(fill_template(text, &value).map_err(|e| format!("env {key}: {e}"))?);
            }
        }
    }
    Ok(())
}

pub fn valid_pod_key(key: &str) -> bool {
    let b = key.as_bytes();
    !b.is_empty() && b.len() <= 63 && (b[0].is_ascii_lowercase() || b[0].is_ascii_digit())
        && b.iter().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'-')
}

/// The entry an app's pods run, as a revision holds it: the app's entry
/// without what only enables, ranks or places it.
pub fn pod_template(entry: &Value) -> Value {
    let mut template = entry.clone();
    if let Some(fields) = template.as_object_mut() {
        for key in ["disabled", "priority", "replicas", "machine"] {
            fields.remove(key);
        }
    }
    template
}

/// What a pod may set of its own launch, over its app's template.
pub const POD_LAUNCH: [&str; 9] = ["image", "entrypoint", "command", "workdir", "user", "health_path", "disk_target", "extensions", "bound"];

/// A numeric `uid:gid`, neither of them root: the user a pod runs as and owns its disk.
pub fn valid_pod_user(user: &str) -> bool {
    user.split_once(':').is_some_and(|(uid, gid)| [uid, gid].iter().all(|id| (1..=10).contains(&id.len())
        && id.bytes().all(|b| b.is_ascii_digit()) && id.bytes().any(|b| b != b'0')))
}

/// An absolute container path of plain names.
pub fn valid_container_path(path: &str) -> bool {
    path.len() <= 1024 && path.starts_with('/')
        && path[1..].split('/').all(|p| !p.is_empty() && p != "." && p != ".."
            && p.bytes().all(|b| b.is_ascii_alphanumeric() || b"_.@+-".contains(&b)))
}

/// Checks a pod's own launch fields, each as an app's own is.
pub fn validate_pod_launch(launch: &serde_json::Map<String, Value>) -> Result<(), String> {
    for (key, value) in launch {
        let ok = match key.as_str() {
            "image" => value.as_str().is_some_and(|i| !i.is_empty() && i.len() <= 512 && !i.starts_with('-')
                && !i.chars().any(|c| c.is_whitespace() || c.is_control())),
            "entrypoint" => value.as_str().is_some_and(|e| !e.is_empty() && e.len() <= 4096),
            "command" => value.as_array().is_some_and(|c| c.len() <= 256 && c.iter().all(Value::is_string))
                && value.to_string().len() <= 65536,
            "workdir" | "disk_target" => value.as_str().is_some_and(valid_container_path),
            "user" => value.as_str().is_some_and(valid_pod_user),
            "health_path" => value.as_str().is_some_and(|p| p.starts_with('/') && p.len() <= 1024
                && !p.chars().any(|c| c.is_whitespace() || c.is_control())),
            // Payloads for extensions its app's template names; see `pod_extensions_allowed`.
            "extensions" => value.as_object().is_some_and(|e| e.len() <= 8 && e.iter().all(|(k, v)| v.is_object()
                && k.len() <= 64 && k.starts_with(|c: char| c.is_ascii_lowercase())
                && k.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-'))
                && value.to_string().len() <= 65536),
            "bound" => value.is_boolean(),
            _ => return Err(format!("{key}: a pod sets only {}", POD_LAUNCH.join(", "))),
        };
        if !ok {
            return Err(format!("invalid {key}: image a reference, entrypoint a string, command a list of strings, \
                workdir and disk_target absolute container paths, user a numeric uid:gid other than root, health_path a path, \
                extensions an object of at most 8 payload objects, bound true or false"));
        }
    }
    Ok(())
}

/// What a pod runs: its app's template with the pod's own launch over it. A pod with
/// `bound: false` runs unbound, without its template's policy and extensions. A bound pod's
/// ingress has no `bearer_env`: its caller sends its own `Authorization`, which the native
/// path forwards and the application checks.
pub fn pod_effective(template: &Value, launch: &serde_json::Map<String, Value>) -> Value {
    let mut effective = template.clone();
    if launch.get("bound") == Some(&Value::Bool(false)) {
        if let Some(fields) = effective.as_object_mut() {
            for key in ["access_policy_sha256", "extensions", "mandates"] {
                fields.remove(key);
            }
        }
    }
    for (key, value) in launch {
        if key == "bound" {
            continue;
        } else if key == "disk_target" {
            effective["pods"]["disk_target"] = value.clone();
        } else if key == "extensions" {
            // Each payload replaces the template's for its key.
            for (name, payload) in value.as_object().into_iter().flatten() {
                effective["extensions"][name.as_str()] = payload.clone();
            }
        } else {
            effective[key.as_str()] = value.clone();
        }
    }
    if Entry(&effective).native_access() {
        for rule in effective.get_mut("ingress").and_then(Value::as_object_mut).into_iter().flat_map(|i| i.values_mut()) {
            if let Some(rule) = rule.as_object_mut() {
                rule.remove("bearer_env");
            }
        }
    }
    effective
}

/// Whether every extension a pod's `launch` gives a payload for is one its app's
/// `template` names: the template, which an administrator sets, says which exist.
pub fn pod_extensions_allowed(template: &Value, launch: &serde_json::Map<String, Value>) -> bool {
    launch.get("extensions").and_then(Value::as_object).into_iter().flatten()
        .all(|(name, _)| template["extensions"].get(name).is_some_and(Value::is_object))
}

/// By extension, the issuers its payloads may name, each with the namespaces (`NAMESPACE`)
/// and apps (`NAMESPACE/APP`) that may name it.
pub type ExtensionIssuers = std::collections::BTreeMap<String, std::collections::BTreeMap<String, Vec<String>>>;

/// Why app `app` of the namespace known as `namespace` (its id and its name) may not give
/// `extensions`, or None. Each payload of an extension in `checked` must name an `issuer` that
/// `issuers` binds to that namespace or to that app; with no binding it is refused. On a
/// `template`, an empty payload is accepted: it is where each pod gives its own.
pub fn extension_issuer_refused(extensions: &Value, checked: &[&str], issuers: &ExtensionIssuers,
    namespace: &[&str], app: &str, template: bool) -> Option<String> {
    for (name, payload) in extensions.as_object().into_iter().flatten() {
        if !checked.contains(&name.as_str()) || template && payload.as_object().is_some_and(serde_json::Map::is_empty) {
            continue;
        }
        let Some(issuer) = payload["issuer"].as_str() else {
            return Some(format!("{name}: its payload names no issuer"));
        };
        let bound = issuers.get(name).and_then(|i| i.get(issuer)).is_some_and(|who| who.iter().any(|w| match w.split_once('/') {
            Some((n, a)) => namespace.contains(&n) && a == app,
            None => namespace.contains(&w.as_str()),
        }));
        if !bound {
            return Some(format!("{name}: issuer {issuer} is not one this app may use"));
        }
    }
    None
}

/// Whether `effective` can run: it names an image and a user, and when policy-bound
/// keeps its image's entrypoint and workdir, which the native driver runs.
pub fn pod_launchable(effective: &Value) -> bool {
    effective["image"].as_str().is_some_and(|i| !i.is_empty()) && effective["user"].as_str().is_some_and(valid_pod_user)
        && !(Entry(effective).native_access() && ["entrypoint", "workdir"].iter().any(|k| !effective[*k].is_null()))
}

/// A template's revision: the SHA-256 of its canonical JSON. The node computes the same.
pub fn revision(template: &Value) -> String {
    use sha2::Digest;
    let digest = sha2::Sha256::digest(canonical(template).as_bytes());
    digest.iter().map(|b| format!("{b:02x}")).collect()
}

/// `v` as canonical JSON: object keys sorted, no spaces, non-ASCII as it is, and numbers as
/// they are (an integer stays one). Python's `json.dumps(v, sort_keys=True,
/// separators=(",", ":"), ensure_ascii=False)` writes the same.
pub fn canonical(v: &Value) -> String {
    // Sorted explicitly: a build may keep object keys in insertion order.
    fn sorted(v: &Value) -> Value {
        match v {
            Value::Object(fields) => {
                let mut fields: Vec<_> = fields.iter().collect();
                fields.sort_by(|a, b| a.0.cmp(b.0));
                Value::Object(fields.into_iter().map(|(k, v)| (k.clone(), sorted(v))).collect())
            }
            Value::Array(items) => Value::Array(items.iter().map(sorted).collect()),
            v => v.clone(),
        }
    }
    sorted(v).to_string()
}

/// An entry being changed.
pub struct EntryMut<'a>(pub &'a mut Value);

impl EntryMut<'_> {
    /// Heartbeats carry node-local references, never the ingress bearer itself.
    pub fn redact_private_environment(&mut self) {
        let names: Vec<_> = self.0["ingress"].as_object().into_iter().flat_map(|r| r.values())
            .filter_map(|r| r["bearer_env"].as_str().map(str::to_owned)).collect();
        if let Some(env) = self.0.get_mut("env").and_then(Value::as_object_mut) {
            for name in names { env.insert(name.clone(), json!(format!("@fleet-local-env:{name}"))); }
        }
    }
    pub fn set_disabled(&mut self, disabled: bool) {
        self.0["disabled"] = json!(disabled);
    }
    pub fn set_priority(&mut self, priority: i64) {
        self.0["priority"] = json!(priority);
    }
    /// Gives the entry priority 0 where it has none.
    pub fn default_priority(&mut self) {
        if self.0["priority"].is_null() {
            self.set_priority(0);
        }
    }
    /// Sets the resources a scale gives, keeping the others. A whole number of CPUs is
    /// written as an integer, as an entry has always had it.
    pub fn set_resources(&mut self, scale: &ScaleRequest, replicas: Option<u32>) {
        let number = |v: f64| if v.fract() == 0.0 && (0.0..9.0e15).contains(&v) { json!(v as u64) } else { json!(v) };
        if let Some(v) = scale.gpus {
            self.0["gpus"] = json!(v);
        }
        if let Some(v) = scale.cpus {
            self.0["cpus"] = number(v);
        }
        if let Some(v) = replicas {
            self.0["replicas"] = json!(v);
        }
        if let Some(v) = scale.cpu_limit {
            self.0["cpu_limit"] = number(v);
        }
        if let Some(v) = scale.memory_limit_gb {
            self.0["memory_limit_gb"] = number(v);
        }
    }
    /// Keeps how the node names the namespace, and the namespace's id once it is known.
    pub fn set_namespace(&mut self, reference: &str, id: Option<&str>) {
        self.0["namespace_ref"] = json!(reference);
        if let Some(id) = id {
            self.0["namespace"] = json!(id);
        }
    }
    /// Drops what a report said about the entry, keeping its configuration.
    pub fn forget_report(&mut self) {
        if let Some(fields) = self.0.as_object_mut() {
            for key in Entry::REPORTED {
                fields.remove(key);
            }
        }
    }
}

impl AppDeployment {
    /// Its entry as the scheduler last configured it.
    pub fn entry(&self) -> Entry<'_> {
        Entry(&self.spec)
    }
}

impl ScaleStatus {
    /// The entry the change ends with.
    pub fn target_entry(&self) -> Entry<'_> {
        Entry(&self.target)
    }
}

/// A node whose bridge sets an entry's `cpu_limit` and `memory_limit_gb` as its container's
/// hard limits.
pub const LIMITS_CAPABILITY: &str = "shim-limits-v1";
/// A node whose shim gives a container a CPU weight (Docker `--cpu-shares`).
pub const CPU_SHARES_CAPABILITY: &str = "shim-cpu-shares-v1";
/// A TEE node whose machine configuration allows tenants that reserve no CPU
/// (`shim_tee.allow_cpu_overcommit`).
pub const TEE_CPU_OVERCOMMIT_CAPABILITY: &str = "shim-tee-cpu-overcommit-v1";
/// A node whose shim runs a batch job to completion, without a network, and reports how
/// it ended and what it wrote.
pub const BATCH_CAPABILITY: &str = "shim-batch-v1";

impl NodeReport {
    /// Native provisioning holds resources before there is an application route.
    /// Only a complete set of exact, durable replica reservations counts here.
    pub fn native_allocated(&self, entry: Entry<'_>) -> bool {
        if !entry.native_access() || entry.disabled() {
            return false;
        }
        let instances: Vec<_> = self.runtime_instances.iter().filter(|r| r.entry_name == entry.name()).collect();
        instances.len() as u64 == entry.replicas() && (0..entry.replicas()).all(|index|
            instances.iter().any(|r| r.execution.allocation_id == format!("{}-{index}", entry.name())
                && r.execution.node_id == self.machine && r.execution.workload == entry.app()
                && (r.execution.namespace == entry.namespace() || Some(r.execution.namespace.as_str()) == entry.namespace_reference())
                && r.execution.generation > 0 && (r.ready || r.services.is_empty())))
    }
    pub fn supports_runtime(&self, entry: Entry<'_>) -> bool {
        self.missing_runtime(entry).is_empty()
    }
    /// What this node lacks to run `entry`'s runtime, empty if nothing: each capability it
    /// doesn't report (`runtime-extension:mandate-v2`), or the one reason no node runs it.
    pub fn missing_runtime(&self, entry: Entry<'_>) -> Vec<String> {
        let has = |cap: &str| self.runtime_capabilities.iter().any(|v| v == cap);
        let mut missing: Vec<String> = Vec::new();
        let mut need = |cap: &str, needed: bool| if needed && !has(cap) && !missing.iter().any(|m| m == cap) { missing.push(cap.to_owned()) };
        if let Some(cap) = entry.runtime_capability() { need(cap, true); }
        need(PODS_CAPABILITY, entry.pods().is_some());
        need(POD_IDLE_CAPABILITY, entry.pods().is_some_and(|p| !p.0["idle_stop_s"].is_null()));
        need(ISOLATION_CAPABILITY, !entry.0["isolation"].is_null() || entry.0["network"] == "isolated");
        need(POD_NATIVE_DISKS_CAPABILITY, entry.pods().is_some() && entry.native_access());
        // A legacy bound record cannot silently become an unbound launch.
        if !entry.0["mandates"].is_null() { return vec!["a launch for its legacy `mandates` binding".into()]; }
        if let Some(extensions) = entry.0.get("extensions") {
            if !crate::model::v1::RegisterAppRequest::valid_extensions(extensions) {
                return vec!["a launch for its invalid `extensions`".into()];
            }
            for key in extensions.as_object().into_iter().flat_map(|e| e.keys()) {
                need(&format!("runtime-extension:{key}"), true);
            }
        }
        need("shim-openshell-attachments-v1", entry.native_access() && (entry.gpus().is_some_and(|g| g > 0.0) || !entry.durable_mounts().is_empty()));
        need("shim-openshell-ingress-v1", entry.native_access() && (entry.0["ingress"].as_object().is_some_and(|i| !i.is_empty())
            || entry.0["services"].as_array().is_some_and(|s| s.iter().any(|v| v == "control"))));
        // A native shim that passes the caller's named headers on; an older one refuses the rule.
        need("shim-openshell-forward-headers-v1", entry.native_access() && entry.0["ingress"].as_object().is_some_and(|i| i.values()
            .any(|r| r["forward_headers"].as_array().is_some_and(|h| !h.is_empty()))));
        if entry.0["access_policy_sha256"].is_string() {
            let base = match entry.0["runtime"]["driver"].as_str() {
                Some("docker") => "shim-docker-v1", Some("tee") => "shim-tee-v1",
                Some("tee-simulation") => "shim-tee-simulation-v1",
                _ => return vec!["a policy-bound launch on its driver".into()],
            };
            need("shim-openshell-access-v1", true);
            need(base, true);
            return missing;
        }
        need("shim-docker-v1", entry.0["runtime"]["driver"] == "docker");
        if !crate::model::v1::RegisterAppRequest::local_container_runtime(entry.0.get("runtime")) { return missing; }
        for (cap, needed) in [
            ("shim-network-v1", entry.0["services"].as_array().is_some_and(|s| !s.is_empty())),
            ("shim-tcp-v1", entry.0["runtime"]["driver"] != "docker" && entry.0["service_protocol"] == "tcp"),
            ("shim-management-v1", entry.0["runtime"]["driver"] != "docker" && (entry.0["ingress"].as_object().is_some_and(|v| !v.is_empty()) || entry.0["services"].as_array().is_some_and(|s| s.iter().any(|v| v == "control")))),
            ("shim-single-use-ingress-v1", entry.0["runtime"]["driver"] != "docker" && entry.0["ingress"].as_object().is_some_and(|v| v.values().any(|r| r["single_use"] == true))),
            ("shim-runtime-v2", entry.0.get("container_port").is_some_and(|v| !v.is_null()) || entry.0.get("entrypoint").is_some_and(|v| !v.is_null())),
            ("shim-automatic-port-v1", entry.0["port_base"].as_u64() == Some(0)),
            ("shim-private-env-v1", entry.0["ingress"].as_object().is_some_and(|i| i.values().any(|r| r["bearer_env"].is_string()))),
            // A shim that passes the caller's named headers on; an older one refuses the rule.
            ("shim-forward-headers-v1", entry.0["ingress"].as_object().is_some_and(|i| i.values().any(|r| r["forward_headers"].as_array().is_some_and(|h| !h.is_empty())))),
            // A bridge that reads them; an older one would launch without the limits.
            (LIMITS_CAPABILITY, Entry::LIMITS.iter().any(|k| entry.0.get(*k).is_some_and(|v| !v.is_null()))),
            // The low CPU weight of a replica that reserves no CPU.
            (CPU_SHARES_CAPABILITY, entry.unreserved()),
            // Tenants that reserve no CPU share a confidential VM only where its operator allows it.
            (TEE_CPU_OVERCOMMIT_CAPABILITY, entry.unreserved() && matches!(entry.0["runtime"]["driver"].as_str(), Some("tee" | "tee-simulation"))),
        ] {
            need(cap, needed);
        }
        missing
    }
    /// Whether the node has the CPUs an entry's hard limit gives. A TEE node's CPUs are its
    /// confidential VM's vCPUs, which are fixed when the VM boots: a TEE replica's
    /// `cpu_limit` must fit in them. A Docker limit is the shim's and Docker's to check.
    pub fn fits_cpu_limit(&self, entry: Entry<'_>) -> bool {
        !matches!(entry.0["runtime"]["driver"].as_str(), Some("tee" | "tee-simulation"))
            || entry.cpu_limit().is_none_or(|limit| limit <= self.total_cpus + 1e-9)
    }
    /// Whether the node runs a batch's jobs.
    pub fn runs_batch(&self) -> bool {
        self.runtime_capabilities.iter().any(|c| c == BATCH_CAPABILITY)
    }
    pub fn supports_cleanup(&self, entry: Entry<'_>) -> bool {
        entry.runtime_capability().is_none() || self.supports_runtime(entry)
            || self.runtime_capabilities.iter().any(|c| c == "shim-cleanup-v1")
    }
    /// What the node has: a node without memory or disk in its report has no limit in them.
    pub fn total(&self) -> Resources {
        Self::room(self.total_gpus, self.total_cpus, self.total_memory_bytes, self.total_disk_bytes)
    }
    /// What the node has free of it.
    pub fn free(&self) -> Resources {
        Self::room(self.free_gpus, self.free_cpus, self.free_memory_bytes, self.free_disk_bytes)
    }
    fn room(gpus: f64, cpus: f64, memory: Option<u64>, disk: Option<u64>) -> Resources {
        let bytes = |v: Option<u64>| v.map_or(f64::INFINITY, |v| v as f64);
        Resources { gpus, cpus, memory: bytes(memory), disk: bytes(disk) }
    }
    /// Whether it runs pods of apps with pods.
    pub fn runs_pods(&self) -> bool {
        self.runtime_capabilities.iter().any(|c| c == PODS_CAPABILITY)
    }
    /// The entries the node configures, with how each runs there.
    pub fn entries(&self) -> impl Iterator<Item = Entry<'_>> {
        self.apps.iter().map(|v| Entry(v))
    }
    /// Its entry named `name`.
    pub fn entry(&self, name: &str) -> Option<Entry<'_>> {
        self.entries().find(|e| e.name() == name)
    }
}

impl WorkloadTemplate {
    /// An app's entry as the scheduler creates it on a node; a batch's settings.
    pub fn entry(&self) -> Entry<'_> {
        Entry(&self.spec)
    }
    /// The tag it belongs to: the one it was created for, or the one its node configures.
    pub fn fixed_tag(&self) -> Option<&str> {
        self.tag.as_deref().or_else(|| self.spec["tag"].as_str())
    }
    pub fn disabled(&self) -> bool {
        self.spec["disabled"].as_bool() == Some(true)
    }
    pub fn set_disabled(&mut self, disabled: bool) {
        self.spec["disabled"] = json!(disabled);
    }
    pub fn priority(&self) -> &Value {
        &self.spec["priority"]
    }
    pub fn set_priority(&mut self, priority: i64) {
        self.spec["priority"] = json!(priority);
    }
}

/// A batch's settings, as its template keeps them and each of its jobs keeps them as its policy.
#[derive(Clone, Copy, Debug)]
pub struct Batch<'a>(pub &'a Value);

impl<'a> Batch<'a> {
    /// The most GPUs one job may ask for.
    pub fn max_gpus(self) -> f64 {
        self.0["max_gpus"].as_f64().unwrap_or(8.0)
    }
    /// The VRAM limit of a job that gives none.
    pub fn default_gpu_mem_gb(self) -> u64 {
        self.0["default_gpu_mem_gb"].as_u64().unwrap_or(0)
    }
    /// The host paths its jobs may mount.
    pub fn allow(self) -> &'a [Value] {
        self.0["allow"].as_array().map(Vec::as_slice).unwrap_or_default()
    }
    /// The user its jobs run as.
    pub fn user(self) -> Option<&'a str> {
        self.0["user"].as_str()
    }
    pub fn priority(self) -> i64 {
        self.0["priority"].as_i64().unwrap_or(0)
    }
    /// Whether a higher-priority job may stop its running jobs.
    pub fn preemptible(self) -> bool {
        self.0["preemptible"].as_bool().unwrap_or(true)
    }
    /// How long a job runs before it may be preempted.
    pub fn min_runtime_s(self) -> u64 {
        self.0["min_runtime_s"].as_u64().unwrap_or(300)
    }
}

impl WorkloadTemplate {
    /// A batch's settings.
    pub fn batch(&self) -> Batch<'_> {
        Batch(&self.spec)
    }
}

/// A batch job's submission, as its owner sent it and its record keeps it once checked.
#[derive(Clone, Copy, Debug)]
pub struct Submission<'a>(pub &'a Value);

impl<'a> Submission<'a> {
    /// The name its job's id starts with.
    pub fn name(self) -> &'a str {
        text(self.0, "name")
    }
    /// The GPUs it asks for: one where it gives none.
    pub fn gpus(self) -> f64 {
        self.0["gpus"].as_f64().unwrap_or(1.0)
    }
    /// The CPUs it asks for: eight where it gives none.
    pub fn cpus(self) -> u64 {
        self.0["cpus"].as_u64().unwrap_or(8)
    }
    /// The machines it runs on: one where it gives none.
    pub fn nodes(self) -> u64 {
        self.0["nodes"].as_u64().unwrap_or(1)
    }
    /// Its VRAM limit, when it gives one.
    pub fn gpu_mem(self) -> Option<u64> {
        self.0["gpu_mem"].as_u64()
    }
    /// Its command, when it is a non-empty list of strings.
    pub fn command(self) -> Option<&'a [Value]> {
        self.0["command"].as_array().filter(|cmd| !cmd.is_empty() && cmd.iter().all(Value::is_string)).map(Vec::as_slice)
    }
    /// The host paths it mounts, each `PATH[:MODE]`.
    pub fn mounts(self) -> &'a [Value] {
        self.0["mount"].as_array().map(Vec::as_slice).unwrap_or_default()
    }
    /// The machine it is pinned to.
    pub fn machine(self) -> Option<&'a str> {
        self.0["machine"].as_array().and_then(|m| m.first()).and_then(Value::as_str)
    }
    /// The job it waits for.
    pub fn after(self) -> Option<&'a str> {
        self.0["after"].as_str()
    }
    /// Whether it names its own log file.
    pub fn names_log(self) -> bool {
        self.0["log"].is_string()
    }
}

/// A submission being completed with what its batch and the scheduler decide.
pub struct SubmissionMut<'a>(pub &'a mut Value);

impl SubmissionMut<'_> {
    /// Records the resources it gets, on one machine.
    pub fn set_resources(&mut self, gpus: f64, cpus: u64, gpu_mem: u64) {
        self.0["gpus"] = json!(gpus);
        self.0["cpus"] = json!(cpus);
        self.0["gpu_mem"] = json!(gpu_mem);
        self.0["nodes"] = json!(1);
    }
}

impl Job {
    /// The record as listings show it: its status with who and where.
    pub fn value(&self) -> Value {
        let mut v = self.status.0.clone();
        for (k, x) in [
            ("type", json!("batch")),
            ("id", json!(self.id)),
            ("batch", json!(self.batch)),
            ("namespace", json!(self.namespace)),
            ("tag", json!(self.tag)),
            ("owner", json!(self.owner)),
            ("priority", self.policy["priority"].clone()),
            ("worker", json!(self.worker)),
            ("node", json!(self.worker)),
        ] {
            v[k] = x;
        }
        v
    }
    pub fn state(&self) -> &str {
        self.status["state"].as_str().unwrap_or("")
    }
    pub fn gpus(&self) -> f64 {
        self.request["gpus"].as_f64().unwrap_or(0.0)
    }
    pub fn cpus(&self) -> f64 {
        self.request["cpus"].as_f64().unwrap_or(1.0)
    }
    /// What it claims of its node: its GPUs and CPUs.
    pub fn claim(&self) -> Resources {
        Resources { gpus: self.gpus(), cpus: self.cpus(), ..Resources::default() }
    }
    /// What it was submitted with.
    pub fn submission(&self) -> Submission<'_> {
        Submission(&self.request)
    }
    /// Its batch's settings when it was submitted.
    pub fn policy(&self) -> Batch<'_> {
        Batch(&self.policy)
    }
    pub fn submitted_at(&self) -> Option<f64> {
        self.status["submitted_at"].as_f64()
    }
    pub fn started_at(&self) -> Option<f64> {
        self.status["started_at"].as_f64()
    }
    pub fn finished_at(&self) -> Option<f64> {
        self.status["finished_at"].as_f64()
    }
    pub fn set_state(&mut self, state: &str) {
        self.status["state"] = json!(state);
    }
    pub fn set_detail(&mut self, detail: &str) {
        self.status["detail"] = json!(detail);
    }
    /// Ends it in `state` at `at`.
    pub fn finish(&mut self, state: &str, at: f64) {
        self.set_state(state);
        self.status["finished_at"] = json!(at);
    }
    /// Ends it failed with `error` at `at`.
    pub fn fail(&mut self, error: impl serde::Serialize, at: f64) {
        self.set_state("failed");
        self.status["error"] = json!(error);
        self.status["finished_at"] = json!(at);
    }
    /// Puts it back in the queue, unfinished.
    pub fn requeue(&mut self) {
        self.set_state("waiting_quota");
        self.status["finished_at"] = Value::Null;
    }
}

impl JobReport {
    pub fn state(&self) -> &str {
        text(&self.status, "state")
    }
    /// The batch of a job the node runs.
    pub fn batch(&self) -> &str {
        text(&self.spec, "batch")
    }
    pub fn owner(&self) -> &str {
        self.spec["owner"].as_str().unwrap_or("admin")
    }
    pub fn tag(&self) -> Option<&str> {
        self.spec["tag"].as_str()
    }
    pub fn policy(&self) -> &Value {
        &self.spec["policy"]
    }
    /// The submission of a job the node runs that the scheduler has no record of: its command
    /// and resources, on one machine.
    pub fn submission(&self) -> Value {
        let mut request = json!({"command": self.spec["command"], "gpus": self.spec["gpus"], "cpus": self.spec["cpus"], "nodes": 1});
        if request["gpus"].is_null() {
            request["gpus"] = json!(0);
        }
        request
    }
}

impl CommandRecord {
    pub fn is(&self, operation: NodeOperation) -> bool {
        self.operation == operation as i32
    }
    /// A job command's job.
    pub fn job_id(&self) -> Option<&str> {
        self.parameters["id"].as_str()
    }
    /// A job command's execution lease.
    pub fn lease(&self) -> &str {
        text(&self.parameters, "lease")
    }
    /// A pod command's app, by its entry's name, and key.
    pub fn pod(&self) -> Option<(&str, &str)> {
        let m = &self.parameters["pod"];
        (self.is(NodeOperation::SetPod)).then(|| (text(m, "app"), text(m, "key")))
    }
    /// A pod command's state for its pod: `running`, `stopped` or `deleted`.
    pub fn desired(&self) -> &str {
        text(&self.parameters, "desired")
    }
    /// A start or stop's entry.
    pub fn entry(&self) -> Entry<'_> {
        Entry(&self.parameters["app"])
    }
    /// Whether it starts its entry.
    pub fn starts(&self) -> bool {
        self.parameters["disabled"].as_bool() == Some(false)
    }
    /// Whether it stops its entry.
    pub fn stops(&self) -> bool {
        self.parameters["disabled"].as_bool() == Some(true)
    }
    /// The change a start or stop is a step of.
    pub fn scale_id(&self) -> Option<&str> {
        self.parameters["scale_id"].as_str()
    }
    /// Whether a stop cleans up after a failed change.
    pub fn scale_cleanup(&self) -> bool {
        self.parameters["scale_cleanup"].as_bool() == Some(true)
    }
    /// Whether it is a start or stop of entry `name` on `worker` that its node has not run yet.
    pub fn changes_entry(&self, worker: &str, name: &str) -> bool {
        !self.done && self.worker == worker && self.is(NodeOperation::SetApp) && self.entry().name() == name
    }
    /// The entry an app message creates on its node.
    pub fn created(&self) -> Option<Entry<'_>> {
        self.parameters.get("create").map(Entry)
    }
    /// The entry whose settings an app message changes.
    pub fn changed_entry(&self) -> &str {
        text(&self.parameters["entry"], "name")
    }
    /// The namespace and name of the app whose entries an app message removes.
    pub fn removal(&self) -> Option<(&str, &str)> {
        let app = &self.parameters["app"];
        (self.is(NodeOperation::App) && self.parameters["remove"] == json!(true))
            .then(|| (text(app, "namespace"), text(app, "name")))
    }
    /// Whether it is an app message removing the entries that run `app`.
    pub fn removes_app(&self, app: &str) -> bool {
        self.removal().is_some_and(|(_, name)| name == app)
    }
    /// The app or batch an app message removes, by name.
    pub fn removes(&self) -> Option<&str> {
        let p = &self.parameters;
        (self.is(NodeOperation::App) && p["remove"] == json!(true))
            .then(|| p["app"]["name"].as_str().or(p["batch"]["name"].as_str()))
            .flatten()
    }
    /// The app or batch an app message deletes, by name: it is removed with what the node
    /// holds of it. A removal that only takes it off one node keeps that.
    pub fn deletes(&self) -> Option<&str> {
        self.removes().filter(|_| self.parameters.get("delete").is_some())
    }
    /// In its result: nothing of what it stopped is left running.
    pub fn cleaned(&self) -> bool {
        self.result["cleaned"].as_bool() == Some(true)
    }
    /// In a refused launch's result: the node had no room for it, and started nothing.
    pub fn no_room(&self) -> bool {
        self.result["no_room"].as_bool() == Some(true)
    }
    /// In an app removal's result: the entries the node removed.
    pub fn removed(&self) -> impl Iterator<Item = &str> {
        self.result["removed"].as_array().into_iter().flatten().filter_map(Value::as_str)
    }
    /// In an app change's result: whether the node wrote entry `name`.
    pub fn updated(&self, name: &str) -> bool {
        self.result["updated"].as_array().is_some_and(|names| names.iter().any(|n| n.as_str() == Some(name)))
    }
}

/// The parameters of the commands the scheduler sends a node.
pub mod command {
    use super::*;

    /// Starts an entry, or stops it when `disabled` (NODE_OPERATION_SET_APP).
    pub fn set_app(entry: &Value, disabled: bool) -> Value {
        json!({"app": entry, "disabled": disabled})
    }
    /// Stops an entry whose change failed, cleaning up what is left of it.
    pub fn clean_up(entry: &Value) -> Value {
        json!({"app": entry, "disabled": true, "scale_cleanup": true})
    }
    /// A step of change `scale_id`: `phase` is `stop` or `apply`.
    pub fn scale_step(entry: &Value, disabled: bool, scale_id: &str, phase: &str) -> Value {
        json!({"app": entry, "disabled": disabled, "scale_id": scale_id, "scale_phase": phase})
    }
    /// Runs `job`'s execution lease on the node it is assigned to.
    pub fn launch(job: &Job) -> Value {
        json!({"id": job.id, "lease": job.lease, "namespace": job.namespace, "tag": job.tag, "owner": job.owner,
            "batch": job.batch, "policy": job.policy, "request": job.request, "submitted_at": job.status["submitted_at"]})
    }
    /// Cancels or preempts a job's execution `lease`.
    pub fn job(id: &str, lease: &str) -> Value {
        json!({"id": id, "lease": lease})
    }
    /// An app message's address: the entries that run app `name`. A node's configuration may
    /// name the namespace by id or by name, so both go along.
    pub fn app(namespace: &str, namespace_name: &str, name: &str) -> Value {
        json!({"app": {"namespace": namespace, "namespace_name": namespace_name, "name": name}})
    }
    /// An app message's address: the entry `name`.
    pub fn entry(name: &str) -> Value {
        json!({"entry": {"name": name}})
    }
    /// An app message's address: the batch `name`.
    pub fn batch(name: &str) -> Value {
        json!({"batch": {"name": name}})
    }
    /// Removes what the message addresses.
    pub fn remove() -> Value {
        json!({"remove": true})
    }
    /// Changes these settings of what the message addresses.
    pub fn set(settings: impl serde::Serialize) -> Value {
        json!({"set": settings})
    }
    /// Creates `entry` on the node.
    pub fn create(entry: &Value) -> Value {
        json!({"create": entry})
    }
    /// Puts pod `key` of the app entry `app` in state `desired` (NODE_OPERATION_SET_POD):
    /// `running`, `stopped` or `deleted`. It runs `template`, revision `revision`, in `shape`,
    /// with `settings`' `env` and `labels`.
    pub fn set_pod(app: &str, key: &str, revision: &str, template: &Value, shape: &Value, settings: &Value, desired: &str) -> Value {
        json!({"pod": {"app": app, "key": key}, "revision": revision, "template": template, "shape": shape,
            "env": settings["env"], "labels": settings["labels"], "desired": desired})
    }
    /// `address` with `change`: an app message.
    pub fn with(mut address: Value, change: &Value) -> Value {
        for (key, value) in change.as_object().into_iter().flatten() {
            address[key] = value.clone();
        }
        address
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn fills_templates() {
        let value = |k: &str| (k == "port").then(|| "8080".to_string());
        assert_eq!(fill_template("${{HOME}} {port} {{\"a\":1}}", value).unwrap(), "${HOME} 8080 {\"a\":1}");
        for bad in ["{machine}", "a}b", "a{b", "{}"] {
            assert!(fill_template(bad, value).is_err(), "{bad}");
        }
        let mut spec = json!({"container_port": 8090, "cpus": 2.5, "gpus": 2, "image": "agent:1",
            "command": ["run", "{name}", "{index}", "{port}", "{cpu_count}", "{gpus}", "{image}"], "env": {"N": "{gpu_count}"}});
        fill_bound_launch(&mut spec, "app-3", 3).unwrap();
        assert_eq!(spec["command"], json!(["run", "app-3", "3", "8090", "2", "0,1", "agent:1"]));
        assert_eq!(spec["env"]["N"], "2");
        assert!(fill_bound_launch(&mut json!({"env": {"S": "{scheduler}"}}), "a-0", 0).unwrap_err().contains("env S"));
    }

    use super::*;

    #[test]
    fn extension_issuers() {
        let issuers: ExtensionIssuers = serde_json::from_value(json!({"mandate-v2": {"clawup": ["clawup", "staging/agents"]}})).unwrap();
        let payload = |issuer: &str| json!({"mandate-v2": {"issuer": issuer, "owner": "u"}, "example-v1": {"any": 1}});
        let check = |e: &Value, ns: &[&str], app: &str, template| extension_issuer_refused(e, &["mandate-v2"], &issuers, ns, app, template);
        // By namespace, by its id or name, or by app; an extension the gateway doesn't run is not checked.
        assert_eq!(check(&payload("clawup"), &["id1", "clawup"], "any", false), None);
        assert_eq!(check(&payload("clawup"), &["staging"], "agents", false), None);
        assert!(check(&payload("clawup"), &["staging"], "other", false).unwrap().contains("issuer clawup"));
        assert!(check(&payload("clawup"), &["elsewhere"], "agents", false).is_some());
        assert!(check(&payload("someone"), &["clawup"], "any", false).is_some());
        // A payload names its issuer; only a template's empty one is where a pod gives its own.
        assert!(check(&json!({"mandate-v2": {"owner": "u"}}), &["clawup"], "any", true).unwrap().contains("no issuer"));
        assert_eq!(check(&json!({"mandate-v2": {}}), &["clawup"], "any", true), None);
        assert!(check(&json!({"mandate-v2": {}}), &["clawup"], "any", false).is_some());
        // No binding for a checked extension refuses every payload of it.
        let none = extension_issuer_refused(&payload("clawup"), &["mandate-v2"], &ExtensionIssuers::new(), &["clawup"], "any", false);
        assert!(none.is_some());
    }

    #[test]
    fn an_entry_without_resources_counts_one_cpu_and_replica_and_the_gpus_its_reader_assumes() {
        let bare = json!({"name": "model", "kind": "app"});
        let e = Entry(&bare);
        assert_eq!((e.gpus(), e.cpus(), e.replicas()), (None, 1.0, 1));
        let room = |gpus: f64, cpus: f64, memory: f64| Resources { gpus, cpus, memory, disk: 0.0 };
        assert_eq!(e.total(0.0), room(0.0, 1.0, 0.0), "reserving and admitting count no GPU");
        assert_eq!(e.total(1.0), room(1.0, 1.0, 0.0), "placing counts one");
        assert_eq!(e.gpus_or_default(), 1.0);
        assert_eq!(Entry(&json!({"kind": "ziren-cpu"})).gpus_or_default(), 0.0);
        let sized = json!({"gpus": 2, "cpus": 8, "replicas": 3, "memory_gb": 1});
        assert_eq!(Entry(&sized).total(0.0), room(6.0, 24.0, 3.0 * GIB), "a replica claims its reserved memory");
        let limited = json!({"cpus": 1, "replicas": 2, "memory_gb": 1, "memory_limit_gb": 2});
        assert_eq!(Entry(&limited).total(0.0), room(0.0, 2.0, 4.0 * GIB), "or its hard limit, when it has one");
    }

    #[test]
    fn a_node_without_memory_or_disk_in_its_report_has_no_limit_there() {
        let old = NodeReport { total_gpus: 1.0, total_cpus: 8.0, free_gpus: 1.0, free_cpus: 2.0, ..Default::default() };
        let big = Resources { gpus: 1.0, cpus: 2.0, memory: 1e15, disk: 1e15 };
        assert!(old.free().fits(big) && !old.free().fits(Resources { cpus: 3.0, ..big }));
        let new = NodeReport { free_memory_bytes: Some(1 << 30), free_disk_bytes: Some(0), ..old.clone() };
        assert!(!new.free().fits(big));
        assert!(new.free().fits(Resources { gpus: 1.0, cpus: 2.0, memory: GIB, disk: 0.0 }));
        assert_eq!(new.free().less(Resources { cpus: 5.0, memory: GIB / 2.0, ..Default::default() }),
            Resources { gpus: 1.0, cpus: 0.0, memory: GIB / 2.0, disk: 0.0 });
        assert_eq!(new.free().describe(), "1 GPUs, 2 CPUs and 1.00 GiB memory");
        assert_eq!(old.free().describe(), "1 GPUs and 2 CPUs");
    }

    #[test]
    fn a_pods_disk_counts_its_image_and_a_running_pod_its_cpus_and_memory_limit() {
        // The node's ledger counts the same: ceil_MiB(disk_gb * 2^30 * (1 + 256/ratio + 0.0175)) + 64 MiB.
        assert_eq!([1.0, 5.0, 0.5, 10.3].map(|gb| disk_image_bytes(gb, 8192)), [1193279488, 5697961984, 630194176, 11666456576]);
        assert_eq!([1.0, 5.0, 0.5, 10.3].map(|gb| disk_image_bytes(gb, 4096)), [1226833920, 5865734144, 646971392, 12011438080]);
        let mut shape = json!({"cpus": 0.5, "cpu_limit": 1, "memory_limit_gb": 2, "memory_gb": 1, "disk_gb": 1});
        let disk = 1193279488.0;
        assert_eq!(Shape(&shape).claim(false), Resources { disk, ..Default::default() });
        shape["bytes_per_inode"] = json!(4096);
        assert_eq!(Shape(&shape).claim(false), Resources { disk: 1226833920.0, ..Default::default() });
        shape.as_object_mut().unwrap().remove("bytes_per_inode");
        assert_eq!(Shape(&shape).claim(true), Resources { gpus: 0.0, cpus: 0.5, memory: 2.0 * GIB, disk });
        let app = json!({"kind": "app", "replicas": 0, "gpus": 0, "pods": {"max": 3, "disk_target": "/home/agent", "shapes": {"small": shape}}});
        let pods = Entry(&app).pods().unwrap();
        assert_eq!((pods.max(), pods.disk_target(), pods.shapes().count()), (3, "/home/agent", 1));
        assert!(pods.shape("small").is_some() && pods.shape("big").is_none());
        assert_eq!(Entry(&app).total(1.0), Resources::default(), "it runs no replicas");
        assert!(Entry(&json!({"pods": null})).pods().is_none());
        assert!(["a", "agent-1", "0x"].iter().all(|k| valid_pod_key(k)));
        assert!(["", "-a", "A", "a_b", "a.b", &"a".repeat(64)].iter().all(|k| !valid_pod_key(k)));
    }

    #[test]
    fn a_revision_is_the_hash_of_the_templates_canonical_json() {
        // Python: hashlib.sha256(json.dumps(t, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode())
        let template = json!({"name":"a","image":"x:1","port_base":0,"pods":{"max":1,"disk_target":"/home/agent",
            "shapes":{"s":{"cpus":0,"memory_limit_gb":1,"disk_gb":1}}},"user":"1000:1000"});
        assert_eq!(canonical(&template), r#"{"image":"x:1","name":"a","pods":{"disk_target":"/home/agent","max":1,"shapes":{"s":{"cpus":0,"disk_gb":1,"memory_limit_gb":1}}},"port_base":0,"user":"1000:1000"}"#);
        assert_eq!(revision(&template), "a38905a0f2fc3c505e41f3a6d96c9c473df8413e7615eb9a458259a4c5979b88");
        let mut unicode = template.clone();
        unicode["env"] = json!({"Ü": "é"});
        assert_eq!(revision(&unicode), "90dd9b32b80ae3762f7b60d51bb2d1f6478c06c6d5d219fe13429b4d7037bfb1");
        let mut entry = template.clone();
        for (key, value) in [("disabled", json!(true)), ("priority", json!(3)), ("replicas", json!(0)), ("machine", json!("m"))] {
            entry[key] = value;
        }
        assert_eq!(pod_template(&entry), template, "enabling, ranking or placing it is no new revision");
    }

    #[test]
    fn same_resources_takes_the_missing_gpus_from_the_other_entrys_kind() {
        let missing = json!({"cpus": 1, "replicas": 1});
        assert!(Entry(&missing).same_resources(Entry(&json!({"gpus": 1, "kind": "app"}))));
        assert!(Entry(&missing).same_resources(Entry(&json!({"gpus": 0, "kind": "ziren-cpu"}))));
        assert!(!Entry(&missing).same_resources(Entry(&json!({"gpus": 2}))));
    }

    #[test]
    fn a_scale_writes_whole_cpus_as_integers_and_compares_hard_limits() {
        let mut entry = json!({"gpus": 1, "cpus": 2, "replicas": 1});
        let scale = |v: Value| serde_json::from_value::<ScaleRequest>(v).unwrap();
        EntryMut(&mut entry).set_resources(&scale(json!({"cpus": 3})), None);
        assert_eq!(entry, json!({"gpus": 1, "cpus": 3, "replicas": 1}), "no limit appears");
        let before = entry.clone();
        EntryMut(&mut entry).set_resources(&scale(json!({"cpus": 0.5, "cpu_limit": 2, "memory_limit_gb": 1.5})), Some(2));
        assert_eq!(entry, json!({"gpus": 1, "cpus": 0.5, "replicas": 2, "cpu_limit": 2, "memory_limit_gb": 1.5}));
        assert!(!Entry(&entry).same_resources(Entry(&before)));
        let mut unlimited = entry.clone();
        unlimited.as_object_mut().unwrap().remove("cpu_limit");
        assert!(!Entry(&entry).same_resources(Entry(&unlimited)), "a limit only one sets differs");
        assert!(Entry(&entry).same_resources(Entry(&entry.clone())));
        assert!(Entry(&json!({"cpus": 0})).unreserved() && !Entry(&json!({})).unreserved());
        assert_eq!(Entry(&json!({"cpus": 0})).total(0.0), Resources::default());
    }

    #[test]
    fn a_submission_and_a_batch_without_settings_take_the_documented_defaults() {
        let bare = json!({"command": ["true"]});
        let sub = Submission(&bare);
        assert_eq!((sub.gpus(), sub.cpus(), sub.nodes(), sub.gpu_mem()), (1.0, 8, 1, None));
        assert_eq!((sub.machine(), sub.after(), sub.names_log(), sub.mounts().len()), (None, None, false, 0));
        assert!(sub.command().is_some());
        assert!(Submission(&json!({"command": []})).command().is_none());
        assert!(Submission(&json!({"command": ["a", 1]})).command().is_none());
        let batch = Batch(&json!({}));
        assert_eq!((batch.max_gpus(), batch.default_gpu_mem_gb(), batch.priority()), (8.0, 0, 0));
        assert_eq!((batch.preemptible(), batch.min_runtime_s(), batch.user(), batch.allow().len()), (true, 300, None, 0));
    }

    #[test]
    fn ending_and_requeueing_a_job_write_its_state_error_and_finish_time() {
        let mut job = Job { status: json!({"state": "running", "submitted_at": 1.0}).into(), ..Default::default() };
        job.fail("out of memory", 5.0);
        assert_eq!(job.status.0, json!({"state": "failed", "submitted_at": 1.0, "error": "out of memory", "finished_at": 5.0}));
        job.requeue();
        assert_eq!((job.state(), job.finished_at()), ("waiting_quota", None));
        job.finish("cancelled", 7.0);
        assert_eq!((job.state(), job.finished_at(), job.submitted_at()), ("cancelled", Some(7.0), Some(1.0)));
    }

    #[test]
    fn commands_read_back_what_their_builders_wrote() {
        let entry = json!({"name": "model-a", "app": "model"});
        let record = |operation: NodeOperation, parameters: Value, result: Value| CommandRecord {
            id: "c".into(), worker: "gpu".into(), operation: operation as i32, parameters: parameters.into(),
            done: false, result: result.into(), error: None, admitted: true,
        };
        let start = record(NodeOperation::SetApp, command::scale_step(&entry, false, "s1", "apply"), json!(null));
        assert!(start.starts() && !start.stops() && start.scale_id() == Some("s1") && !start.scale_cleanup());
        assert!(start.changes_entry("gpu", "model-a") && !start.changes_entry("cpu", "model-a"));
        let stop = record(NodeOperation::SetApp, command::clean_up(&entry), json!({"cleaned": true}));
        assert!(stop.stops() && stop.scale_cleanup() && stop.cleaned());
        let remove = record(NodeOperation::App, command::with(command::app("ns", "team", "model"), &command::remove()),
            json!({"removed": ["model-a"]}));
        assert_eq!(remove.removal(), Some(("ns", "model")));
        assert!(remove.removes_app("model") && !remove.removes_app("other"));
        assert_eq!(remove.removed().collect::<Vec<_>>(), ["model-a"]);
        let create = record(NodeOperation::App, command::with(command::app("ns", "team", "model"), &command::create(&entry)), json!(null));
        assert_eq!(create.created().map(Entry::name), Some("model-a"));
        assert_eq!(create.removal(), None);
        let set = record(NodeOperation::App, command::with(command::entry("model-a"), &command::set(json!({"disabled": true}))),
            json!({"updated": ["model-a"]}));
        assert_eq!(set.changed_entry(), "model-a");
        assert!(set.updated("model-a") && !set.updated("model-b"));
        let job = record(NodeOperation::CancelJob, command::job("j1", "l1"), json!(null));
        assert_eq!((job.job_id(), job.lease()), (Some("j1"), "l1"));
        assert_eq!(job.pod(), None);
        let pod = record(NodeOperation::SetPod, command::set_pod("agents", "a1", "r", &json!({}), &json!({"cpus": 0}),
            &json!({"env": {"K": "V"}}), "running"), json!(null));
        assert_eq!((pod.pod(), pod.desired()), (Some(("agents", "a1")), "running"));
        assert_eq!(pod.parameters["env"], json!({"K": "V"}));
    }
}
