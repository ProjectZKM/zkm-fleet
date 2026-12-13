//! A namespace's owner sets a native app's policy with its own token; the
//! scheduler then activates it and launches every replica generation itself.
//! The stock gateway is a double that hands each create to the compute
//! extension, as the gateway's compute driver call does.
use super::*;
use crate::openshell::{ExecGateway, ExecOutput};
use trusted_shim::rail::Error;

#[derive(Default)]
struct Stock {
    controller: Mutex<Option<Arc<WorkloadController>>>,
    creates: Mutex<Vec<(String, String)>>,
    execs: Mutex<Vec<(String, Vec<String>)>>,
}
#[async_trait::async_trait]
impl ExecGateway for Stock {
    async fn exec(&self, start: protocol::ExecSandboxRequest, stdin: Vec<u8>) -> trusted_shim::rail::Result<ExecOutput> {
        self.execs.lock().unwrap().push((start.sandbox, start.command));
        Ok(ExecOutput { stdout: stdin, stderr: vec![], exit_code: 0 })
    }
    async fn create(&self, workspace: &str, request: protocol::CreateSandboxRequest) -> trusted_shim::rail::Result<()> {
        use compute_driver_server::ComputeDriver;
        self.creates.lock().unwrap().push((workspace.into(), request.name.clone()));
        let c = self.controller.lock().unwrap().clone().unwrap();
        let sandbox = DriverSandbox {
            id: format!("id-{}", request.name),
            name: request.name,
            workspace: workspace.into(),
            spec: Some(DriverSandboxSpec {
                command: vec!["/bin/true".into()],
                policy: Some(SandboxPolicy::default()),
                sandbox_token: "synthetic-native-token".into(),
                launch_authentication: b"synthetic-native-credentials".to_vec(),
                template: Some(DriverSandboxTemplate {
                    image: "runner:1".into(),
                    resources: Some(DriverResourceRequirements {
                        cpu_limit: "2000m".into(),
                        memory_limit: "134217728".into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        crate::openshell::Compute(c)
            .create_sandbox(NativeRequest::new(CreateSandboxRequest { sandbox: Some(sandbox) }))
            .await
            .map(|_| ())
            .map_err(|_| Error::Rejected)
    }
}

async fn call(c: &Arc<WorkloadController>, path: &str, token: &str, method: &str, body: Value) -> Response {
    scale_call(c.clone(), token, method, path, body).await
}

/// A refusal's JSON answer.
async fn answer(r: Response) -> Value {
    assert_eq!(r.status(), 403);
    serde_json::from_slice(&axum::body::to_bytes(r.into_body(), 1 << 20).await.unwrap()).unwrap()
}

/// The owner's view of the app's policy, once `done` holds.
async fn until(c: &Arc<WorkloadController>, token: &str, path: &str, done: impl Fn(&Value) -> bool) -> Value {
    let mut last = Value::Null;
    let waited = tokio::time::timeout(Duration::from_secs(40), async {
        loop {
            last = json_body(scale_call(c.clone(), token, "GET", path, Value::Null).await).await;
            if done(&last) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await
        }
    })
    .await;
    assert!(waited.is_ok(), "{last}");
    last
}

async fn owner_launches(driver: &str) {
    let native = SandboxPolicy::default();
    let hash = trusted_shim::openshell_gateway::deterministic_policy_hash(&native);
    let (dir, c, mut report, mut policy, request) = policy_setup_with_inventory("openshell", |report| {
        if driver != "openshell" {
            report.apps[0]["runtime"]["driver"] = json!(driver);
            report.apps[0]["access_policy_sha256"] = json!(hash);
            report.apps[0]["services"] = json!(["http"]);
            report.apps[0]["container_port"] = json!(8090);
            report.apps[0]["health_path"] = json!("/health");
            report.runtime_capabilities.push("shim-openshell-access-v1".into());
        }
    })
    .await;
    for module in policy.modules.values_mut() {
        // It admits the launch, and of the owner's commands `/bin/cat`, and `/bin/sh` once bob
        // approved it with another credential than the sender's.
        *module = module.replace(
            "{input.operation == \"read\"}",
            r#"{input.operation == "runtime.create"}
decision := {"decision":"allow","reason_codes":[]} if {
	input.operation == "exec"
	input.resource == "model-0"
	input.principal == "alice"
	input.parameters.command[0] == "/bin/cat"
}
decision := {"decision":"approval_required","reason_codes":["needs_approval"]} if {
	input.operation == "exec"
	input.parameters.command[0] == "/bin/sh"
	not input.parameters.approval
}
decision := {"decision":"allow","reason_codes":[]} if {
	input.operation == "exec"
	input.parameters.command[0] == "/bin/sh"
	input.parameters.approval.approver == "bob"
	input.parameters.approval.independent
}"#,
        );
    }
    policy.policy.sha256 = policy_digest(&policy).unwrap();
    let ns = request.execution.namespace.clone();
    let network = Arc::new(Network::default());
    network.done.store(true, Ordering::SeqCst);
    let stock = Arc::new(Stock::default());
    let mut c = Arc::try_unwrap(c).ok().unwrap();
    let p = Arc::get_mut(c.policy.as_mut().unwrap()).unwrap();
    p.test_network(network.clone());
    p.openshell = Some(Arc::new(
        crate::openshell::Launches::open(&dir.path().join("launches"), admission()).unwrap().with_control(stock.clone()),
    ));
    let c = Arc::new(c);
    *stock.controller.lock().unwrap() = Some(c.clone());

    let owner = user_token(&c, &ns, 7, "scope=default", true).await;
    let path = format!("/apps/model/policy?namespace={ns}");
    let body = json!({"policy": policy, "context": {"tenant": ns}, "principal": "alice", "cost": 1,
        "native_policy_base64": STANDARD.encode(native.encode_to_vec())});
    assert_eq!(call(&c, &path, &owner, "GET", Value::Null).await.status(), 404);
    // Only the app's owner sets it: not a node's credential, nor another tag's token, which sees no such app.
    assert_eq!(call(&c, &path, "cluster", "PUT", body.clone()).await.status(), 401);
    let other = user_token(&c, &ns, 8, "scope=other", true).await;
    assert_eq!(call(&c, &path, &other, "PUT", body.clone()).await.status(), 404);
    for (key, wrong) in [("cost", json!(0)), ("principal", json!("")), ("context", json!([])),
        ("native_policy_base64", json!("not base64")), ("state_root", json!("short"))] {
        let mut invalid = body.clone();
        invalid[key] = wrong;
        assert_eq!(call(&c, &path, &owner, "PUT", invalid).await.status(), 400, "{key}");
    }
    let mut undigested = body.clone();
    undigested["policy"]["policy"]["sha256"] = json!("0".repeat(64));
    assert_eq!(call(&c, &path, &owner, "PUT", undigested).await.status(), 400);
    if driver != "openshell" {
        // The entry admits exactly the access rules its `access_policy_sha256` names.
        let mut rules = body.clone();
        rules["native_policy_base64"] = json!(STANDARD.encode(SandboxPolicy { version: 1, ..Default::default() }.encode_to_vec()));
        assert_eq!(call(&c, &path, &owner, "PUT", rules).await.status(), 400);
    }
    // Only a stored change is proved: a refused one is not.
    assert!(network.changes.lock().unwrap().is_empty());
    let set = json_body(call(&c, &path, &owner, "PUT", body.clone()).await).await;
    assert_eq!(*network.changes.lock().unwrap(), vec![("model".to_owned(), false, true)]);
    assert_eq!(set["policy"], json!(policy.policy));
    assert_eq!((set["budget"].as_str(), set["native_policy_sha256"].as_str()), (Some(crate::openshell::budget(&ns).as_str()), Some(hash.as_str())));
    // Neither the policy's rules and data nor its context come back.
    assert!(set.get("context").is_none() && set["policy"].get("modules").is_none());

    let worker = tokio::spawn(crate::openshell::launch_loop(c.clone()));
    // Without a budget for the namespace the ledger takes no activation, and nothing is submitted.
    let refused = until(&c, &owner, &path, |v| v["launches"][0]["error"].is_string()).await;
    assert!(refused["launches"][0]["error"].as_str().unwrap().contains("policy budget"), "{refused}");
    assert_eq!(refused["launches"][0]["phase"], "pending");
    assert!(stock.creates.lock().unwrap().is_empty());
    json_body(admin(&c, "PUT", "/policy/budgets", json!({"name": crate::openshell::budget(&ns), "allowance": 4})).await).await;

    let delivered = until(&c, &owner, &path, |v| v["launches"][0]["phase"] == "delivered").await;
    assert_eq!((delivered["launches"][0]["generation"].as_u64(), delivered["launches"][0]["allocation_id"].as_str()), (Some(1), Some("model-0")));
    assert_eq!(network.submitted.load(Ordering::SeqCst), 1);
    let name = trusted_shim::openshell_gateway::GatewayLaunch::execution_name(&request.execution).unwrap();
    let workspace = trusted_shim::openshell_gateway::workspace_name(&ns);
    assert_eq!(*stock.creates.lock().unwrap(), vec![(workspace.clone(), name.clone())]);
    let (active, context, _) = c.policy.as_ref().unwrap().ledger.authority_snapshot(&request.execution).unwrap();
    assert_eq!((active.policy, context), (policy.policy.clone(), json!({"tenant": ns})));
    assert_eq!(c.deliveries.offers("gpu").len(), 1);

    // The node reports the sandbox it created: the gateway's create returns.
    let observed = DriverSandbox {
        id: format!("id-{name}"),
        name: name.clone(),
        workspace: workspace.clone(),
        status: Some(DriverSandboxStatus {
            instance_id: "native-instance".into(),
            conditions: vec![DriverCondition { r#type: "Ready".into(), status: "True".into(), ..Default::default() }],
            ..Default::default()
        }),
        ..Default::default()
    };
    report.runtime_instances[0].native_observation_base64 = Some(STANDARD.encode(observed.encode_to_vec()));
    c.report("gpu", "session", report.clone()).await.unwrap();
    until(&c, &owner, &path, |v| v["launches"][0]["phase"] == "created" && v["launches"][0]["error"].is_null()).await;

    // The owner's exec is the policy's decision on that command, and each allowed one draws on the budget.
    let exec = format!("/apps/model/exec?namespace={ns}");
    let command = |program: &str| json!({"command": [program, "-"], "stdin": STANDARD.encode("in"), "timeout_seconds": 5});
    assert_eq!(call(&c, &exec, "cluster", "POST", command("/bin/cat")).await.status(), 401);
    assert_eq!(call(&c, &exec, &other, "POST", command("/bin/cat")).await.status(), 404);
    assert_eq!(call(&c, &exec, &owner, "GET", Value::Null).await.status(), 405);
    assert_eq!(call(&c, &exec, &owner, "POST", json!({"command": [], "timeout_seconds": 5})).await.status(), 400);
    assert_eq!(call(&c, &format!("{exec}&replica=model-1"), &owner, "POST", command("/bin/cat")).await.status(), 409);
    let denied = call(&c, &exec, &owner, "POST", command("/bin/rm")).await;
    assert_eq!(denied.status(), 403);
    assert!(stock.execs.lock().unwrap().is_empty());
    let ran = json_body(call(&c, &format!("{exec}&replica=model-0"), &owner, "POST", command("/bin/cat")).await).await;
    assert_eq!((ran["stdout"].as_str(), ran["exit_code"].as_i64(), ran["decision"]["decision"].as_str()),
        (Some(STANDARD.encode("in").as_str()), Some(0), Some("allow")), "{ran}");
    assert_eq!(ran["decision"]["policy"], json!(policy.policy));
    assert_eq!(*stock.execs.lock().unwrap(), vec![(name.clone(), vec!["/bin/cat".to_owned(), "-".to_owned()])]);
    // Its grant is consumed, and its proof is queued under the decision's job.
    let job = ran["decision"]["job_id"].as_str().unwrap();
    assert_eq!(json_body(admin(&c, "GET", &format!("/policy/preflight/{job}"), json!({})).await).await["receipt_state"], "queued");

    // `/bin/sh` needs an approval: the policy's answer opens a request, and nothing runs.
    let ask = || async { answer(call(&c, &exec, &owner, "POST", command("/bin/sh")).await).await };
    let asked = ask().await;
    assert_eq!((asked["decision"]["decision"].as_str(), &asked["decision"]["reason_codes"]),
        (Some("approval_required"), &json!(["needs_approval"])), "{asked}");
    assert_eq!(asked["approval"]["id"], asked["decision"]["job_id"]);
    let paths = |asked: &Value| {
        let id = asked["approval"]["id"].as_str().unwrap();
        (format!("/apps/model/approvals/{id}?namespace={ns}"), format!("{exec}&approval={id}"))
    };
    let (approval, unused) = paths(&asked);
    let approvals = format!("/apps/model/approvals?namespace={ns}");
    let listed = json_body(call(&c, &approvals, &owner, "GET", Value::Null).await).await;
    assert_eq!(listed["approvals"].as_array().unwrap().len(), 1);
    assert_eq!((&listed["approvals"][0]["id"], listed["approvals"][0]["state"].as_str(), &listed["approvals"][0]["parameters"]["command"]),
        (&asked["approval"]["id"], Some("pending"), &json!(["/bin/sh", "-"])));
    assert_eq!(call(&c, &approvals, &other, "GET", Value::Null).await.status(), 404);
    let approve = |approve: bool| json!({"approver": "bob", "approve": approve});
    assert_eq!(call(&c, &approval, "cluster", "POST", approve(true)).await.status(), 401);
    assert_eq!(call(&c, &approval, &other, "POST", approve(true)).await.status(), 404);
    assert_eq!(call(&c, &approval, &owner, "POST", json!({"approver": "", "approve": true})).await.status(), 400);
    assert_eq!(call(&c, &format!("/apps/model/approvals/exec-none?namespace={ns}"), &owner, "POST", approve(true)).await.status(), 404);
    // Unapproved, it admits nothing.
    assert_eq!(call(&c, &unused, &owner, "POST", command("/bin/sh")).await.status(), 409);
    // The sender's own approval is recorded as such, and this policy does not take it.
    let own = json_body(call(&c, &approval, &owner, "POST", approve(true)).await).await;
    assert_eq!((own["state"].as_str(), own["independent"].as_bool(), own["approver"].as_str()), (Some("approved"), Some(false), Some("bob")));
    assert_eq!(call(&c, &approval, &owner, "POST", approve(false)).await.status(), 409);
    let own = answer(call(&c, &unused, &owner, "POST", command("/bin/sh")).await).await;
    assert_eq!((own["decision"]["decision"].as_str(), own["approval"].is_null()), (Some("deny"), true), "{own}");
    // Another credential's approval admits exactly that exec, once: the policy decides it afresh.
    let (approval, approved) = paths(&ask().await);
    let other_credential = json_body(call(&c, &approval, "admin", "POST", approve(true)).await).await;
    assert_eq!((other_credential["state"].as_str(), other_credential["independent"].as_bool()), (Some("approved"), Some(true)));
    let another = json!({"command": ["/bin/sh", "-c"], "stdin": STANDARD.encode("in"), "timeout_seconds": 5});
    assert_eq!(call(&c, &approved, &owner, "POST", another).await.status(), 409);
    assert_eq!(stock.execs.lock().unwrap().len(), 1);
    let ran = json_body(call(&c, &approved, &owner, "POST", command("/bin/sh")).await).await;
    assert_eq!(ran["decision"]["decision"], "allow", "{ran}");
    assert_eq!(stock.execs.lock().unwrap().last().unwrap().1, vec!["/bin/sh".to_owned(), "-".to_owned()]);
    assert_eq!(call(&c, &approved, &owner, "POST", command("/bin/sh")).await.status(), 409);
    // A refused request admits nothing.
    let (approval, refusal) = paths(&ask().await);
    assert_eq!(json_body(call(&c, &approval, "admin", "POST", approve(false)).await).await["state"], "refused");
    assert_eq!(call(&c, &refusal, &owner, "POST", command("/bin/sh")).await.status(), 409);
    assert_eq!(stock.execs.lock().unwrap().len(), 2);
    let listed = json_body(call(&c, &approvals, &owner, "GET", Value::Null).await).await;
    let mut states: Vec<_> = listed["approvals"].as_array().unwrap().iter().map(|a| a["state"].as_str().unwrap()).collect();
    states.sort();
    assert_eq!(states, ["approved", "refused", "used"]);
    // They are stored: a scheduler that starts again has them.
    assert_eq!(std::fs::read_dir(dir.path().join("launches/approvals")).unwrap().count(), 3);

    // A restart is a new generation of the same replica: the same policy, a new activation and proof.
    report.runtime_instances[0].execution.generation = 2;
    report.runtime_instances[0].execution.lease_id = "lease-2".into();
    report.runtime_instances[0].native_observation_base64 = None;
    c.report("gpu", "session", report.clone()).await.unwrap();
    until(&c, &owner, &path, |v| v["launches"][0]["generation"] == 2 && v["launches"][0]["phase"] == "delivered").await;
    assert_eq!(network.submitted.load(Ordering::SeqCst), 2);
    let second = crate::policy_gateway::identity(report.runtime_instances[0].execution.clone());
    assert_eq!(c.policy.as_ref().unwrap().ledger.authority_snapshot(&second).unwrap().0.policy, policy.policy);
    let creates = stock.creates.lock().unwrap().clone();
    assert_eq!(creates.len(), 2);
    assert_ne!(creates[0].1, creates[1].1);
    // An approval is for its generation.
    assert_eq!(call(&c, &unused, &owner, "POST", command("/bin/sh")).await.status(), 409);
    // The budget's 4 are spent on two launches and two execs: the next allow is refused, and nothing runs.
    until(&c, &owner, &path, |v| v["launches"][0]["generation"] == 2 && v["launches"][0]["phase"] == "delivered").await;
    report.runtime_instances[0].native_observation_base64 = Some(STANDARD.encode(DriverSandbox {
        id: format!("id-{}", creates[1].1), name: creates[1].1.clone(), ..observed
    }.encode_to_vec()));
    c.report("gpu", "session", report.clone()).await.unwrap();
    until(&c, &owner, &path, |v| v["launches"][0]["phase"] == "created").await;
    assert_eq!(call(&c, &exec, &owner, "POST", command("/bin/cat")).await.status(), 409);
    assert_eq!(stock.execs.lock().unwrap().len(), 2);

    assert_eq!(call(&c, &path, &owner, "DELETE", Value::Null).await.status(), 200);
    assert_eq!(network.changes.lock().unwrap().last(), Some(&("model".to_owned(), true, false)));
    assert_eq!(call(&c, &path, &owner, "GET", Value::Null).await.status(), 404);
    worker.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_owner_sets_a_policy_and_the_scheduler_launches_each_generation_with_it() {
    owner_launches("openshell").await;
    owner_launches("docker").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_owner_creates_a_native_app_with_its_policy_in_one_request() {
    let (dir, c, _, policy, request) = policy_setup_with_inventory("openshell", |_| {}).await;
    let ns = request.execution.namespace.clone();
    let native = SandboxPolicy::default();
    let hash = trusted_shim::openshell_gateway::deterministic_policy_hash(&native);
    let owner = user_token(&c, &ns, 7, "scope=default", true).await;
    let app = |name: &str| json!({"name": name, "spec": {"image": "runner:1", "command": ["/bin/true"], "cpus": 1, "gpus": 0, "memory_gb": 0.125},
        "policy": {"policy": policy, "context": {}, "principal": "alice", "cost": 1,
            "native_policy_base64": STANDARD.encode(native.encode_to_vec())}});
    // A scheduler without the compute extension has nothing to launch a policy with.
    assert_eq!(scale_call(c.clone(), &owner, "POST", "/apps", app("agent")).await.status(), 400);
    let mut c = Arc::try_unwrap(c).ok().unwrap();
    let p = Arc::get_mut(c.policy.as_mut().unwrap()).unwrap();
    p.test_network(Arc::new(Network::default()));
    p.openshell = Some(Arc::new(
        crate::openshell::Launches::open(&dir.path().join("launches"), admission()).unwrap().with_control(Arc::new(Stock::default())),
    ));
    let c = Arc::new(c);
    let mut invalid = app("agent");
    invalid["policy"]["cost"] = json!(0);
    assert_eq!(scale_call(c.clone(), &owner, "POST", "/apps", invalid).await.status(), 400);
    let created = scale_call(c.clone(), &owner, "POST", "/apps", app("agent")).await;
    assert_eq!(created.status(), 201);
    // The policy selects the native path: the entry admits exactly its native rules.
    let view = json_body(scale_call(c.clone(), &owner, "GET", &format!("/apps/agent?namespace={ns}"), Value::Null).await).await;
    assert_eq!(view["spec"]["access_policy_sha256"], json!(hash), "{view}");
    let path = format!("/apps/agent/policy?namespace={ns}");
    let set = json_body(call(&c, &path, &owner, "GET", Value::Null).await).await;
    assert_eq!((set["policy"].clone(), set["launches"].clone()), (json!(policy.policy), json!([])));
    // It is stored: a scheduler that starts again reads it back.
    assert!(crate::openshell::Launches::open(&dir.path().join("launches"), admission()).unwrap().test_selected(&ns, "agent"));
    // The policy goes with its app.
    assert_eq!(scale_call(c.clone(), &owner, "DELETE", &format!("/apps/agent?namespace={ns}"), Value::Null).await.status(), 200);
    assert_eq!(std::fs::read_dir(dir.path().join("launches/selections")).unwrap().count(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_app_with_pods_takes_a_policy_as_its_next_revision_which_its_pods_move_to() {
    use super::super::pod_lifecycle::pods_node;
    let (dir, c, _, policy, request) = policy_setup_with_inventory("docker", |_| {}).await;
    let ns = request.execution.namespace.clone();
    let mut c = Arc::try_unwrap(c).ok().unwrap();
    let p = Arc::get_mut(c.policy.as_mut().unwrap()).unwrap();
    p.test_network(Arc::new(Network::default()));
    p.openshell = Some(Arc::new(
        crate::openshell::Launches::open(&dir.path().join("launches"), admission()).unwrap().with_control(Arc::new(Stock::default())),
    ));
    let c = Arc::new(c);
    let mut node = pods_node(&ns);
    node.runtime_capabilities.push("shim-network-v1".into());
    c.report("agents-node", "session", node.clone()).await.unwrap();
    let admin = |method: &'static str, path: String, body: Value| {
        let c = c.clone();
        async move {
            let r = scale_call(c, "admin", method, &path, body).await;
            let status = r.status();
            let bytes = axum::body::to_bytes(r.into_body(), 1 << 20).await.unwrap();
            // A refusal is its reason in plain text.
            (status, serde_json::from_slice(&bytes).unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into())))
        }
    };
    let (status, app) = admin("POST", format!("/apps?namespace={ns}"), json!({"name":"agents","spec":bound_spec()})).await;
    assert_eq!(status, StatusCode::CREATED, "{app}");
    let pod_path = |key: &str| format!("/apps/agents/pods/{key}?namespace={ns}");
    assert_eq!(admin("PUT", pod_path("a1"), json!({"shape":"small"})).await.0, StatusCode::CREATED);
    // It has run unbound: its disk is its Docker allocation's.
    c.inner.lock().pods.get_mut("agents.a1").unwrap().disk_owner = Some((json!("1000:1000"), json!("/home/agent")));
    let (_, before) = admin("GET", pod_path("a1"), Value::Null).await;
    assert_eq!((&before["bound"], &before["latest"]), (&json!(false), &json!(true)), "{before}");

    let runs_as = |user: &str| {
        let native = SandboxPolicy {
            process: Some(protocol::sandbox::v1::ProcessPolicy { run_as_user: user.into(), run_as_group: user.into() }),
            ..Default::default()
        };
        (json!({"policy": policy, "context": {}, "principal": "alice", "cost": 1,
            "native_policy_base64": STANDARD.encode(native.encode_to_vec())}),
            trusted_shim::openshell_gateway::deterministic_policy_hash(&native))
    };
    let path = format!("/apps/agents/policy?namespace={ns}");
    let (body, hash) = runs_as("1000");
    // Its pods' node must launch them bound and hand the disk of one that ran unbound over.
    let (status, refused) = admin("PUT", path.clone(), body.clone()).await;
    assert_eq!(status, StatusCode::CONFLICT, "{refused}");
    for cap in ["shim-openshell-access-v1", "shim-openshell-services-v1", fleet_proto::workload::POD_NATIVE_DISKS_CAPABILITY,
        fleet_proto::workload::POD_DISK_ADOPTION_CAPABILITY] {
        assert!(refused.as_str().unwrap().contains(&format!("agents-node, which holds its pods, lacks")), "{refused}");
        assert!(refused.as_str().unwrap().contains(cap), "{cap}: {refused}");
        node.runtime_capabilities.push(cap.into());
    }
    c.report("agents-node", "session", node.clone()).await.unwrap();
    // Its policy runs each pod as the user its disk is theirs.
    let (status, refused) = admin("PUT", path.clone(), runs_as("10000").0).await;
    assert_eq!(status, StatusCode::CONFLICT, "{refused}");
    assert!(refused.as_str().unwrap().contains("pod a1 runs as \"1000:1000\""), "{refused}");
    assert!(admin("GET", path.clone(), Value::Null).await.0 == StatusCode::NOT_FOUND, "nothing was stored");

    let (status, set) = admin("PUT", path.clone(), body.clone()).await;
    assert_eq!(status, StatusCode::OK, "{set}");
    let (_, view) = admin("GET", format!("/apps/agents?namespace={ns}"), Value::Null).await;
    assert_eq!(view["spec"]["access_policy_sha256"], json!(hash), "{view}");
    // The running pod keeps its revision until it starts on the latest; a new pod is bound at once.
    let (_, a1) = admin("GET", pod_path("a1"), Value::Null).await;
    assert_eq!((&a1["bound"], &a1["latest"], &a1["revision"]), (&json!(false), &json!(false), &before["revision"]), "{a1}");
    let (status, a2) = admin("PUT", pod_path("a2"), json!({"shape":"small"})).await;
    assert_eq!((status, &a2["bound"], &a2["latest"]), (StatusCode::CREATED, &json!(true), &json!(true)), "{a2}");
    // The same policy again changes nothing.
    assert_eq!(admin("PUT", path.clone(), body).await.0, StatusCode::OK);
    let (_, again) = admin("GET", format!("/apps/agents?namespace={ns}"), Value::Null).await;
    assert_eq!(again["spec"], view["spec"]);

    // A pod under the policy keeps it: its disk is the native driver's now.
    let (status, refused) = admin("DELETE", path.clone(), Value::Null).await;
    assert_eq!(status, StatusCode::CONFLICT, "{refused}");
    assert!(refused.as_str().unwrap().contains("pods a2 run under the policy"), "{refused}");
    c.inner.lock().pods.remove("agents.a2");
    assert_eq!(admin("DELETE", path.clone(), Value::Null).await.0, StatusCode::OK);
    let (_, view) = admin("GET", format!("/apps/agents?namespace={ns}"), Value::Null).await;
    assert!(view["spec"]["access_policy_sha256"].is_null(), "its next revision is unbound: {view}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pod_chooses_bound() {
    use super::super::pod_lifecycle::pods_node;
    let (dir, c, _, policy, request) = policy_setup_with_inventory("docker", |_| {}).await;
    let ns = request.execution.namespace.clone();
    let mut c = Arc::try_unwrap(c).ok().unwrap();
    let p = Arc::get_mut(c.policy.as_mut().unwrap()).unwrap();
    p.test_network(Arc::new(Network::default()));
    p.openshell = Some(Arc::new(
        crate::openshell::Launches::open(&dir.path().join("launches"), admission()).unwrap().with_control(Arc::new(Stock::default())),
    ));
    let c = Arc::new(c);
    let mut node = pods_node(&ns);
    node.runtime_capabilities.push("shim-network-v1".into());
    node.runtime_capabilities.extend(["shim-openshell-access-v1", "shim-openshell-provisioning-v1", "shim-openshell-services-v1",
        fleet_proto::workload::POD_NATIVE_DISKS_CAPABILITY, fleet_proto::workload::POD_DISK_ADOPTION_CAPABILITY].map(String::from));
    c.report("agents-node", "session", node.clone()).await.unwrap();
    let admin = |method: &'static str, path: String, body: Value| {
        let c = c.clone();
        async move {
            let r = scale_call(c, "admin", method, &path, body).await;
            let status = r.status();
            let bytes = axum::body::to_bytes(r.into_body(), 1 << 20).await.unwrap();
            (status, serde_json::from_slice(&bytes).unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into())))
        }
    };
    assert_eq!(admin("POST", format!("/apps?namespace={ns}"), json!({"name":"agents","spec":bound_spec()})).await.0, StatusCode::CREATED);
    let pod_path = |key: &str| format!("/apps/agents/pods/{key}?namespace={ns}");
    // Bound needs a policy to be bound to.
    let (status, refused) = admin("PUT", pod_path("a1"), json!({"shape":"small","bound":true})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{refused}");
    // A pod that stays unbound may run as another user, and its disk is its own.
    let (status, other) = admin("PUT", pod_path("other"), json!({"shape":"small","user":"10000:10000","bound":false})).await;
    assert_eq!((status, &other["bound"]), (StatusCode::CREATED, &json!(false)), "{other}");
    c.inner.lock().pods.get_mut("agents.other").unwrap().disk_owner = Some((json!("10000:10000"), json!("/home/agent")));

    let native = SandboxPolicy {
        process: Some(protocol::sandbox::v1::ProcessPolicy { run_as_user: "1000".into(), run_as_group: "1000".into() }),
        ..Default::default()
    };
    let body = json!({"policy": policy, "context": {}, "principal": "alice", "cost": 1,
        "native_policy_base64": STANDARD.encode(native.encode_to_vec())});
    // Only bound pods run as the policy's user.
    let (status, set) = admin("PUT", format!("/apps/agents/policy?namespace={ns}"), body).await;
    assert_eq!(status, StatusCode::OK, "{set}");

    // A new pod follows its app, or chooses.
    let (_, follows) = admin("PUT", pod_path("follows"), json!({"shape":"small"})).await;
    assert_eq!(follows["bound"], json!(true), "{follows}");
    let (status, unbound) = admin("PUT", pod_path("unbound"), json!({"shape":"small","bound":false,"workdir":"/srv"})).await;
    assert_eq!((status, &unbound["bound"], &unbound["latest"], &unbound["launch"]["bound"]),
        (StatusCode::CREATED, &json!(false), &json!(true), &json!(false)), "{unbound}");
    // Its effective template has no policy: the node launches it on shim Docker.
    let template = c.inner.lock().revisions.values().find(|r| r.template["access_policy_sha256"].is_string()).unwrap().template.clone();
    let launch = c.inner.lock().pods["agents.unbound"].launch.clone();
    let effective = fleet_proto::workload::pod_effective(&template, &launch);
    assert!(effective["access_policy_sha256"].is_null() && effective.get("bound").is_none(), "{effective}");
    // A payload on an unbound pod would look enforced when nothing enforces it.
    let (status, refused) = admin("PUT", pod_path("unbound"), json!({"extensions":{"mandate-v2":{}}})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{refused}");
    assert!(refused.as_str().unwrap().contains("unbound"), "{refused}");

    // Unbound to bound hands its disk over, which its node must do.
    c.inner.lock().pods.get_mut("agents.unbound").unwrap().disk_owner = Some((json!("1000:1000"), json!("/home/agent")));
    node.runtime_capabilities.retain(|cap| cap != fleet_proto::workload::POD_DISK_ADOPTION_CAPABILITY);
    c.report("agents-node", "session", node.clone()).await.unwrap();
    let (status, refused) = admin("PUT", pod_path("unbound"), json!({"bound":true,"workdir":null})).await;
    assert_eq!(status, StatusCode::CONFLICT, "{refused}");
    assert!(refused.as_str().unwrap().contains(fleet_proto::workload::POD_DISK_ADOPTION_CAPABILITY), "{refused}");
    node.runtime_capabilities.push(fleet_proto::workload::POD_DISK_ADOPTION_CAPABILITY.into());
    c.report("agents-node", "session", node.clone()).await.unwrap();
    let (status, bound) = admin("PUT", pod_path("unbound"), json!({"bound":true,"workdir":null})).await;
    assert_eq!((status, &bound["bound"]), (StatusCode::OK, &json!(true)), "{bound}");
    // Bound to unbound: its disk is the native driver's then.
    let (status, refused) = admin("PUT", pod_path("unbound"), json!({"bound":false})).await;
    assert_eq!(status, StatusCode::CONFLICT, "{refused}");
    // One that never started has no disk yet.
    let (status, now) = admin("PUT", pod_path("follows"), json!({"bound":false})).await;
    assert_eq!((status, &now["bound"]), (StatusCode::OK, &json!(false)), "{now}");

    // A bound pod's command and env are filled as an unbound one's: escaped braces are braces.
    let (status, set) = admin("PUT", pod_path("unbound"), json!({"command":["sh","-c","echo ${{HOME}} {name} {index}"],
        "env":{"J":"{{\"a\":1}}"}})).await;
    assert_eq!(status, StatusCode::OK, "{set}");
    c.inner.lock().pods.get_mut("agents.unbound").unwrap().desired = "running".into();
    // Its node runs the app's entry.
    let entry = { let i = c.inner.read(); i.revisions[&i.pods["agents.unbound"].revision].template.clone() };
    c.inner.lock().deployments.insert("agents-node-agents".into(),
        fleet_proto::model::v1::AppDeployment { worker: "agents-node".into(), spec: entry.into(), ..Default::default() });
    let (spec, _) = crate::workloads::policy::admitted(&c.inner.read(), "agents-node", "agents", &ns, "unbound").unwrap();
    assert_eq!(spec["command"], json!(["sh", "-c", "echo ${HOME} agents@unbound 0"]));
    assert_eq!(spec["env"]["J"], json!("{\"a\":1}"));
    // The node's own values are none of a bound launch's: refused when set, not at its start.
    let (status, refused) = admin("PUT", pod_path("unbound"), json!({"command":["run","{machine}"]})).await;
    assert_eq!(status, StatusCode::CONFLICT, "{refused}");
    assert!(refused.as_str().unwrap().contains("{machine}"), "{refused}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bound_pod_ingress_and_policy() {
    use super::super::pod_lifecycle::{agents_spec, pods_node};
    let (dir, c, _, policy, request) = policy_setup_with_inventory("docker", |_| {}).await;
    let ns = request.execution.namespace.clone();
    let mut c = Arc::try_unwrap(c).ok().unwrap();
    let p = Arc::get_mut(c.policy.as_mut().unwrap()).unwrap();
    p.test_network(Arc::new(Network::default()));
    p.openshell = Some(Arc::new(
        crate::openshell::Launches::open(&dir.path().join("launches"), admission()).unwrap().with_control(Arc::new(Stock::default())),
    ));
    let c = Arc::new(c);
    let mut node = pods_node(&ns);
    node.runtime_capabilities.push("shim-network-v1".into());
    node.runtime_capabilities.extend(["shim-openshell-access-v1", "shim-openshell-provisioning-v1", "shim-openshell-services-v1", "shim-private-env-v1", "shim-single-use-ingress-v1", "shim-openshell-ingress-v1",
        fleet_proto::workload::ISOLATION_CAPABILITY, fleet_proto::workload::POD_NATIVE_DISKS_CAPABILITY,
        fleet_proto::workload::POD_DISK_ADOPTION_CAPABILITY].map(String::from));
    c.report("agents-node", "session", node.clone()).await.unwrap();
    let admin = |method: &'static str, path: String, body: Value| {
        let c = c.clone();
        async move {
            let r = scale_call(c, "admin", method, &path, body).await;
            let status = r.status();
            let bytes = axum::body::to_bytes(r.into_body(), 1 << 20).await.unwrap();
            (status, serde_json::from_slice(&bytes).unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into())))
        }
    };
    let native = SandboxPolicy {
        process: Some(protocol::sandbox::v1::ProcessPolicy { run_as_user: "1000".into(), run_as_group: "1000".into() }),
        ..Default::default()
    };
    let body = json!({"policy": policy, "context": {}, "principal": "alice", "cost": 1,
        "native_policy_base64": STANDARD.encode(native.encode_to_vec())});
    // A chat service whose unbound pods get their token from the shim.
    let mut spec = agents_spec();
    spec["services"] = json!(["chat"]);
    spec["env"] = json!({"TOKEN": "secret"});
    spec["ingress"] = json!({"chat": {"paths": ["/v1/chat"], "methods": ["POST"], "bearer_env": "TOKEN", "single_use": true}});
    assert_eq!(admin("POST", format!("/apps?namespace={ns}"), json!({"name":"agents","spec":spec})).await.0, StatusCode::CREATED);
    let pod_path = |key: &str| format!("/apps/agents/pods/{key}?namespace={ns}");
    let (status, unbound) = admin("PUT", pod_path("unbound"), json!({"shape":"small","bound":false})).await;
    assert_eq!(status, StatusCode::CREATED, "{unbound}");
    let (status, set) = admin("PUT", format!("/apps/agents/policy?namespace={ns}"), body.clone()).await;
    assert_eq!(status, StatusCode::OK, "{set}");
    let (status, bound) = admin("PUT", pod_path("bound"), json!({"shape":"small"})).await;
    assert_eq!((status, &bound["bound"]), (StatusCode::CREATED, &json!(true)), "{bound}");
    // A bound pod's caller sends its own Authorization; an unbound one's still gets the token.
    let effective = |key: &str| {
        let i = c.inner.lock();
        let m = &i.pods[&format!("agents.{key}")];
        fleet_proto::workload::pod_effective(&i.revisions[&m.revision].template, &m.launch)
    };
    let template = c.inner.lock().apps["agents"].spec.0.clone();
    assert_eq!(template["ingress"]["chat"]["bearer_env"], json!("TOKEN"), "the app keeps it for its unbound pods");
    assert_eq!(effective("bound")["ingress"]["chat"], json!({"paths": ["/v1/chat"], "methods": ["POST"], "single_use": true}));
    assert_eq!(effective("unbound")["ingress"]["chat"]["bearer_env"], json!("TOKEN"));
    // The bound launch is one the node and shim take.
    let mut launch = effective("bound");
    launch.as_object_mut().unwrap().retain(|k, _| !["name", "namespace"].contains(&k.as_str()));
    fleet_proto::model::v1::RegisterAppRequest { name: "agents".into(), spec: launch.into(), ..Default::default() }
        .validate().unwrap();

    // An app whose pods can't launch bound is refused its policy, naming each pod.
    let mut isolated = bound_spec();
    isolated["isolation"] = json!({"read_only_root": true});
    assert_eq!(admin("POST", format!("/apps?namespace={ns}"), json!({"name":"isolated","spec":isolated})).await.0, StatusCode::CREATED);
    let (status, i1) = admin("PUT", format!("/apps/isolated/pods/i1?namespace={ns}"), json!({"shape":"small"})).await;
    assert_eq!(status, StatusCode::CREATED, "{i1}");
    assert_eq!(admin("PUT", format!("/apps/isolated/pods/i2?namespace={ns}"), json!({"shape":"small","bound":false})).await.0, StatusCode::CREATED);
    let (status, refused) = admin("PUT", format!("/apps/isolated/policy?namespace={ns}"), body).await;
    assert_eq!(status, StatusCode::CONFLICT, "{refused}");
    let refused = refused.as_str().unwrap();
    assert!(refused.contains("pod i1 can't launch policy-bound") && refused.contains("isolation"), "{refused}");
    assert!(!refused.contains("pod i2"), "an unbound pod launches as before: {refused}");
}

/// An app with pods a bound launch can run: its pods serve an application service.
fn bound_spec() -> Value {
    let mut spec = super::super::pod_lifecycle::agents_spec();
    spec["services"] = json!(["agent"]);
    spec
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bound_pod_reservation_old_entry() {
    use super::super::pod_lifecycle::pods_node;
    let (dir, c, _, policy, request) = policy_setup_with_inventory("docker", |_| {}).await;
    let ns = request.execution.namespace.clone();
    let mut c = Arc::try_unwrap(c).ok().unwrap();
    let p = Arc::get_mut(c.policy.as_mut().unwrap()).unwrap();
    p.test_network(Arc::new(Network::default()));
    p.openshell = Some(Arc::new(
        crate::openshell::Launches::open(&dir.path().join("launches"), admission()).unwrap().with_control(Arc::new(Stock::default())),
    ));
    let c = Arc::new(c);
    let mut node = pods_node(&ns);
    node.runtime_capabilities.extend(["shim-network-v1", "shim-openshell-access-v1", "shim-openshell-services-v1",
        fleet_proto::workload::POD_NATIVE_DISKS_CAPABILITY, fleet_proto::workload::POD_DISK_ADOPTION_CAPABILITY].map(String::from));
    c.report("agents-node", "session", node.clone()).await.unwrap();
    let admin = |method: &'static str, path: String, body: Value| {
        let c = c.clone();
        async move {
            let r = scale_call(c, "admin", method, &path, body).await;
            let status = r.status();
            let bytes = axum::body::to_bytes(r.into_body(), 1 << 20).await.unwrap();
            (status, serde_json::from_slice(&bytes).unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into())))
        }
    };
    assert_eq!(admin("POST", format!("/apps?namespace={ns}"), json!({"name":"agents","spec":bound_spec()})).await.0, StatusCode::CREATED);
    let pod_path = |key: &str| format!("/apps/agents/pods/{key}?namespace={ns}");
    assert_eq!(admin("PUT", pod_path("unbound"), json!({"shape":"small","bound":false})).await.0, StatusCode::CREATED);
    // Its node makes the app's entry before the app takes a policy, and keeps it.
    let create = c.inner.lock().commands.open().find(|o| o.worker == "agents-node" && o.created().is_some()).cloned().unwrap();
    let mut entry = create.created().unwrap().0.clone();
    (entry["ready"], entry["cleaned"], entry["app"]) = (json!(true), json!(true), json!("agents"));
    node.apps = vec![entry.clone().into()];
    node.results = vec![CommandResult { id: create.id.clone(), result: json!({}).into(), error: None }];
    c.report("agents-node", "session", node.clone()).await.unwrap();
    node.results.clear();
    let native = SandboxPolicy {
        process: Some(protocol::sandbox::v1::ProcessPolicy { run_as_user: "1000".into(), run_as_group: "1000".into() }),
        ..Default::default()
    };
    let body = json!({"policy": policy, "context": {}, "principal": "alice", "cost": 1,
        "native_policy_base64": STANDARD.encode(native.encode_to_vec())});
    assert_eq!(admin("PUT", format!("/apps/agents/policy?namespace={ns}"), body).await.0, StatusCode::OK);
    let (_, bound) = admin("PUT", pod_path("bound"), json!({"shape":"small"})).await;
    assert_eq!(bound["bound"], json!(true), "{bound}");
    assert!(entry["access_policy_sha256"].is_null(), "the node's entry has no policy");

    let instance = |key: &str, ready: bool, services: Value, observed: Option<&str>| json!({"entry_name":"agents","ready":ready,
        "services":services,"native_observation_base64":observed,"execution":{"namespace":ns,"workload":"agents",
        "allocation_id":key,"lease_id":"lease","generation":1,"node_id":"agents-machine"}});
    node.runtime_instances = serde_json::from_value(json!([
        // Reserved, not launched yet: no sandbox, so no observation (#224).
        instance("bound", false, json!([]), None),
        instance("unbound", true, json!(["agent"]), None),
        // Not an allocation the app has: only this one is quarantined.
        instance("Bad_Key", true, json!(["agent"]), None),
    ])).unwrap();
    c.report("agents-node", "session", node.clone()).await.unwrap();
    let report = c.inner.lock().workers["agents-node"].report.clone();
    let kept: Vec<&str> = report.runtime_instances.iter().map(|r| r.execution.allocation_id.as_str()).collect();
    assert_eq!(kept, ["bound", "unbound"]);
    assert_eq!(report.entry("agents").unwrap().0["ready"], json!(true), "its other pods stay reachable");
    // Started, the bound pod's reservation is one the scheduler launches; the unbound pod's is not.
    c.inner.lock().apps.get_mut("agents").unwrap().set_disabled(false);
    c.inner.lock().deployments.get_mut("agents-node-agents").unwrap().disabled = false;
    let (status, started) = admin("POST", format!("/apps/agents/pods/bound/start?namespace={ns}"), json!({})).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{started}");
    let reserved: Vec<String> = c.native_reservations().into_iter().map(|r| r.execution.allocation_id).collect();
    assert_eq!(reserved, ["bound"]);

    // Once launched, it reports its observation, and is kept as before.
    node.runtime_instances = serde_json::from_value(json!([instance("bound", false, json!([]), Some("eA=="))])).unwrap();
    c.report("agents-node", "session", node.clone()).await.unwrap();
    assert_eq!(c.inner.lock().workers["agents-node"].report.runtime_instances.len(), 1);
}
