//! Full HTTP administration + HTTP/2 node RPC on the same listener. The fake
//! receipt verifier isolates orchestration; production pins the Ziren verifier.
use super::*;
#[path = "openshell/mod.rs"]
mod openshell_startup;
use trusted_shim::{
    contracts::{ExecutionIdentity, PolicyRef, ProofKind, Validity},
    ledger::SqliteLedger,
    ledger_transport::{ExecutionAuthority, RemoteLedger},
    proof::{ProgramRef, ProofReceipt, ReceiptVerifier},
    rail::{rego::*, AuthorizationLedger, EvaluationRequest, PolicyBundle, RuleEngine},
};

struct TestVerifier;

#[derive(Default)]
struct PreflightNetwork {
    done: std::sync::atomic::AtomicBool,
    public: std::sync::Mutex<std::collections::BTreeMap<String, Vec<u8>>>,
}
#[async_trait::async_trait]
impl trusted_shim::proof::ProofNetwork for PreflightNetwork {
    async fn submit(
        &self,
        request: &trusted_shim::proof::ProofRequest,
    ) -> trusted_shim::Result<String> {
        let public = evaluate_witness(&request.witness).unwrap();
        assert_eq!(public, request.expected_public_values);
        self.public
            .lock()
            .unwrap()
            .insert(request.request_id.clone(), public);
        Ok(request.request_id.clone())
    }
    async fn status(&self, id: &str) -> trusted_shim::Result<trusted_shim::proof::ProofStatus> {
        Ok(if self.done.load(std::sync::atomic::Ordering::SeqCst) {
            trusted_shim::proof::ProofStatus::Complete(ProofReceipt {
                job_id: id.into(),
                encoded_receipt: self.public.lock().unwrap()[id].clone(),
            })
        } else {
            trusted_shim::proof::ProofStatus::Pending
        })
    }
}
#[async_trait::async_trait]
impl crate::openshell::OpenShellProver for PreflightNetwork {
    async fn policy_change(&self, _: &crate::openshell::PolicyChange<'_>) -> trusted_shim::Result<()> {
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn preflight_returns_before_proof_and_background_worker_preserves_execution_fences() {
    let (_dir, c, mut report, p, mut r) = policy_setup().await;
    activate(&c, &p, &r).await;
    r.action_id = "preflight-action".into();
    let body = json!({"job_id":"async-proof","request":r,"cost":1});
    assert_eq!(
        admin(&c, "POST", "/policy/preflight", body.clone())
            .await
            .status(),
        503
    );
    let n = Arc::new(PreflightNetwork::default());
    let mut c = Arc::try_unwrap(c).ok().unwrap();
    Arc::get_mut(c.policy.as_mut().unwrap())
        .unwrap()
        .test_network(n.clone());
    let c = Arc::new(c);
    let worker = tokio::spawn(c.policy.as_ref().unwrap().clone().receipt_loop());
    let response = admin(&c, "POST", "/policy/preflight", body.clone()).await;
    assert_eq!(response.headers()["cache-control"], "no-store");
    let allowed = json_body(response).await;
    assert_eq!(allowed["decision"]["decision"], "allow");
    assert_eq!(allowed["receipt_state"], "queued");
    assert!(!allowed["grant"].is_null());
    let grant: trusted_shim::rail::ExecutionGrant = trusted_shim::rail::ExecutionGrant {
        id: allowed["grant"]["id"].as_str().unwrap().into(),
        credential: serde_json::from_value(allowed["grant"]["credential"].clone()).unwrap(),
        execution: r.execution.clone(),
        request_sha256: allowed["grant"]["request_sha256"].as_str().unwrap().into(),
        validity: serde_json::from_value(allowed["grant"]["validity"].clone()).unwrap(),
    };
    let auth = credential(&c, &r, "execution").await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let router = crate::http::router(crate::http::HttpState {
        fleet: c.fleet.clone(),
        workloads: c.clone(),
    });
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let remote = RemoteLedger::connect(
        &address,
        auth["token"].as_str().unwrap(),
        r.execution.clone(),
    )
    .await
    .unwrap();
    let digest = request_digest(&r).unwrap();
    // A policy verdict cannot bypass Fleet's current node-session fence.
    report.ready = false;
    c.report("gpu", "session", report.clone()).await.unwrap();
    assert!(remote.consume(&grant, &r.execution, &digest).await.is_err());
    report.ready = true;
    c.report("gpu", "session", report).await.unwrap();
    remote.consume(&grant, &r.execution, &digest).await.unwrap();
    assert!(remote.consume(&grant, &r.execution, &digest).await.is_err());
    let pending =
        json_body(admin(&c, "GET", "/policy/preflight/async-proof", json!({})).await).await;
    assert_ne!(pending["receipt_state"], "verified");
    assert!(pending["receipt_hex"].is_null());
    n.done.store(true, std::sync::atomic::Ordering::SeqCst);
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let status =
                json_body(admin(&c, "GET", "/policy/preflight/async-proof", json!({})).await).await;
            if status["receipt_state"] == "verified" {
                assert!(!status["receipt_hex"].is_null());
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert!(remote.consume(&grant, &r.execution, &digest).await.is_err());
    assert_eq!(
        admin(&c, "POST", "/policy/preflight", body).await.status(),
        409
    );
    r.action_id = "denied".into();
    r.operation = "delete".into();
    let denied = json_body(
        admin(
            &c,
            "POST",
            "/policy/preflight",
            json!({"job_id":"deny-proof","request":r,"cost":1}),
        )
        .await,
    )
    .await;
    assert_eq!(denied["decision"]["decision"], "deny");
    assert!(denied["grant"].is_null());
    r.action_id = "startup".into();
    r.operation = "runtime.create".into();
    assert_eq!(
        admin(
            &c,
            "POST",
            "/policy/preflight",
            json!({"job_id":"startup","request":r,"cost":1})
        )
        .await
        .status(),
        400
    );
    for path in ["/policy/preflight", "/policy/preflight/async-proof"] {
        let response = serve(
            &c,
            Request::builder()
                .method(if path.ends_with("preflight") {
                    "POST"
                } else {
                    "GET"
                })
                .uri(path)
                .header("content-type", "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await;
        assert_eq!(response.status(), 401);
    }
    worker.abort();
    server.abort();
}
impl ReceiptVerifier for TestVerifier {
    fn verify(
        &self,
        _: &ProgramRef,
        receipt: &ProofReceipt,
        expected: &[u8],
    ) -> trusted_shim::Result<()> {
        if receipt.encoded_receipt == expected {
            Ok(())
        } else {
            Err(trusted_shim::Error::Untrusted)
        }
    }
}

async fn policy_setup_with_driver(
    driver: &str,
) -> (
    tempfile::TempDir,
    Arc<WorkloadController>,
    NodeReport,
    PolicyBundle,
    EvaluationRequest,
) {
    policy_setup_with_inventory(driver, |_| {}).await
}

async fn policy_setup_with_inventory(
    driver: &str,
    customize: impl FnOnce(&mut NodeReport),
) -> (
    tempfile::TempDir,
    Arc<WorkloadController>,
    NodeReport,
    PolicyBundle,
    EvaluationRequest,
) {
    let (dir, c, ns) = setup().await;
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let program = ProgramRef {
        kind: ProofKind::PolicyEvaluation,
        program_sha256: "1".repeat(64),
        verifying_key_sha256: "2".repeat(64),
    };
    let ledger = Arc::new(
        SqliteLedger::open(
            &dir.path().join("ledger.sqlite"),
            program.clone(),
            Arc::new(TestVerifier),
        )
        .unwrap(),
    );
    let mut c = Arc::try_unwrap(c).ok().unwrap();
    c.policy = Some(crate::policy_gateway::PolicyGateway::test_ledger(
        ledger, program,
    ));
    let c = Arc::new(c);
    let mut report = scale_inventory(&ns, false, false);
    report.apps[0]["runtime"] = json!({"executor":"shim","driver":driver});
    report.apps[0]["services"] = if driver == "openshell" {
        json!([])
    } else {
        json!(["control"])
    };
    if driver == "openshell" {
        report.apps[0]["command"] = json!(["/bin/true"]);
        report.apps[0]["gpus"] = json!(0);
        report.apps[0]["replicas"] = json!(1);
        report.apps[0]["memory_gb"] = json!(0.125);
        report.apps[0]["ready"] = json!(false);
    }
    report.runtime_capabilities = vec![
        "shim-openshell-provisioning-v1".into(),
        "shim-openshell-services-v1".into(),
        "shim-openshell-tcp-services-v1".into(),
        "shim-docker-v1".into(),
        "shim-network-v1".into(),
        "shim-management-v1".into(),
    ];
    let execution = ExecutionIdentity {
        namespace: ns.clone(),
        workload: "model".into(),
        allocation_id: "model-0".into(),
        lease_id: "lease".into(),
        generation: 1,
        node_id: "machine".into(),
    };
    report.runtime_instances = serde_json::from_value(
        json!([{"entry_name":"model","ready":driver != "openshell","services":report.apps[0]["services"],"execution":execution}]),
    )
    .unwrap();
    customize(&mut report);
    c.report("gpu", "session", report.clone()).await.unwrap();
    assert!(c.guard(&execution).is_ok());
    let mut policy = PolicyBundle { policy:PolicyRef { issuer:"fleet".into(),policy_id:"read".into(),version:1,sha256:String::new() },engine:engine_profile(),modules:[("p.rego".into(),"package trusted\ndefault decision := {\"decision\":\"deny\",\"reason_codes\":[]}\ndecision := {\"decision\":\"allow\",\"reason_codes\":[]} if {input.operation == \"read\"}".into())].into(),data:json!({}) };
    policy.policy.sha256 = policy_digest(&policy).unwrap();
    let time = now() as u64;
    let request = EvaluationRequest {
        state: None,
        execution,
        principal: "alice".into(),
        action_id: "read-file".into(),
        operation: "read".into(),
        resource: "workspace".into(),
        parameters: json!({}),
        context: json!({"tenant":ns}),
        previous_state_root: "0".repeat(64),
        evaluated_at_unix: time,
        validity: Validity {
            not_before: time,
            expires_at: time + 120,
        },
    };
    (dir, c, report, policy, request)
}

async fn policy_setup() -> (
    tempfile::TempDir,
    Arc<WorkloadController>,
    NodeReport,
    PolicyBundle,
    EvaluationRequest,
) {
    policy_setup_with_driver("docker").await
}

#[tokio::test(flavor = "multi_thread")]
async fn an_execution_guard_fences_invalidating_changes_but_not_readers() {
    let (_dir, c, _report, _p, r) = policy_setup().await;
    let guard = c.guard(&r.execution).unwrap();
    // Other guards and plain readers proceed while a ledger transaction runs.
    std::thread::scope(|s| s.spawn(|| assert!(c.guard(&r.execution).is_ok())).join().unwrap());
    let done = |f: Box<dyn FnOnce() + Send>| {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            f();
            tx.send(()).unwrap();
        });
        rx
    };
    // Anything that could invalidate the guard waits for it.
    let changed = done(Box::new({
        let c = c.clone();
        move || c.inner.lock().workers.get_mut("gpu").unwrap().draining = true
    }));
    let suspended = done(Box::new({
        let (fleet, ns) = (c.fleet.clone(), r.execution.namespace.clone());
        move || {
            let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            rt.block_on(fleet.suspend_namespace(&ns, true)).unwrap();
        }
    }));
    let waiting = Duration::from_millis(300);
    assert!(changed.recv_timeout(waiting).is_err());
    assert!(suspended.recv_timeout(waiting).is_err());
    // Readers are not queued behind the waiting writers.
    c.active_native_names();
    assert!(c.inner.read().workers.contains_key("gpu"));
    drop(guard);
    changed.recv_timeout(Duration::from_secs(5)).unwrap();
    suspended.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(c.guard(&r.execution).is_err());
}

#[tokio::test]
async fn native_reservation_completes_starting_before_application_readiness() {
    let (_dir,c,report,_,_) = policy_setup_with_driver("openshell").await;
    assert!(!report.apps[0]["ready"].as_bool().unwrap());
    let mut intent = c.inner.lock().deployments["gpu-model"].clone();
    let id = c.command("gpu",NodeOperation::SetApp,message::set_app(&intent.spec,false)).unwrap();
    let mut scale = scaling::new_scale(intent.spec.clone(),false);
    scale.phase = fleet_proto::model::v1::ScalePhase::Starting as i32;
    scale.start = Some(id.clone());
    scale.ready_since = Some(now()-10_000.0);
    intent.scale = Some(scale);
    {
        let mut i=c.inner.lock();
        let mut command=i.commands[&id].clone();command.done=true;command.result=json!({"ready":false,"disabled":false}).into();
        i.commands.insert(id,command);
        i.deployments.insert("gpu-model".into(),intent);
    }
    c.dispatch().await.unwrap();
    let i=c.inner.lock();
    assert!(!i.deployments["gpu-model"].disabled);
    assert_eq!(i.deployments["gpu-model"].scale.as_ref().unwrap().phase(),fleet_proto::model::v1::ScalePhase::Complete);
}

#[tokio::test]
async fn ended_worker_history_does_not_ambiguitize_live_policy_owner() {
    let (_dir,c,report,p,r) = policy_setup_with_driver("openshell").await;
    let historical = NodeSession {session:"old-session".into(), seen:now(), report:report.clone(), draining:false, ended:true};
    c.inner.lock().workers.insert("old-worker-id".into(),historical);
    activate(&c,&p,&r).await;
    c.with_runtime_delivery(&r.execution,None,None, |_| Ok(())).unwrap();
    // Two live workers for one machine must still fail closed.
    c.inner.lock().workers.get_mut("old-worker-id").unwrap().ended = false;
    assert!(c.with_runtime_delivery(&r.execution,None,None, |_| Ok(())).is_err());
    c.inner.lock().workers.get_mut("old-worker-id").unwrap().seen = 0.0;
    c.report("gpu","session",report).await.unwrap();
    c.with_runtime_delivery(&r.execution,None,None, |_| Ok(())).unwrap();
}

async fn admin(c: &Arc<WorkloadController>, method: &str, path: &str, value: Value) -> Response {
    serve(
        c,
        Request::builder()
            .method(method)
            .uri(path)
            .header("authorization", format!("Bearer {ADMIN}"))
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&value).unwrap()))
            .unwrap(),
    )
    .await
}
async fn json_body(r: Response) -> Value {
    let status = r.status();
    let bytes = axum::body::to_bytes(r.into_body(), 2 * 1024 * 1024)
        .await
        .unwrap();
    assert!(
        status.is_success(),
        "{status}: {}",
        String::from_utf8_lossy(&bytes)
    );
    serde_json::from_slice(&bytes).unwrap()
}
async fn activate(c: &Arc<WorkloadController>, p: &PolicyBundle, r: &EvaluationRequest) {
    json_body(
        admin(
            c,
            "PUT",
            "/policy/budgets",
            json!({"name":"shared","allowance":2}),
        )
        .await,
    )
    .await;
    json_body(admin(c,"POST","/policy/allocations/activate",json!({"execution":r.execution,"policy":p,"context":r.context,"previous_state_root":r.previous_state_root,"budget":"shared"})).await).await;
    let staged = json_body(
        admin(
            c,
            "POST",
            "/policy/requests",
            json!({"job_id":"proof-job","request":r,"cost":1}),
        )
        .await,
    )
    .await;
    assert_eq!(staged["request"], json!(r));
}
async fn credential(c: &Arc<WorkloadController>, r: &EvaluationRequest, permission: &str) -> Value {
    let response = admin(
        c,
        "POST",
        "/policy/credentials",
        json!({"execution":r.execution,"permission":permission,"expires_at":r.validity.expires_at}),
    )
    .await;
    assert_eq!(response.headers()["cache-control"], "no-store");
    json_body(response).await
}

#[tokio::test]
async fn precreate_policy_requires_a_durable_admitted_command_and_survives_restart() {
    let (_dir, c, mut report, p, mut r) = policy_setup().await;
    report.runtime_instances.clear();
    c.report("gpu", "session", report.clone()).await.unwrap();
    assert!(c.guard(&r.execution).is_err());
    assert_eq!(
        admin(
            &c,
            "POST",
            "/policy/allocations/prepare",
            json!(r.execution)
        )
        .await
        .status(),
        StatusCode::FORBIDDEN
    );
    let command = c
        .command(
            "gpu",
            NodeOperation::SetApp,
            message::set_app(&report.apps[0], false),
        )
        .unwrap();
    r.execution.lease_id = command.clone();
    // A queued intent without resource admission is never authorization.
    assert_eq!(
        admin(
            &c,
            "POST",
            "/policy/allocations/prepare",
            json!(r.execution)
        )
        .await
        .status(),
        StatusCode::FORBIDDEN
    );
    c.dispatch().await.unwrap();
    assert!(c.inner.lock().commands.get(&command).unwrap().admitted);
    for field in 0..6 {
        let mut e = r.execution.clone();
        match field {
            0 => e.namespace.push('x'),
            1 => e.workload.push('x'),
            2 => e.allocation_id = "model-2".into(),
            3 => e.lease_id.push('x'),
            4 => e.generation = 0,
            _ => e.node_id.push('x'),
        }
        assert!(!admin(&c, "POST", "/policy/allocations/prepare", json!(e))
            .await
            .status()
            .is_success());
    }
    json_body(
        admin(
            &c,
            "POST",
            "/policy/allocations/prepare",
            json!(r.execution),
        )
        .await,
    )
    .await;
    json_body(
        admin(
            &c,
            "POST",
            "/policy/allocations/prepare",
            json!(r.execution),
        )
        .await,
    )
    .await;
    assert!(c.guard(&r.execution).is_ok());
    let mut different = r.execution.clone();
    different.generation += 1;
    assert_eq!(
        admin(&c, "POST", "/policy/allocations/prepare", json!(different))
            .await
            .status(),
        StatusCode::CONFLICT
    );
    assert!(c.guard(&different).is_err());
    // Activation/staging/credential issuance work before a runtime exists.
    activate(&c, &p, &r).await;
    let access = credential(&c, &r, "admission_and_execution").await;
    let mut recovered = WorkloadController::new(c.fleet.clone(), c.cluster.clone()).unwrap();
    recovered.policy = c.policy.clone();
    let recovered = Arc::new(recovered);
    assert!(recovered.guard(&r.execution).is_err()); // require a fresh node session
    recovered
        .report("gpu", "restarted", report.clone())
        .await
        .unwrap();
    assert!(recovered.guard(&r.execution).is_ok());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let router = crate::http::router(crate::http::HttpState {
        fleet: recovered.fleet.clone(),
        workloads: recovered.clone(),
    });
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let client = RemoteLedger::connect(
        &address,
        access["token"].as_str().unwrap(),
        r.execution.clone(),
    )
    .await
    .unwrap();
    let decision = RegorusEngine.evaluate(&p, &r).unwrap();
    let grant = client
        .reserve(&decision, Some(&encode_public_values(&decision).unwrap()))
        .await
        .unwrap();
    recovered.inner.lock().commands.update(&command, |c| {
        c.done = true;
    });
    assert!(recovered.guard(&r.execution).is_err()); // a finished command cannot authorize absent compute
    assert!(client
        .consume(&grant, &r.execution, &grant.request_sha256)
        .await
        .is_err());
    report.runtime_instances = serde_json::from_value(json!([{
        "entry_name":"model","ready":false,"services":["control"],"execution":r.execution
    }]))
    .unwrap();
    recovered.report("gpu", "restarted", report).await.unwrap();
    assert!(recovered.guard(&r.execution).is_ok()); // exact reported ownership takes over
    client
        .consume(&grant, &r.execution, &grant.request_sha256)
        .await
        .unwrap();
    assert!(client
        .consume(&grant, &r.execution, &grant.request_sha256)
        .await
        .is_err());
    recovered
        .fleet
        .release_allocation("deployment:gpu-model")
        .await
        .unwrap();
    assert!(recovered.guard(&r.execution).is_err());
    server.abort();
}

#[tokio::test]
async fn prepared_generations_reject_parallel_launches_and_fence_old_reports() {
    let (_dir, c, mut report, _, mut r) = policy_setup().await;
    report.runtime_instances.clear();
    c.report("gpu", "session", report.clone()).await.unwrap();
    let first = c
        .command(
            "gpu",
            NodeOperation::SetApp,
            message::set_app(&report.apps[0], false),
        )
        .unwrap();
    c.dispatch().await.unwrap();
    r.execution.lease_id = first.clone();
    c.prepare_policy_execution(&r.execution).unwrap();
    let old = r.execution.clone();
    // Persist a completed command, as an acknowledged node result does.
    let finished = c
        .inner
        .lock()
        .commands
        .update(&first, |c| {
            c.done = true;
            c.clone()
        })
        .unwrap();
    c.save("commands", &first, &finished).unwrap();
    r.execution.lease_id = c
        .command(
            "gpu",
            NodeOperation::SetApp,
            message::set_app(&report.apps[0], false),
        )
        .unwrap();
    c.dispatch().await.unwrap();
    assert!(c.prepare_policy_execution(&r.execution).is_err()); // generation cannot be reused
    r.execution.generation += 1;
    c.prepare_policy_execution(&r.execution).unwrap();
    assert!(c.guard(&r.execution).is_ok());
    report.runtime_instances = serde_json::from_value(json!([{
        "entry_name":"model","ready":true,"services":["control"],"execution":old
    }]))
    .unwrap();
    c.report("gpu", "session", report).await.unwrap();
    assert!(c.guard(&old).is_err()); // late old heartbeat cannot revive authorization
    assert!(c.guard(&r.execution).is_err()); // nor hide a conflicting live instance
}

#[tokio::test]
async fn precreate_scaling_authorizes_only_the_current_admitted_start() {
    let (_dir, c, mut report, _, mut r) = policy_setup().await;
    report.runtime_instances.clear();
    c.report("gpu", "session", report.clone()).await.unwrap();
    let mut scale = scaling::new_scale(report.apps[0].0.clone(), false);
    c.inner
        .lock()
        .deployments
        .get_mut("gpu-model")
        .unwrap()
        .scale = Some(scale.clone());
    let id = c
        .command(
            "gpu",
            NodeOperation::SetApp,
            message::scale_step(&report.apps[0], false, scale.id(), "start"),
        )
        .unwrap();
    scale.start = Some(id.clone());
    scale.phase = fleet_proto::model::v1::ScalePhase::Starting as i32;
    c.inner
        .lock()
        .deployments
        .get_mut("gpu-model")
        .unwrap()
        .scale = Some(scale.clone());
    c.dispatch().await.unwrap();
    r.execution.lease_id = id;
    c.prepare_policy_execution(&r.execution).unwrap();
    assert!(c.guard(&r.execution).is_ok());
    for changed in 0..4 {
        let mut wrong = scale.clone();
        match changed {
            0 => wrong.id.push('x'),
            1 => wrong.start = Some("another-command".into()),
            2 => wrong.phase = fleet_proto::model::v1::ScalePhase::Draining as i32,
            _ => wrong.phase = fleet_proto::model::v1::ScalePhase::Failed as i32,
        }
        c.inner
            .lock()
            .deployments
            .get_mut("gpu-model")
            .unwrap()
            .scale = Some(wrong);
        assert!(c.guard(&r.execution).is_err());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn policy_gateway_shares_listener_and_fences_consumption_with_live_fleet_state() {
    let (_dir, c, report, p, r) = policy_setup().await;
    activate(&c, &p, &r).await;
    let admission = credential(&c, &r, "admission").await;
    let execution = credential(&c, &r, "execution").await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let router = crate::http::router(crate::http::HttpState {
        fleet: c.fleet.clone(),
        workloads: c.clone(),
    });
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let a = RemoteLedger::connect(
        &address,
        admission["token"].as_str().unwrap(),
        r.execution.clone(),
    )
    .await
    .unwrap();
    let e = RemoteLedger::connect(
        &address,
        execution["token"].as_str().unwrap(),
        r.execution.clone(),
    )
    .await
    .unwrap();
    let decision = RegorusEngine.evaluate(&p, &r).unwrap();
    let proof = encode_public_values(&decision).unwrap();
    assert!(e.reserve(&decision, Some(&proof)).await.is_err());
    assert!(a.reserve(&decision, Some(b"forged")).await.is_err());
    let grant = a.reserve(&decision, Some(&proof)).await.unwrap();
    assert!(a
        .consume(&grant, &r.execution, &grant.request_sha256)
        .await
        .is_err());
    // Every live fence is checked again after successful proof verification.
    c.fleet
        .suspend_namespace(&r.execution.namespace, true)
        .await
        .unwrap();
    assert!(e
        .consume(&grant, &r.execution, &grant.request_sha256)
        .await
        .is_err());
    c.fleet
        .suspend_namespace(&r.execution.namespace, false)
        .await
        .unwrap();
    c.inner.lock().workers.get_mut("gpu").unwrap().seen = now() - 120.0;
    assert!(e
        .consume(&grant, &r.execution, &grant.request_sha256)
        .await
        .is_err());
    c.report("gpu", "session", report.clone()).await.unwrap();
    c.end_session("gpu", "session");
    assert!(e
        .consume(&grant, &r.execution, &grant.request_sha256)
        .await
        .is_err());
    c.report("gpu", "replacement", report.clone())
        .await
        .unwrap();
    // Rotating credentials must not reset the proof budget or consume the grant.
    json_body(
        admin(
            &c,
            "DELETE",
            &format!("/policy/credentials/{}", execution["id"].as_str().unwrap()),
            json!({}),
        )
        .await,
    )
    .await;
    assert!(e
        .consume(&grant, &r.execution, &grant.request_sha256)
        .await
        .is_err());
    let execution = credential(&c, &r, "execution").await;
    let e = RemoteLedger::connect(
        &address,
        execution["token"].as_str().unwrap(),
        r.execution.clone(),
    )
    .await
    .unwrap();
    e.consume(&grant, &r.execution, &grant.request_sha256)
        .await
        .unwrap();
    assert!(e
        .consume(&grant, &r.execution, &grant.request_sha256)
        .await
        .is_err());
    c.fleet
        .release_job(&r.execution.namespace, "deployment:gpu-model")
        .await
        .unwrap();
    assert!(c.guard(&r.execution).is_err());
    server.abort();
}

#[tokio::test]
async fn policy_administration_rejects_tenants_forged_allocations_and_retired_generations() {
    let (_dir, c, report, p, r) = policy_setup().await;
    let tenant = user_token(&c, &r.execution.namespace, 11, "scope=default", true).await;
    for path in [
        "/policy/program",
        "/policy/requests/job",
        "/policy/credentials",
    ] {
        let response = serve(
            &c,
            Request::builder()
                .uri(path)
                .header("authorization", format!("Bearer {tenant}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }
    for field in 0..6 {
        let mut wrong = r.execution.clone();
        match field {
            0 => wrong.namespace.push('x'),
            1 => wrong.workload.push('x'),
            2 => wrong.allocation_id.push('x'),
            3 => wrong.lease_id.push('x'),
            4 => wrong.generation += 1,
            _ => wrong.node_id.push('x'),
        }
        assert!(c.guard(&wrong).is_err());
    }
    activate(&c, &p, &r).await;
    let mut next = report.clone();
    next.runtime_instances[0].execution.generation += 1;
    next.runtime_instances[0].execution.lease_id = "next".into();
    c.report("gpu", "session", next).await.unwrap();
    assert!(c.guard(&r.execution).is_err());
    let response = admin(&c,"POST","/policy/credentials",json!({"execution":r.execution,"permission":"execution","expires_at":r.validity.expires_at})).await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    // Historical revocation is still possible after replacement.
    json_body(admin(&c, "POST", "/policy/allocations/revoke", json!(r.execution)).await).await;
    c.report("gpu", "session", report).await.unwrap();
    let response = admin(&c,"POST","/policy/allocations/activate",json!({"execution":r.execution,"policy":p,"context":r.context,"previous_state_root":r.previous_state_root,"budget":"shared"})).await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
}

fn provisioning(request: &EvaluationRequest) -> trusted_shim::provisioning::ProvisionRequest {
    use prost_native::Message;
    use trusted_shim::openshell_gateway::{
        protocol::compute::v1::{
            DriverResourceRequirements, DriverSandbox, DriverSandboxSpec, DriverSandboxTemplate,
        },
        GatewayLaunch, SandboxPolicy,
    };
    let mut a = request.clone();
    a.operation = "runtime.create".into();
    let launch: trusted_shim::runtime::LaunchRequest=serde_json::from_value(json!({
        "execution":a.execution,"driver":"openshell","image":"runner:1","command":["/bin/true"],"environment":{},
        "limits":{"cpu_millicores":2000,"memory_bytes":134217728},
        "policy":{"issuer":"fleet","policy_id":"create","version":1,"sha256":"a".repeat(64)},
        "trust":{"attestation":{"mode":"skip_non_tee"},"policy_proof":"not_required","attestation_proof":"not_required"},"services":[]
    })).unwrap();
    let policy = SandboxPolicy::default();
    let binding = GatewayLaunch::new(launch.clone(), policy.clone()).unwrap();
    let sandbox = DriverSandbox {
        id: "sandbox-id".into(),
        name: binding.request().name,
        workspace: trusted_shim::openshell_gateway::workspace_name(&launch.execution.namespace),
        spec: Some(DriverSandboxSpec {
            command: launch.command.clone(),
            environment: launch.environment.clone().into_iter().collect(),
            policy: Some(policy),
            sandbox_token: "synthetic-native-token".into(),
            launch_authentication: b"synthetic-native-credentials".to_vec(),
            template: Some(DriverSandboxTemplate {
                image: launch.image.clone(),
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
    let bytes = sandbox.encode_to_vec();
    let native = binding.bind(&bytes).unwrap();
    a.resource = native.authorization_resource();
    a.parameters = native.authorization_parameters();
    let g = trusted_shim::rail::ExecutionGrant {
        id: "grant".into(),
        credential: vec![1],
        execution: a.execution.clone(),
        request_sha256: request_digest(&a).unwrap(),
        validity: a.validity.clone(),
    };
    trusted_shim::provisioning::ProvisionRequest::new(
        launch,
        &bytes,
        binding.policy_sha256().into(),
        a,
        g,
        "b".repeat(64),
    )
    .unwrap()
}

#[tokio::test]
async fn native_service_admission_binds_manifest_and_local_readiness_cannot_publish_routes() {
    let (_dir, c, mut report, _, r) = policy_setup_with_inventory("openshell", |report| {
        report.apps[0]["services"] = json!(["http"]);
        report.apps[0]["container_port"] = json!(8090);
        report.apps[0]["health_path"] = json!("/health");
    })
    .await;
    let mut launch = provisioning(&r).request;
    launch.services = serde_json::from_value(json!([{
        "id":{"namespace":r.execution.namespace,"workload":r.execution.workload,"service":"http"},
        "protocol":"http1","endpoint_ref":"app"
    }]))
    .unwrap();
    launch.driver_options = json!({"container_port":8090,"health_path":"/health"});
    c.with_runtime_delivery(&r.execution, None, Some(&launch), |_| Ok(()))
        .unwrap();
    for field in 0..4 {
        let mut changed = launch.clone();
        match field {
            0 => changed.driver_options["container_port"] = json!(8091),
            1 => changed.driver_options["health_path"] = json!("/other"),
            2 => changed.services[0].id.service = "undeclared".into(),
            _ => changed.services[0].id.namespace = "another-tenant".into(),
        }
        assert!(c
            .with_runtime_delivery(&r.execution, None, Some(&changed), |_| Ok(()))
            .is_err());
    }
    report.apps[0]["ready"] = json!(true);
    report.runtime_instances[0].ready = true;
    report.runtime_instances[0].services = vec!["http".into()];
    c.report("gpu", "session", report).await.unwrap();
    assert_eq!(
        c.app_resources(&r.execution.namespace, "model", None)["runtime_instances"],
        json!([])
    );
}

#[tokio::test]
async fn native_tcp_admission_binds_protocol_and_health_to_manifest() {
    let (_dir, c, _, _, r) = policy_setup_with_inventory("openshell", |report| {
        report.apps[0]["services"] = json!(["ssh"]);
        report.apps[0]["container_port"] = json!(22);
        report.apps[0]["service_protocol"] = json!("tcp");
        report.apps[0]["health_tcp_banner"] = json!("SSH-2.0-");
    }).await;
    let mut launch = provisioning(&r).request;
    launch.services = serde_json::from_value(json!([{
        "id":{"namespace":r.execution.namespace,"workload":r.execution.workload,"service":"ssh"},
        "protocol":"tcp","endpoint_ref":"app"
    }])).unwrap();
    launch.driver_options = json!({"container_port":22,"health_path":"/","health_tcp_banner":"SSH-2.0-"});
    c.with_runtime_delivery(&r.execution, None, Some(&launch), |_| Ok(())).unwrap();
    for field in 0..3 {
        let mut changed = launch.clone();
        match field {
            0 => changed.driver_options["health_tcp_banner"] = json!("other"),
            1 => changed.driver_options["container_port"] = json!(2222),
            _ => {
                changed.services[0].protocol = serde_json::from_value(json!("http1")).unwrap();
                changed.driver_options.as_object_mut().unwrap().remove("health_tcp_banner");
            }
        }
        assert!(c.with_runtime_delivery(&r.execution, None, Some(&changed), |_| Ok(())).is_err());
    }
}
#[tokio::test]
async fn native_ingress_and_control_admission_binds_rules_and_endpoints_to_manifest() {
    let rule = json!({"paths":["/v1/chat/completions"],"methods":["POST"],"single_use":true});
    let (_dir, c, _, _, r) = policy_setup_with_inventory("openshell", |report| {
        report.apps[0]["services"] = json!(["chat", "control"]);
        report.apps[0]["container_port"] = json!(18789);
        report.apps[0]["health_path"] = json!("/health");
        report.apps[0]["ingress"] = json!({"chat": rule});
        report.runtime_capabilities.push("shim-openshell-ingress-v1".into());
    }).await;
    let mut launch = provisioning(&r).request;
    let id = |service: &str| json!({"namespace":r.execution.namespace,"workload":r.execution.workload,"service":service});
    launch.services = serde_json::from_value(json!([
        {"id":id("chat"),"protocol":"http1","endpoint_ref":"ingress:chat"},
        {"id":id("control"),"protocol":"http1","endpoint_ref":"control"}
    ])).unwrap();
    launch.driver_options = json!({"container_port":18789,"health_path":"/health","ingress":{"chat":rule}});
    c.with_runtime_delivery(&r.execution, None, Some(&launch), |_| Ok(())).unwrap();
    for field in 0..8 {
        let mut changed = launch.clone();
        match field {
            0 => changed.driver_options["ingress"]["chat"]["paths"] = json!(["/v1/chat/completions", "/admin"]),
            1 => changed.driver_options["ingress"]["chat"]["methods"] = json!(["POST", "GET"]),
            2 => { changed.driver_options["ingress"]["chat"].as_object_mut().unwrap().remove("single_use"); }
            3 => { changed.driver_options.as_object_mut().unwrap().remove("ingress"); changed.services[0].endpoint_ref = "app".into(); }
            4 => changed.services[0].endpoint_ref = "app".into(),
            5 => changed.services[1].endpoint_ref = "app".into(),
            6 => { changed.services.pop(); }
            _ => changed.driver_options["ingress"]["chat"]["bearer_env"] = json!("OPENCLAW_GATEWAY_TOKEN"),
        }
        assert!(c.with_runtime_delivery(&r.execution, None, Some(&changed), |_| Ok(())).is_err(), "{field}");
    }
}

#[tokio::test]
async fn native_ingress_forward_headers_are_bound_to_the_manifest() {
    let rule = json!({"paths":["/v1/chat/completions"],"methods":["POST"],"forward_headers":["x-hermes-session-id"]});
    let launch_for = |r: &EvaluationRequest| {
        let mut launch = provisioning(r).request;
        let id = json!({"namespace":r.execution.namespace,"workload":r.execution.workload,"service":"chat"});
        launch.services = serde_json::from_value(json!([{"id":id,"protocol":"http1","endpoint_ref":"ingress:chat"}])).unwrap();
        launch.driver_options = json!({"container_port":18789,"health_path":"/health","ingress":{"chat":rule}});
        launch
    };
    let manifest = rule.clone();
    let (_dir, c, _, _, r) = policy_setup_with_inventory("openshell", move |report| {
        report.apps[0]["services"] = json!(["chat"]);
        report.apps[0]["container_port"] = json!(18789);
        report.apps[0]["health_path"] = json!("/health");
        report.apps[0]["ingress"] = json!({"chat": manifest});
        report.runtime_capabilities.push("shim-openshell-ingress-v1".into());
        report.runtime_capabilities.push("shim-openshell-forward-headers-v1".into());
    }).await;
    let launch = launch_for(&r);
    c.with_runtime_delivery(&r.execution, None, Some(&launch), |_| Ok(())).unwrap();
    for field in 0..3 {
        let mut changed = launch.clone();
        match field {
            0 => { changed.driver_options["ingress"]["chat"].as_object_mut().unwrap().remove("forward_headers"); }
            1 => changed.driver_options["ingress"]["chat"]["forward_headers"] = json!(["x-hermes-session-id", "x-other"]),
            _ => changed.driver_options["ingress"]["chat"]["forward_headers"] = json!(["x-other"]),
        }
        assert!(c.with_runtime_delivery(&r.execution, None, Some(&changed), |_| Ok(())).is_err(), "{field}");
    }
}

#[tokio::test]
async fn runtime_extensions_are_bound_to_admission_without_interpreting_payloads() {
    let extensions = json!({"example-v2":{"scope":{"values":[true,42,"{port}"]}}});
    let (_dir, c, _, _, r) = policy_setup_with_inventory("openshell", |report| {
        report.apps[0]["extensions"] = extensions.clone();
        report.runtime_capabilities.push("runtime-extension:example-v2".into());
    }).await;
    let mut launch = provisioning(&r).request;
    launch.extensions = serde_json::from_value(extensions).unwrap();
    c.with_runtime_delivery(&r.execution, None, Some(&launch), |_| Ok(())).unwrap();
    for changed in [json!({}), json!({"example-v2":{"scope":"changed"}}),
        json!({"example-v1":{"scope":{"values":[true,42,"{port}"]}}})] {
        let mut wrong = launch.clone();
        wrong.extensions = serde_json::from_value(changed).unwrap();
        assert!(c.with_runtime_delivery(&r.execution, None, Some(&wrong), |_| Ok(())).is_err());
    }
}

async fn delivery_node(
    c: &Arc<WorkloadController>,
    ticket: &str,
    session: &str,
    operation: &str,
    body: Value,
) -> Response {
    serve(
        c,
        Request::builder()
            .method("POST")
            .uri(format!("/internal/runtime-deliveries/{ticket}/{operation}"))
            .header("authorization", "Bearer cluster")
            .header("x-fleet-worker", "gpu")
            .header("x-fleet-session", session)
            .body(Body::from(serde_json::to_vec(&body).unwrap()))
            .unwrap(),
    )
    .await
}
#[tokio::test]
async fn private_delivery_checks_manifest_session_quota_and_durable_single_claim() {
    let (dir, c, report, _, r) = policy_setup_with_driver("openshell").await;
    let p = provisioning(&r);
    let payload = serde_json::to_value(&p).unwrap();
    let ticket = "d".repeat(64);
    let path = format!("/policy/runtime-deliveries/{ticket}");
    let denied = serve(
        &c,
        Request::builder()
            .method("PUT")
            .uri(&path)
            .body(Body::from(serde_json::to_vec(&payload).unwrap()))
            .unwrap(),
    )
    .await;
    assert_eq!(denied.status(), 401);
    for (field, value) in [
        ("image", json!("unapproved")),
        (
            "limits",
            json!({"cpu_millicores":100000,"memory_bytes":134217728}),
        ),
        ("environment", json!({"SECRET":"unexpected"})),
    ] {
        let mut bad = payload.clone();
        bad["request"][field] = value;
        assert_eq!(admin(&c, "PUT", &path, bad).await.status(), 403);
    }
    // Tampering with native policy/bytes must fail centrally, before any
    // one-shot delivery ticket can become visible to the node.
    for (field, value) in [
        ("native_policy_sha256", json!("f".repeat(64))),
        ("native_create_base64", json!("bm90LXByb3RvYnVm")),
    ] {
        let mut bad = payload.clone();
        bad[field] = value;
        assert_eq!(admin(&c, "PUT", &path, bad).await.status(), 403);
        assert!(c.deliveries.offers("gpu").is_empty());
        assert_eq!(admin(&c, "GET", &path, json!({})).await.status(), 403);
    }
    let staged = json_body(admin(&c, "PUT", &path, payload.clone()).await).await;
    assert_eq!(staged["state"], "queued");
    assert_eq!(c.deliveries.offers("gpu").len(), 1);
    assert_eq!(
        delivery_node(&c, &ticket, "wrong-session", "claim", json!({}))
            .await
            .status(),
        403
    );
    c.drain_worker("gpu", true);
    assert_eq!(
        delivery_node(&c, &ticket, "session", "claim", json!({}))
            .await
            .status(),
        403
    );
    c.drain_worker("gpu", false);
    let mut newer = report.clone();
    newer.runtime_instances[0].execution.generation += 1;
    c.report("gpu", "session", newer).await.unwrap();
    assert_eq!(
        delivery_node(&c, &ticket, "session", "claim", json!({}))
            .await
            .status(),
        403
    );
    c.report("gpu", "session", report.clone()).await.unwrap();
    c.fleet
        .suspend_namespace(&r.execution.namespace, true)
        .await
        .unwrap();
    assert_eq!(
        delivery_node(&c, &ticket, "session", "claim", json!({}))
            .await
            .status(),
        403
    );
    c.fleet
        .suspend_namespace(&r.execution.namespace, false)
        .await
        .unwrap();
    let claimed = delivery_node(&c, &ticket, "session", "claim", json!({})).await;
    assert_eq!(claimed.headers()["cache-control"], "no-store");
    let bytes = axum::body::to_bytes(claimed.into_body(), 4 * 1024 * 1024)
        .await
        .unwrap();
    assert_eq!(serde_json::from_slice::<Value>(&bytes).unwrap(), payload);
    assert_eq!(
        hex::encode(sha2::Sha256::digest(&bytes)),
        staged["offer"]["payload_sha256"]
    );
    assert!(c.deliveries.offers("gpu").is_empty());
    assert!(!delivery_node(&c, &ticket, "session", "claim", json!({}))
        .await
        .status()
        .is_success());
    assert_eq!(
        json_body(admin(&c, "PUT", &path, payload).await).await["state"],
        "dispatched"
    );
    assert_eq!(
        delivery_node(&c, &ticket, "replacement", "ack", json!({"accepted":true}))
            .await
            .status(),
        403
    );
    assert_eq!(
        json_body(delivery_node(&c, &ticket, "session", "ack", json!({"accepted":true})).await)
            .await["state"],
        "acknowledged"
    );
    // The app remains unready and has no service route after transport acknowledgement.
    assert_eq!(
        c.app_resources(&r.execution.namespace, "model", None)["runtime_instances"],
        json!([])
    );
    for e in std::fs::read_dir(dir.path().join("workloads/runtime-deliveries")).unwrap() {
        let text = std::fs::read_to_string(e.unwrap().path()).unwrap();
        assert!(
            !text.contains(&p.native_create_base64)
                && !text.contains(&p.ledger_token)
                && !text.contains(&p.grant_base64)
        );
    }
}
