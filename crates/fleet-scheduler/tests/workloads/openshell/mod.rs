//! Real Fleet HTTP + private compute gRPC + node delivery + shim daemon. Native
//! compute and remote proofs are explicit doubles; no local prover is started.
use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use prost_native::Message;
use std::{
    os::unix::fs::PermissionsExt,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Mutex,
    },
    time::Duration,
};
use tonic_native::{Request as NativeRequest, Response as NativeResponse, Status};
use trusted_shim::openshell_gateway::{
    extension_protocol::{extension_metadata, ExtensionFamily},
    protocol::{self, compute::v1::*},
    SandboxPolicy,
};

// Exercise the actual production node forwarder against this local cluster.
#[path = "../../../../fleet-node/src/runtime_delivery.rs"]
mod node_delivery;

fn admission() -> String {
    trusted_shim::openshell_gateway::resource_admission::DriverAdmissionConfig::default()
        .acknowledgement()
}

#[derive(Default)]
struct Network {
    submitted: AtomicUsize,
    done: AtomicBool,
    forged: AtomicBool,
    reject_next: AtomicBool,
    public: Mutex<BTreeMap<String, Vec<u8>>>,
    /// Each policy change proved: the app, and whether it had a policy before and after.
    changes: Mutex<Vec<(String, bool, bool)>>,
}
#[async_trait::async_trait]
impl crate::openshell::OpenShellProver for Network {
    async fn policy_change(&self, c: &crate::openshell::PolicyChange<'_>) -> trusted_shim::Result<()> {
        self.changes.lock().unwrap().push((c.app.into(), c.from.is_some(), c.to.is_some()));
        Ok(())
    }
}
#[async_trait::async_trait]
impl trusted_shim::proof::ProofNetwork for Network {
    async fn submit(&self, r: &trusted_shim::proof::ProofRequest) -> trusted_shim::Result<String> {
        if self.reject_next.swap(false, Ordering::SeqCst) {
            return Err(trusted_shim::Error::Unavailable);
        }
        self.submitted.fetch_add(1, Ordering::SeqCst);
        let public = evaluate_witness(&r.witness).unwrap();
        assert_eq!(public, r.expected_public_values);
        self.public
            .lock()
            .unwrap()
            .insert(r.request_id.clone(), public);
        // Deliberately lose the submission response. The same ID must be polled.
        Err(trusted_shim::Error::Unavailable)
    }
    async fn status(&self, id: &str) -> trusted_shim::Result<trusted_shim::proof::ProofStatus> {
        use trusted_shim::proof::ProofStatus;
        if !self.public.lock().unwrap().contains_key(id) {
            return Err(trusted_shim::Error::Unavailable);
        }
        if !self.done.load(Ordering::SeqCst) {
            return Ok(ProofStatus::Pending);
        }
        Ok(ProofStatus::Complete(ProofReceipt {
            job_id: id.into(),
            encoded_receipt: if self.forged.load(Ordering::SeqCst) {
                b"forged".to_vec()
            } else {
                self.public.lock().unwrap()[id].clone()
            },
        }))
    }
}

#[derive(Clone, Default)]
struct Native {
    current: Arc<Mutex<Option<DriverSandbox>>>,
    creates: Arc<AtomicUsize>,
    input: Arc<Mutex<Option<DriverSandbox>>>,
}
#[tonic_native::async_trait]
impl compute_driver_server::ComputeDriver for Native {
    type WatchSandboxesStream =
        tokio_stream::wrappers::ReceiverStream<std::result::Result<WatchSandboxesEvent, Status>>;
    async fn get_capabilities(
        &self,
        _: NativeRequest<GetCapabilitiesRequest>,
    ) -> std::result::Result<NativeResponse<GetCapabilitiesResponse>, Status> {
        Ok(NativeResponse::new(GetCapabilitiesResponse {
            driver_name: "docker".into(),
            resource_admission_policy: admission(),
            extension: Some(extension_metadata(
                ExtensionFamily::Compute,
                "test/native",
                "test",
                [],
            )),
            resource_capabilities: Some(ResourceCapabilities {
                cpu: Some(CpuResourceCapabilities {
                    limit_supported: true,
                }),
                memory: Some(MemoryResourceCapabilities {
                    limit_supported: true,
                }),
                gpu: None,
            }),
            ..Default::default()
        }))
    }
    async fn validate_sandbox_create(
        &self,
        _: NativeRequest<ValidateSandboxCreateRequest>,
    ) -> std::result::Result<NativeResponse<ValidateSandboxCreateResponse>, Status> {
        Ok(NativeResponse::new(ValidateSandboxCreateResponse {}))
    }
    async fn create_sandbox(
        &self,
        r: NativeRequest<CreateSandboxRequest>,
    ) -> std::result::Result<NativeResponse<CreateSandboxResponse>, Status> {
        self.creates.fetch_add(1, Ordering::SeqCst);
        let mut s = r.into_inner().sandbox.unwrap();
        *self.input.lock().unwrap() = Some(s.clone());
        s.status = Some(DriverSandboxStatus {
            instance_id: "native-instance".into(),
            agent_fd: "private-host:1".into(),
            sandbox_fd: "private-host:2".into(),
            conditions: vec![DriverCondition {
                r#type: "Ready".into(),
                status: "True".into(),
                message: "private-diagnostic".into(),
                ..Default::default()
            }],
            fence_evidence: Some(DriverFenceEvidence {
                generation: "generation".into(),
                evidence_digest: "a".repeat(64),
                resource_claims: Default::default(),
            }),
            ..Default::default()
        });
        *self.current.lock().unwrap() = Some(s);
        Ok(NativeResponse::new(CreateSandboxResponse {
            runtime_identity: "native-instance".into(),
        }))
    }
    async fn get_sandbox(
        &self,
        _: NativeRequest<GetSandboxRequest>,
    ) -> std::result::Result<NativeResponse<GetSandboxResponse>, Status> {
        Ok(NativeResponse::new(GetSandboxResponse {
            sandbox: Some(
                self.current
                    .lock()
                    .unwrap()
                    .clone()
                    .ok_or_else(|| Status::not_found("absent"))?,
            ),
        }))
    }
    async fn list_sandboxes(
        &self,
        _: NativeRequest<ListSandboxesRequest>,
    ) -> std::result::Result<NativeResponse<ListSandboxesResponse>, Status> {
        Ok(NativeResponse::new(ListSandboxesResponse {
            sandboxes: self.current.lock().unwrap().clone().into_iter().collect(),
        }))
    }
    async fn stop_sandbox(
        &self,
        _: NativeRequest<StopSandboxRequest>,
    ) -> std::result::Result<NativeResponse<StopSandboxResponse>, Status> {
        Ok(NativeResponse::new(StopSandboxResponse {}))
    }
    async fn delete_sandbox(
        &self,
        _: NativeRequest<DeleteSandboxRequest>,
    ) -> std::result::Result<NativeResponse<DeleteSandboxResponse>, Status> {
        *self.current.lock().unwrap() = None;
        Ok(NativeResponse::new(DeleteSandboxResponse { deleted: true }))
    }
    async fn start_sandbox(
        &self,
        _: NativeRequest<StartSandboxRequest>,
    ) -> std::result::Result<NativeResponse<StartSandboxResponse>, Status> {
        Err(Status::unimplemented("test"))
    }
    async fn suspend_sandbox(
        &self,
        _: NativeRequest<SuspendSandboxRequest>,
    ) -> std::result::Result<NativeResponse<SuspendSandboxResponse>, Status> {
        Err(Status::unimplemented("test"))
    }
    async fn authenticate_sandbox(
        &self,
        _: NativeRequest<AuthenticateSandboxRequest>,
    ) -> std::result::Result<NativeResponse<AuthenticateSandboxResponse>, Status> {
        Err(Status::unimplemented("test"))
    }
    async fn watch_sandboxes(
        &self,
        _: NativeRequest<WatchSandboxesRequest>,
    ) -> std::result::Result<NativeResponse<Self::WatchSandboxesStream>, Status> {
        Err(Status::unimplemented("test"))
    }
    async fn ensure_workspace(
        &self,
        _: NativeRequest<EnsureWorkspaceRequest>,
    ) -> std::result::Result<NativeResponse<EnsureWorkspaceResponse>, Status> {
        Ok(NativeResponse::new(EnsureWorkspaceResponse {}))
    }
    async fn delete_workspace(
        &self,
        _: NativeRequest<DeleteWorkspaceRequest>,
    ) -> std::result::Result<NativeResponse<DeleteWorkspaceResponse>, Status> {
        Ok(NativeResponse::new(DeleteWorkspaceResponse {}))
    }
}
async fn socket_ready(path: &std::path::Path) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !path.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await
        }
    })
    .await
    .unwrap();
}
async fn shim_call(path: &std::path::Path, command: Value) -> Value {
    try_shim_call(path, command).await.unwrap()
}
async fn try_shim_call(path: &std::path::Path, command: Value) -> anyhow::Result<Value> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut s = tokio::net::UnixStream::connect(path).await?;
    s.write_all(
        &serde_json::to_vec(&json!({"protocol":1,"node_id":"machine","command":command})).unwrap(),
    )
    .await?;
    s.shutdown().await?;
    let mut bytes = vec![];
    s.read_to_end(&mut bytes).await?;
    let v: Value = serde_json::from_slice(&bytes)?;
    anyhow::ensure!(v.get("error").is_none(), "shim request rejected");
    Ok(v["result"].clone())
}
/// Fleet's compute driver, called in process as the embedded gateway calls it.
#[derive(Clone)]
struct Driver(Arc<crate::openshell::Compute>);
impl Driver {
    fn new(c: Arc<WorkloadController>) -> Self {
        Self(Arc::new(crate::openshell::Compute(c)))
    }
    async fn get_capabilities(&mut self, r: GetCapabilitiesRequest,
    ) -> std::result::Result<NativeResponse<GetCapabilitiesResponse>, Status> {
        compute_driver_server::ComputeDriver::get_capabilities(&*self.0, NativeRequest::new(r)).await
    }
    async fn create_sandbox(&mut self, r: CreateSandboxRequest,
    ) -> std::result::Result<NativeResponse<CreateSandboxResponse>, Status> {
        compute_driver_server::ComputeDriver::create_sandbox(&*self.0, NativeRequest::new(r)).await
    }
    async fn get_sandbox(&mut self, r: GetSandboxRequest,
    ) -> std::result::Result<NativeResponse<GetSandboxResponse>, Status> {
        compute_driver_server::ComputeDriver::get_sandbox(&*self.0, NativeRequest::new(r)).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn startup_waits_for_proof_delivers_once_and_returns_only_fresh_owned_observations() {
    for forged in [false, true] {
        startup(forged, false, "openshell").await;
        startup(forged, false, "docker").await;
    }
}

/// The deployment's path for a node's supervisor: the packaged Envoy (port 8905) routes
/// `/openshell.*` to the gateway the scheduler embeds, and the supervisor authenticates
/// with the sandbox token the gateway minted for the launch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Docker and openssl"]
async fn a_supervisor_reaches_the_embedded_gateway_through_envoy() {
    startup(false, true, "docker").await;
}

mod attachments;

mod exec;

mod docker;

mod gateway;

mod owner;

/// `through_gateway`: the launch goes through the gateway the scheduler embeds, behind
/// Envoy; otherwise the test calls Fleet's compute driver directly.
async fn startup(forged: bool, through_gateway: bool, driver: &str) {
    let native_policy = SandboxPolicy {
        version: 1,
        process: Some(protocol::sandbox::v1::ProcessPolicy {
            run_as_user: "1000".into(),
            run_as_group: "1000".into(),
        }),
        ..Default::default()
    };
    let access_hash = trusted_shim::openshell_gateway::deterministic_policy_hash(&native_policy);
    let (dir, c, mut report, mut policy, mut request) = policy_setup_with_inventory("openshell", |report| {
        if driver != "openshell" {
            report.apps[0]["runtime"]["driver"] = json!(driver);
            report.apps[0]["access_policy_sha256"] = json!(access_hash);
            report.runtime_capabilities.push("shim-openshell-access-v1".into());
        }
    }).await;
    request.operation = "runtime.create".into();
    for module in policy.modules.values_mut() {
        *module = module.replace(
            "input.operation == \"read\"",
            "input.operation == \"runtime.create\"",
        );
    }
    policy.policy.sha256 = policy_digest(&policy).unwrap();
    activate(&c, &policy, &request).await;
    let network = Arc::new(Network::default());
    network.forged.store(forged, Ordering::SeqCst);
    let mut c = Arc::try_unwrap(c).ok().unwrap();
    let p = Arc::get_mut(c.policy.as_mut().unwrap()).unwrap();
    p.test_network(network.clone());
    p.openshell = Some(Arc::new(
        crate::openshell::Launches::open(&dir.path().join("launches"), admission()).unwrap(),
    ));
    let c = Arc::new(c);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let router = crate::http::router(crate::http::HttpState {
        fleet: c.fleet.clone(),
        workloads: c.clone(),
    });
    let http = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let native = Native::default();
    let native_socket = dir.path().join("native.sock");
    let listener = tokio::net::UnixListener::bind(&native_socket).unwrap();
    std::fs::set_permissions(&native_socket, std::fs::Permissions::from_mode(0o600)).unwrap();
    let native_service = native.clone();
    let native_task = tokio::spawn(async move {
        tonic_native::transport::Server::builder()
            .add_service(compute_driver_server::ComputeDriverServer::new(
                native_service,
            ))
            .serve_with_incoming(tokio_stream::wrappers::UnixListenerStream::new(listener))
            .await
            .unwrap()
    });
    let state = dir.path().join("shim");
    let shim_socket = state.join("control.sock");
    let stop = tokio_util::sync::CancellationToken::new();
    let stop2 = stop.clone();
    let ledger_endpoint = address.clone();
    let daemon = tokio::spawn(async move {
        trusted_shim::daemon::serve_configured(
            &state,
            "machine".into(),
            trusted_shim::daemon::DaemonConfig {
                machine: Default::default(),
                openshell: Some(trusted_shim::openshell_daemon::OpenShellConfig {
                    extensions: Default::default(),
                    socket: native_socket,
                    admission_policy: admission(),
                    ledger_endpoint,
                    ledger_ca_file: None,
                    supervisor_image: None,
                }),
                disks: None,
                connector: None,
            },
            stop2,
        )
        .await
        .unwrap()
    });
    socket_ready(&shim_socket).await;
    shim_call(
        &shim_socket,
        json!({"operation":"allocate","execution":request.execution,"driver":driver}),
    )
    .await;
    let fixture = provisioning(&request);
    let mut launch = fixture.request.clone();
    launch.policy = policy.policy.clone();
    launch.driver = driver.into();
    if driver != "openshell" { launch.access_policy_sha256 = Some(access_hash); }
    let native_bytes = STANDARD.decode(&fixture.native_create_base64).unwrap();
    let mut sandbox = DriverSandbox::decode(native_bytes.as_slice()).unwrap();
    sandbox.spec.as_mut().unwrap().policy = Some(native_policy.clone());
    sandbox.spec.as_mut().unwrap().workload_identity = Some(WorkloadIdentityRequest {
        user: "1000".into(),
        group: "1000".into(),
    });
    let input = json!({"request":launch,"native_policy_base64":STANDARD.encode(native_policy.encode_to_vec()),"principal":"alice","expires_at":request.validity.expires_at,"cost":1});
    assert_eq!(
        serve(
            &c,
            axum::http::Request::builder()
                .method("POST")
                .uri("/policy/openshell/launches")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&input).unwrap()))
                .unwrap()
        )
        .await
        .status(),
        401
    );
    if !through_gateway && !forged {
        // Short enough to expire here, long enough to be admitted on a loaded runner.
        let mut short = input.clone(); short["expires_at"] = json!(crate::workloads::now() as u64 + 3);
        assert_eq!(admin(&c,"POST","/policy/openshell/launches",short).await.status(),200);
        tokio::time::sleep(Duration::from_secs(4)).await;
    }
    let prepared =
        json_body(admin(&c, "POST", "/policy/openshell/launches", input.clone()).await).await;
    let wire = STANDARD
        .decode(prepared["create_request_base64"].as_str().unwrap())
        .unwrap();
    let public = protocol::CreateSandboxRequest::decode(wire.as_slice()).unwrap();
    assert_eq!(public.name, sandbox.name);
    assert_eq!(
        admin(&c, "POST", "/policy/openshell/launches", input.clone())
            .await
            .status(),
        200
    );
    let mut changed = input;
    changed["principal"] = "another-owner".into();
    assert_eq!(
        admin(&c, "POST", "/policy/openshell/launches", changed)
            .await
            .status(),
        409
    );
    let mut client = Driver::new(c.clone());
    let caps = client
        .get_capabilities(GetCapabilitiesRequest {
            gateway: Some(
                trusted_shim::openshell_gateway::extension_protocol::gateway_metadata(
                    ExtensionFamily::Compute,
                ),
            ),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(!caps.driver_reports_runtime_readiness && !caps.gateway_manages_lifecycle);
    let mut wrong = sandbox.clone();
    wrong
        .spec
        .as_mut()
        .unwrap()
        .command
        .push("injection".into());
    assert!(client
        .create_sandbox(CreateSandboxRequest {
            sandbox: Some(wrong)
        })
        .await
        .is_err());
    assert_eq!(network.submitted.load(Ordering::SeqCst), 0);
    let mut embedded = if through_gateway {
        Some(gateway::start_embedded(&dir.path().join("embedded"), c.clone(), false).await)
    } else {
        None
    };
    if !through_gateway && !forged {
        network.reject_next.store(true, Ordering::SeqCst);
        assert!(client.create_sandbox(CreateSandboxRequest {sandbox:Some(sandbox.clone())}).await.is_err());
        assert!(c.deliveries.offers("gpu").is_empty());
        assert_eq!(network.submitted.load(Ordering::SeqCst),0);
    }
    let public_gateway = embedded.as_mut().map(|(_, client)| client);
    let mut creation = if let Some(public_client) = public_gateway {
        public_client
            .create_workspace(protocol::CreateWorkspaceRequest {
                name: prepared["workspace"].as_str().unwrap().into(),
                ..Default::default()
            })
            .await
            .unwrap();
        let mut wrong = public.clone();
        wrong.spec.as_mut().unwrap().command.push("injected".into());
        assert!(public_client.create_sandbox(wrong).await.is_err());
        assert_eq!(network.submitted.load(Ordering::SeqCst), 0);
        let mut creator = public_client.clone();
        tokio::spawn(async move { creator.create_sandbox(public).await.map(|_| ()) })
    } else {
        let mut creator = client.clone();
        let native_request = sandbox.clone();
        tokio::spawn(async move {
            creator
                .create_sandbox(CreateSandboxRequest {
                    sandbox: Some(native_request),
                })
                .await
                .map(|_| ())
        })
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        while network.submitted.load(Ordering::SeqCst) == 0 {
            if creation.is_finished() {
                panic!(
                    "creation ended before proof submission: {:?}",
                    (&mut creation).await.unwrap()
                );
            }
            tokio::time::sleep(Duration::from_millis(10)).await
        }
    })
    .await
    .unwrap();
    assert!(c.deliveries.offers("gpu").is_empty());
    assert_eq!(native.creates.load(Ordering::SeqCst), 0);
    assert!(!creation.is_finished());
    let pending = json_body(
        admin(
            &c,
            "GET",
            &format!("/policy/openshell/launches/{}", sandbox.name),
            json!({}),
        )
        .await,
    )
    .await;
    let bound_id = pending["sandbox_id"].as_str().unwrap().to_owned();
    let mut premature = DriverSandbox {
        id: bound_id.clone(),
        name: sandbox.name.clone(),
        workspace: trusted_shim::openshell_gateway::workspace_name(&request.execution.namespace),
        status: Some(DriverSandboxStatus {
            instance_id: "premature".into(),
            conditions: vec![DriverCondition {
                r#type: "Ready".into(),
                status: "True".into(),
                ..Default::default()
            }],
            ..Default::default()
        }),
        ..Default::default()
    };
    report.runtime_instances[0].native_observation_base64 =
        Some(STANDARD.encode(premature.encode_to_vec()));
    c.report("gpu", "session", report.clone()).await.unwrap();
    let pending = client
        .get_sandbox(GetSandboxRequest {
            sandbox_id: bound_id,
            name: sandbox.name.clone(),
        })
        .await
        .unwrap()
        .into_inner()
        .sandbox
        .unwrap();
    let pending = pending.status.unwrap();
    assert_eq!(pending.conditions[0].status, "False");
    assert_eq!(pending.conditions[0].reason, "Starting");
    report.runtime_instances[0].native_observation_base64 = None;
    c.report("gpu", "session", report.clone()).await.unwrap();
    if !through_gateway {
        assert!(client
            .create_sandbox(CreateSandboxRequest {
                sandbox: Some(sandbox.clone())
            })
            .await
            .is_err());
        assert_eq!(network.submitted.load(Ordering::SeqCst), 1);
    }
    network.done.store(true, Ordering::SeqCst);
    if forged {
        assert!(tokio::time::timeout(Duration::from_secs(10), creation)
            .await
            .unwrap()
            .unwrap()
            .is_err());
        assert!(c.deliveries.offers("gpu").is_empty());
        assert_eq!(native.creates.load(Ordering::SeqCst), 0);
    } else {
        let offer = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Some(o) = c.deliveries.offers("gpu").first() {
                    break o.clone();
                }
                tokio::time::sleep(Duration::from_millis(10)).await
            }
        })
        .await
        .unwrap();
        let node = node_delivery::DeliveryClient {
            http: reqwest::Client::new(),
            scheduler: address,
            secret: "cluster".into(),
            worker: "gpu".into(),
            session: "session".into(),
            socket: shim_socket.clone(),
        };
        node.deliver(offer.clone()).await;
        assert_eq!(native.creates.load(Ordering::SeqCst), 1);
        assert_eq!(
            c.deliveries.record(&offer.ticket).unwrap().state,
            "acknowledged"
        );
        let observed = shim_call(
            &shim_socket,
            json!({"operation":"inspect","execution":request.execution,"driver":driver}),
        )
        .await;
        report.runtime_instances[0].native_observation_base64 = Some(
            observed["native_observation_base64"]
                .as_str()
                .unwrap()
                .into(),
        );
        c.report("gpu", "session", report.clone()).await.unwrap();
        tokio::time::timeout(Duration::from_secs(15), creation)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if through_gateway {
            sandbox = native.input.lock().unwrap().clone().unwrap();
        }
        if let Some((gateway, _)) = &embedded {
            supervisor_through_envoy(gateway, &sandbox).await;
        }
        assert_eq!(
            native
                .current
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .status
                .as_ref()
                .unwrap()
                .instance_id,
            "native-instance"
        );
        let snapshot = client
            .get_sandbox(GetSandboxRequest {
                sandbox_id: sandbox.id.clone(),
                name: sandbox.name.clone(),
            })
            .await
            .unwrap()
            .into_inner()
            .sandbox
            .unwrap();
        assert!(snapshot.spec.is_none());
        assert!(snapshot.status.as_ref().unwrap().agent_fd.is_empty());
        assert!(snapshot.status.as_ref().unwrap().conditions[0]
            .message
            .is_empty());
        assert!(snapshot.status.as_ref().unwrap().fence_evidence.is_some());
        let valid_observation = report.runtime_instances[0]
            .native_observation_base64
            .clone();
        premature = snapshot.clone();
        for replacement in ["other-tenant", "replaced-instance"] {
            if replacement == "other-tenant" {
                premature.workspace = replacement.into();
            } else {
                premature = snapshot.clone();
                premature.status.as_mut().unwrap().instance_id = replacement.into();
            }
            report.runtime_instances[0].native_observation_base64 =
                Some(STANDARD.encode(premature.encode_to_vec()));
            c.report("gpu", "session", report.clone()).await.unwrap();
            let denied = client
                .get_sandbox(GetSandboxRequest {
                    sandbox_id: sandbox.id.clone(),
                    name: sandbox.name.clone(),
                })
                .await
                .unwrap()
                .into_inner()
                .sandbox
                .unwrap();
            let denied = denied.status.unwrap();
            assert_eq!(denied.conditions[0].status, "False");
            assert_eq!(denied.conditions[0].reason, "FleetObservationUnavailable");
        }
        report.runtime_instances[0].native_observation_base64 = valid_observation;
        c.report("gpu", "session", report.clone()).await.unwrap();
        assert!(
            !report.runtime_instances[0].ready && report.runtime_instances[0].services.is_empty()
        );
        // Same native callback observes, without another proof or native mutation.
        client
            .create_sandbox(CreateSandboxRequest {
                sandbox: Some(sandbox.clone()),
            })
            .await
            .unwrap();
        node.deliver(offer).await;
        assert_eq!(native.creates.load(Ordering::SeqCst), 1);
        report.ready = false;
        c.report("gpu", "session", report.clone()).await.unwrap();
        let stale = client
            .get_sandbox(GetSandboxRequest {
                sandbox_id: sandbox.id.clone(),
                name: sandbox.name.clone(),
            })
            .await
            .unwrap()
            .into_inner()
            .sandbox
            .unwrap();
        let stale = stale.status.unwrap();
        assert_eq!(stale.conditions[0].status, "False");
        assert_eq!(stale.conditions[0].reason, "FleetObservationUnavailable");
        assert!(client
            .create_sandbox(CreateSandboxRequest {
                sandbox: Some(sandbox.clone())
            })
            .await
            .is_err());
        report.ready = true;
        c.report("gpu", "session", report.clone()).await.unwrap();
        // Reconstruct controller, ledger and launch journal from durable state;
        // the shim and native instance stay alive across the control restart.
        let mut recovered_controller =
            WorkloadController::new(c.fleet.clone(), "cluster".into()).unwrap();
        let program = c.policy.as_ref().unwrap().program.clone();
        let ledger = Arc::new(
            SqliteLedger::open(
                &dir.path().join("ledger.sqlite"),
                program.clone(),
                Arc::new(TestVerifier),
            )
            .unwrap(),
        );
        let mut recovered_policy =
            crate::policy_gateway::PolicyGateway::test_ledger(ledger, program);
        let p = Arc::get_mut(&mut recovered_policy).unwrap();
        p.test_network(network.clone());
        p.openshell = Some(Arc::new(
            crate::openshell::Launches::open(&dir.path().join("launches"), admission()).unwrap(),
        ));
        recovered_controller.policy = Some(recovered_policy);
        let recovered_controller = Arc::new(recovered_controller);
        let mut recovered = Driver::new(recovered_controller.clone());
        let get = GetSandboxRequest { sandbox_id: sandbox.id.clone(), name: sandbox.name.clone() };
        // Until its node reports to the restarted scheduler, the pinned sandbox is waiting,
        // not failed: a terminal reason would leave it in Error for good (#233).
        let waiting = recovered.get_sandbox(get.clone()).await.unwrap().into_inner().sandbox.unwrap();
        assert_eq!(waiting.status.unwrap().conditions[0].reason, "Starting");
        recovered_controller
            .report("gpu", "session", report)
            .await
            .unwrap();
        let observed = recovered.get_sandbox(get).await.unwrap().into_inner().sandbox.unwrap();
        assert_eq!(observed.status.unwrap().instance_id, "native-instance");
        recovered
            .create_sandbox(CreateSandboxRequest {
                sandbox: Some(sandbox),
            })
            .await
            .unwrap();
        assert_eq!(native.creates.load(Ordering::SeqCst), 1);
    }
    assert_eq!(network.submitted.load(Ordering::SeqCst), 1);
    for path in std::fs::read_dir(dir.path().join("launches")).unwrap() {
        let text = std::fs::read_to_string(path.unwrap().path()).unwrap();
        assert!(
            !text.contains("synthetic-native")
                && !text.contains("private-host")
                && !text.contains("private-diagnostic")
        );
    }
    if let Some((mut gateway, _)) = embedded {
        gateway.stop().await;
    }
    stop.cancel();
    daemon.await.unwrap();
    native_task.abort();
    http.abort();
}

/// A supervisor's first call, through Envoy: its sandbox's token is accepted, no token is
/// refused, and the token does not open another sandbox.
async fn supervisor_through_envoy(gateway: &gateway::Embedded, sandbox: &DriverSandbox) {
    use protocol::sandbox::v1::GetSandboxConfigRequest;
    let token = &sandbox.spec.as_ref().unwrap().sandbox_token;
    assert!(!token.is_empty(), "the gateway minted a sandbox token for the launch");
    let mut client = gateway.supervisor().await;
    let call = |name: &str, bearer: Option<&str>| {
        let mut request = tonic_native::Request::new(GetSandboxConfigRequest {
            name: name.into(),
            ..Default::default()
        });
        if let Some(bearer) = bearer {
            request.metadata_mut().insert("authorization", format!("Bearer {bearer}").parse().unwrap());
        }
        request
    };
    if let Err(status) = client.get_sandbox_config(call(&sandbox.name, Some(token))).await {
        panic!("the supervisor's token was refused: {status:?}\n{}", gateway.envoy_logs());
    }
    let refused = client.get_sandbox_config(call(&sandbox.name, None)).await.unwrap_err();
    assert_eq!(refused.code(), tonic_native::Code::Unauthenticated, "{refused:?}");
    let other = client.get_sandbox_config(call("another-sandbox", Some(token))).await.unwrap_err();
    assert!(matches!(other.code(), tonic_native::Code::PermissionDenied | tonic_native::Code::NotFound),
        "{other:?}");
}

#[test]
fn a_gateway_that_keeps_failing_is_started_again_less_and_less_often() {
    let s = Duration::from_secs;
    let mut pauses = crate::openshell::Pauses::GATEWAY;
    let quick: Vec<_> = (0..8).map(|_| pauses.after(s(0))).collect();
    assert_eq!(quick, [1, 2, 4, 8, 16, 32, 60, 60].map(s));
    // A gateway that ran a while before it stopped starts again at once.
    assert_eq!(pauses.after(s(300)), s(1));
    assert_eq!(pauses.after(s(299)), s(2));
}

/// A middleware every node serves on its own loopback (`mandate-v2`) is registered at that
/// address, so each supervisor reaches its own node's. The gateway, which reaches no node,
/// describes it when it starts from the shim's manifest server beside it, which
/// `run_gateway` starts from the scheduler's `extensions`. Without that server the gateway
/// cannot start, and the scheduler keeps starting it again instead of stopping. Told to
/// stop, `run_gateway` ends, whether the gateway runs or waits to start again.
#[tokio::test(flavor = "multi_thread")]
async fn the_gateway_describes_a_node_local_middleware_from_beside_it() {
    let (dir, c, _report, _policy, _request) = policy_setup_with_inventory("openshell", |_| {}).await;
    let mut c = Arc::try_unwrap(c).ok().unwrap();
    let p = Arc::get_mut(c.policy.as_mut().unwrap()).unwrap();
    p.openshell = Some(Arc::new(
        crate::openshell::Launches::open(&dir.path().join("launches"), admission()).unwrap(),
    ));
    let c = Arc::new(c);
    let root = dir.path().join("embedded");
    std::fs::create_dir_all(&root).unwrap();
    let middleware = gateway::port();
    // Both names a policy may give the middleware, at one address with one audience.
    let audience = "urn:openshell:extension:middleware:attestx/authority-v2";
    let registrations: String = ["ZactoAI/authority-v2", "attestx/authority-v2"].map(|name| format!(
        "[[openshell.supervisor.middleware]]\nname = \"{name}\"\naudience = \"{audience}\"\n\
         grpc_endpoint = \"https://127.0.0.1:{middleware}\"\ntls_ca_cert_path = {:?}\n\
         max_payload_bytes = 262144\ntimeout = \"30s\"\n",
        root.join("ca.pem"))).concat();
    gateway::credentials(&root, false, &format!(
        "[openshell.gateway.mtls_auth]\nenabled = false\noperator_enabled = true\n{registrations}"));
    // The middleware's certificate names IP 127.0.0.1, as on every node; the shim reads only
    // private files.
    for (from, to) in [("server.pem", "middleware.pem"), ("server.key", "middleware.key")] {
        std::fs::copy(root.join(from), root.join(to)).unwrap();
        std::fs::set_permissions(root.join(to), std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    gateway::openssl(&root, &["pkey", "-pubin", "-in", "jwt.pub", "-outform", "DER", "-out", "jwt.der"]);
    let spki = std::fs::read(root.join("jwt.der")).unwrap();
    let health = gateway::port();
    let path = |name: &str| root.join(name).display().to_string();
    let cfg = |extensions: BTreeMap<String, serde_json::Value>| crate::config::OpenShellConfig {
        embedded_args: vec![
            "--bind-address".to_string(), "127.0.0.1".into(),
            "--port".into(), gateway::port().to_string(),
            "--health-port".into(), health.to_string(),
            "--config".into(), path("gateway.toml"),
            "--db-url".into(), format!("sqlite://{}?mode=rwc", path("gateway.db")),
            "--tls-cert".into(), path("server.pem"),
            "--tls-key".into(), path("server.key"),
            "--tls-client-ca".into(), path("ca.pem"),
        ],
        admission_policy: admission(),
        gateway: None,
        extensions,
        extension_issuers: Default::default(),
    };
    let http = reqwest::Client::new();
    let url = format!("http://127.0.0.1:{health}/healthz");
    let healthy = || async { http.get(&url).send().await.is_ok_and(|r| r.status() == 200) };

    let stop = tokio_util::sync::CancellationToken::new();
    let without = tokio::spawn(crate::openshell::run_gateway(c.clone(), cfg(BTreeMap::new()), stop.clone()));
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert!(!without.is_finished(), "the scheduler would stop with its gateway");
    assert!(!healthy().await, "a gateway that cannot describe its middleware started");
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(10), without).await.expect("it stops between starts").unwrap();

    let manifest = json!({
        "listen": format!("127.0.0.1:{middleware}"),
        "gateway_issuer": "openshell-gateway:shim-acceptance",
        "gateway_audience": audience,
        "gateway_public_key": hex::encode(&spki[spki.len() - 32..]),
        "tls_cert_file": path("middleware.pem"),
        "tls_key_file": path("middleware.key"),
    });
    let stop = tokio_util::sync::CancellationToken::new();
    let with = tokio::spawn(crate::openshell::run_gateway(c.clone(),
        cfg(BTreeMap::from([("mandate-v2".to_string(), manifest)])), stop.clone()));
    let mut up = false;
    for _ in 0..300 {
        if healthy().await { up = true; break; }
        assert!(!with.is_finished());
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(up, "the gateway never started with the middleware's manifest beside it");
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(10), with).await.expect("a running gateway stops").unwrap();
}

/// The OpenShell gateway runs inside the scheduler, with Fleet's driver in-process:
/// it starts, answers its health check, and stops when the scheduler says so. Its
/// health listener starts only after the compute runtime is built, which asks the
/// in-process driver for its capabilities, so an answer means Fleet's driver answered.
#[tokio::test(flavor = "multi_thread")]
async fn an_embedded_gateway_starts_with_fleets_driver_and_stops_on_request() {
    let (dir, c, _report, _policy, _request) = policy_setup_with_inventory("openshell", |_| {}).await;
    let mut c = Arc::try_unwrap(c).ok().unwrap();
    let p = Arc::get_mut(c.policy.as_mut().unwrap()).unwrap();
    p.openshell = Some(Arc::new(
        crate::openshell::Launches::open(&dir.path().join("launches"), admission()).unwrap(),
    ));
    let c = Arc::new(c);
    let free = || std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let (port, health) = (free(), free());
    let config = dir.path().join("gateway.toml");
    std::fs::write(&config, "[openshell]\nversion = 2\n[openshell.gateway.auth]\nallow_unauthenticated_users = true\n").unwrap();
    let args = vec![
        "--config".to_string(), config.display().to_string(),
        "--disable-tls".into(),
        "--db-url".into(), format!("sqlite://{}?mode=rwc", dir.path().join("gateway.db").display()),
        "--port".into(), port.to_string(),
        "--health-port".into(), health.to_string(),
    ];
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let gateway = tokio::spawn(crate::openshell::serve_embedded(c.clone(), args,
        Box::pin(async move { let _ = stopped.await; })));
    let http = reqwest::Client::new();
    let url = format!("http://127.0.0.1:{health}/healthz");
    let mut healthy = false;
    for _ in 0..300 {
        if gateway.is_finished() { break; }
        if http.get(&url).send().await.is_ok_and(|r| r.status() == 200) { healthy = true; break; }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    if !healthy && gateway.is_finished() {
        panic!("the embedded gateway exited: {:?}", gateway.await.unwrap());
    }
    assert!(healthy, "the embedded gateway never answered {url}");
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(30), gateway).await.expect("it stops").unwrap().unwrap();
}
