//! A prover node: one Ziren SDK `ProverClient` (CPU, a GPU server, or mock) behind
//! outbound control requests. It registers with the scheduler, heartbeats,
//! and proves one job at a time.

mod prover;

use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};

use fleet_proto::fleet::v1::{
    control_service_client::ControlServiceClient, Assignment, Completion, DeregisterRequest,
    HeartbeatRequest, NodeInfo, RegisterRequest,
};
use fleet_ziren_node::output::Output;
use fleet_proto::{artifacts, fleet::v1::ProofOutputs};
use prost::Message;

#[derive(Parser, Clone)]
#[command(about = "zkm-fleet prover node")]
pub struct ProverArgs {
    /// Unique, stable name (e.g. the replica name).
    #[arg(long, env = "FLEET_NODE_NAME")]
    name: String,
    /// "cuda", "cpu" or "mock".
    #[arg(long, env = "FLEET_BACKEND", default_value = "cuda")]
    backend: String,
    /// GPU server twirp endpoint, for the cuda backend.
    #[arg(
        long,
        env = "FLEET_GPU_ENDPOINT",
        default_value = "http://127.0.0.1:3000/twirp/"
    )]
    gpu_endpoint: String,
    /// Scheduler control API, e.g. https://scheduler.internal:51001.
    #[arg(long, env = "FLEET_SCHEDULER")]
    scheduler: String,
    /// Optional CA bundle for a private scheduler certificate authority.
    #[arg(long, env = "FLEET_SCHEDULER_CA_FILE")]
    scheduler_ca_file: Option<std::path::PathBuf>,
    /// File holding the cluster token shared with the scheduler.
    #[arg(long, env = "FLEET_CLUSTER_TOKEN_FILE")]
    cluster_token_file: std::path::PathBuf,
    #[arg(long, env = "FLEET_GPUS", default_value_t = 0)]
    gpus: u32,
    #[arg(long, env = "FLEET_CPUS", default_value_t = 0)]
    cpus: u32,
    /// GPU server image digest, reported to the scheduler.
    #[arg(long, env = "FLEET_IMAGE", default_value = "")]
    image: String,
    #[arg(long, env = "FLEET_MACHINE", default_value = "")]
    machine: String,
    /// The proof app this dedicated server proves: its namespace, name and program.
    #[arg(long, env = "FLEET_APP_NAMESPACE", default_value = "")]
    app_namespace: String,
    #[arg(long, env = "FLEET_APP", default_value = "")]
    app: String,
    #[arg(long, env = "FLEET_APP_ELF_ID", default_value = "")]
    app_elf_id: String,
    /// Administrator-approved app storage root; references cannot escape it.
    #[arg(long, env = "FLEET_APP_STORAGE_ROOT")]
    app_storage_root: Option<std::path::PathBuf>,
    /// Program keys kept per node.
    #[arg(long, env = "FLEET_PK_CACHE", default_value_t = 8)]
    pk_cache: usize,
    /// Seconds to wait for the GPU server's Ready at start.
    #[arg(long, env = "FLEET_READY_TIMEOUT", default_value_t = 600)]
    ready_timeout: u64,
    /// Exit when the process that started this node goes away: an orphan
    /// would keep its name registered and point it at a GPU server port another node reuses.
    #[arg(long, env = "FLEET_EXIT_WITH_PARENT", default_value_t = false)]
    exit_with_parent: bool,
    /// Optional container health listener. The node publishes it only on loopback.
    #[arg(long, env = "FLEET_HEALTH_ADDR")]
    health_addr: Option<std::net::SocketAddr>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    if std::env::args().nth(1).as_deref() == Some("fetch-artifact") {
        return fleet_ziren_node::fetch::run();
    }
    let args = ProverArgs::parse();
    let token = fleet_proto::load_token(&args.cluster_token_file)?;

    let node = Arc::new(prover::ZirenProver::start(&args).await?);
    let health_node = node.clone();
    let health = async move {
        let Some(address) = args.health_addr else {
            return std::future::pending::<anyhow::Result<()>>().await;
        };
        let listener = tokio::net::TcpListener::bind(address).await?;
        let app = axum::Router::new().route("/healthz", axum::routing::get(move || {
            let node = health_node.clone();
            async move {
                if node.ready().await { axum::http::StatusCode::OK }
                else { axum::http::StatusCode::SERVICE_UNAVAILABLE }
            }
        }));
        axum::serve(listener, app).await?;
        Ok(())
    };
    tracing::info!(backend = %args.backend, "worker ready; contacting scheduler through heartbeats");
    let control = tokio::spawn(control_loop(args.clone(), token, node.clone()));
    tokio::select! {
        r = control => r??,
        r = health => r?,
        _ = tokio::signal::ctrl_c() => tracing::info!("shutting down"),
        _ = parent_gone(args.exit_with_parent) => tracing::warn!("the process that started this node is gone; exiting"),
    }
    Ok(())
}

/// Resolves when the parent process changes (it died and the node was re-parented);
/// never, unless asked to watch.
async fn parent_gone(watch: bool) {
    if !watch {
        return std::future::pending().await;
    }
    let parent = std::os::unix::process::parent_id();
    loop {
        tokio::time::sleep(Duration::from_secs(2)).await;
        if std::os::unix::process::parent_id() != parent {
            return;
        }
    }
}

type Control =
    ControlServiceClient<tonic::codegen::InterceptedService<Channel, prover::BearerTokenInterceptor>>;

type Outcome = Result<(u64, u64, Option<ProofOutputs>), tonic::Status>;

/// Waits before asking for the next job once a result is acknowledged: the scheduler places it
/// just after. Then the usual heartbeat period.
const NEXT_JOB_WAITS: [Duration; 3] = [
    Duration::from_millis(250),
    Duration::from_millis(500),
    Duration::from_secs(1),
];

/// All scheduler connections originate here. Proof work runs separately so it cannot block
/// health and ownership heartbeats.
async fn control_loop(args: ProverArgs, token: String, node: Arc<prover::ZirenProver>) -> anyhow::Result<()> {
    let mut endpoint =
        Endpoint::from_shared(args.scheduler.clone())?.connect_timeout(Duration::from_secs(5));
    if endpoint.uri().scheme_str() == Some("https") {
        fleet_proto::initialize_tls();
        let host = endpoint
            .uri()
            .host()
            .ok_or_else(|| anyhow::anyhow!("scheduler HTTPS URL has no host"))?
            .to_owned();
        let mut tls = ClientTlsConfig::new().with_webpki_roots().domain_name(host);
        if let Some(path) = &args.scheduler_ca_file {
            tls = tls.ca_certificate(Certificate::from_pem(std::fs::read(path)?));
        }
        endpoint = endpoint.tls_config(tls)?;
    } else {
        anyhow::ensure!(endpoint.uri().host().is_some_and(|h| h == "localhost" || h == "127.0.0.1"),
            "scheduler control must use HTTPS outside loopback");
    }
    let mut client: Control = ControlServiceClient::with_interceptor(
        endpoint.connect_lazy(),
        prover::BearerTokenInterceptor::new(&token)?,
    );
    let info = NodeInfo {
        name: args.name.clone(),
        backend: args.backend.clone(),
        gpus: args.gpus,
        cpus: args.cpus,
        zkm_version: node.zkm_version().into(),
        image: args.image.clone(),
        machine: args.machine.clone(),
        control_version: 1,
        app_namespace: args.app_namespace.clone(),
        app: args.app.clone(),
        app_elf_id: args.app_elf_id.to_ascii_lowercase(),
    };
    let mut node_id: Option<String> = None;
    let mut period = Duration::from_secs(5);
    let mut working: Option<(Assignment, tokio::task::JoinHandle<Outcome>)> = None;
    let mut pending: Option<(Assignment, Outcome)> = None;
    let mut next_job_waits = [].iter();
    loop {
        if node_id.is_none() {
            let mut request = tonic::Request::new(RegisterRequest {
                node: Some(info.clone()),
            });
            request.set_timeout(Duration::from_secs(10));
            match client.register(request).await {
                Ok(r) => {
                    let r = r.into_inner();
                    tracing::info!(node_id = %r.node_id, "registered");
                    period = Duration::from_secs(r.heartbeat_secs.max(1) as u64);
                    node_id = Some(r.node_id);
                }
                Err(e) => tracing::warn!("register failed: {e}"),
            }
        }
        if let Some(id) = node_id.clone() {
            if working.as_ref().is_some_and(|(_, task)| task.is_finished()) {
                let (assignment, task) = working.take().unwrap();
                let result = task
                    .await
                    .unwrap_or_else(|e| Err(tonic::Status::internal(e.to_string())));
                pending = Some((assignment, result));
            }
            let completion = pending.as_ref().map(|(assignment, result)| {
                let mut completion = Completion {
                    assignment: Some(assignment.clone()),
                    ..Default::default()
                };
                match result {
                    Ok((cycles, prove_ms, outputs)) => {
                        completion.outputs = outputs.clone();
                        completion.cycles = *cycles;
                        completion.prove_ms = *prove_ms;
                    }
                    Err(e) => {
                        completion.error_code = e.code() as i32;
                        completion.error = e.message().into();
                    }
                }
                completion
            });
            let running_job = working
                .as_ref()
                .map(|(a, _)| a.job_id.clone())
                .or_else(|| pending.as_ref().map(|(a, _)| a.job_id.clone()))
                .unwrap_or_default();
            let mut request = tonic::Request::new(HeartbeatRequest {
                node_id: id.clone(),
                ready: node.ready().await,
                cached_elf_ids: node.cached(),
                busy: !running_job.is_empty(),
                running_job,
                completion,
            });
            request.set_timeout(Duration::from_secs(10));
            match client.heartbeat(request).await {
                Ok(r) => {
                    let r = r.into_inner();
                    if !r.known {
                        node_id = None;
                        continue;
                    }
                    if pending
                        .as_ref()
                        .is_some_and(|(a, _)| a.lease == r.completed_lease)
                    {
                        pending = None;
                        next_job_waits = NEXT_JOB_WAITS.iter();
                    }
                    if working.is_none() && pending.is_none() {
                        if let Some(assignment) = r.assignment {
                            tracing::info!(job = %assignment.job_id, lease = %assignment.lease, "accepted assignment");
                            let task = tokio::spawn(execute(assignment.clone(), args.app_storage_root.clone(), node.clone()));
                            working = Some((assignment, task));
                            next_job_waits = [].iter();
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!("heartbeat failed; retaining execution and pending result: {e}")
                }
            }
        }
        let wait = next_job_waits.next().copied().unwrap_or(period);
        tokio::select! {
            result = async {
                match working.as_mut() {
                    Some((_, task)) => task.await,
                    None => std::future::pending().await,
                }
            } => {
                let (assignment, _) = working.take().unwrap();
                pending = Some((assignment, result.unwrap_or_else(|e| Err(tonic::Status::internal(e.to_string())))));
            },
            _ = tokio::time::sleep(wait) => {},
            _ = tokio::signal::ctrl_c() => {
                if let Some(id) = node_id { let _ = client.deregister(DeregisterRequest { node_id: id }).await; }
                return Ok(());
            }
        }
    }
}

/// Proves one assignment: reads its input from app storage, writes the proof beside it, and
/// returns the output references. A proof already written for this lease is not proved again.
async fn execute(execution: Assignment, storage_root: Option<std::path::PathBuf>, node: Arc<prover::ZirenProver>) -> Outcome {
    let references = execution.inputs.clone()
        .ok_or_else(|| tonic::Status::failed_precondition("an assignment's inputs are in app storage"))?;
    let root = storage_root.ok_or_else(|| tonic::Status::failed_precondition("app storage root must be configured"))?;
    let path = artifacts::path_in_root(&references.output_root, &root).map_err(|e| tonic::Status::invalid_argument(e.to_string()))?;
    if artifacts::file_uri(&path).map_err(|e| tonic::Status::invalid_argument(e.to_string()))? != references.output_root.trim_end_matches('/') {
        return Err(tonic::Status::invalid_argument("output root must be a canonical app storage path"));
    }
    let out = Output::new(path).map_err(|e| tonic::Status::invalid_argument(e.to_string()))?;
    let saved = tokio::task::spawn_blocking({
        let (out, execution) = (out.clone(), execution.clone());
        move || out.completed(&execution)
    })
    .await
    .map_err(|e| tonic::Status::unavailable(e.to_string()))?
    .map_err(|e| tonic::Status::unavailable(e.to_string()))?;
    let references_of = |out: &Output| out.references(&execution).map_err(|e| tonic::Status::internal(e.to_string()));
    if let Some((cycles, prove_ms)) = saved {
        return Ok((cycles, prove_ms, Some(references_of(&out)?)));
    }
    let cached = node.cached().contains(&execution.elf_id);
    let input = tokio::task::spawn_blocking({
        let assignment = execution.clone();
        move || -> anyhow::Result<_> {
            artifacts::validate_inputs(&references, &assignment.elf_id)?;
            let bytes = artifacts::read(references.input.as_ref().unwrap(), &root, artifacts::MAX_INPUT)?;
            let mut input = fleet_proto::fleet::v1::ProveRequest::decode(bytes.as_slice())?;
            anyhow::ensure!(input.elf_id == assignment.elf_id && input.kind == assignment.kind, "input parameters do not match assignment");
            input.job_id = assignment.job_id;
            if !cached {
                input.elf = artifacts::read(references.elf.as_ref().unwrap(), &root, artifacts::MAX_INPUT)?;
            }
            Ok(input)
        }
    })
    .await
    .map_err(|e| tonic::Status::internal(e.to_string()))?
    .map_err(|e| tonic::Status::invalid_argument(e.to_string()))?;
    let result = Arc::new(node.prove(input).await?);
    loop {
        let published = tokio::task::spawn_blocking({
            let (out, execution, result) = (out.clone(), execution.clone(), result.clone());
            move || out.publish(&execution, &result)
        })
        .await;
        match published {
            Ok(Ok(())) => return Ok((result.cycles, result.prove_ms, Some(references_of(&out)?))),
            other => tracing::error!(job = %execution.job_id, error = ?other, "proof output write failed; retaining proof and reservation"),
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleet_proto::fleet::v1::{
        control_service_server::{ControlService, ControlServiceServer},
        DeregisterResponse, HeartbeatResponse, RegisterResponse,
    };
    use parking_lot::Mutex;
    use std::time::Instant;
    use tonic::{Request, Response, Status};

    /// Long enough that only the waits after a proof can bring a heartbeat within the test.
    const PERIOD: u32 = 60;

    /// Gives job `1`, then job `2` on the second request after `1` is acknowledged, then none.
    #[derive(Clone, Default)]
    struct FakeScheduler {
        /// When each heartbeat came, and the job it completed.
        beats: Arc<Mutex<Vec<(Instant, String)>>>,
    }

    #[tonic::async_trait]
    impl ControlService for FakeScheduler {
        async fn register(&self, _: Request<RegisterRequest>) -> Result<Response<RegisterResponse>, Status> {
            Ok(Response::new(RegisterResponse {
                node_id: "n".into(),
                heartbeat_secs: PERIOD,
                ..Default::default()
            }))
        }

        async fn heartbeat(&self, r: Request<HeartbeatRequest>) -> Result<Response<HeartbeatResponse>, Status> {
            let done = r.into_inner().completion.and_then(|c| c.assignment).unwrap_or_default();
            let mut beats = self.beats.lock();
            beats.push((Instant::now(), done.job_id));
            let since_first = beats.iter().position(|(_, job)| job == "1").map(|at| beats.len() - 1 - at);
            let next = match (beats.len(), since_first) {
                (1, _) => Some("1"),
                (_, Some(2)) => Some("2"),
                _ => None,
            };
            Ok(Response::new(HeartbeatResponse {
                known: true,
                // Without inputs it fails at once, which ends a job as a proof does.
                assignment: next.map(|job| Assignment {
                    job_id: job.into(),
                    lease: job.into(),
                    ..Default::default()
                }),
                completed_lease: done.lease,
            }))
        }

        async fn deregister(&self, _: Request<DeregisterRequest>) -> Result<Response<DeregisterResponse>, Status> {
            Ok(Response::new(DeregisterResponse {}))
        }
    }

    #[tokio::test]
    async fn a_finished_job_is_followed_by_the_next_without_waiting_a_heartbeat() {
        let scheduler = FakeScheduler::default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(ControlServiceServer::new(scheduler.clone()))
                .serve(address),
        );
        while tokio::net::TcpStream::connect(address).await.is_err() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // Without this the SDK's mock takes minutes to start (see `prover::tests`).
        std::env::set_var("ZIREN_PREWARM_BANDS", "");
        let args = ProverArgs::parse_from([
            "node", "--name", "n", "--backend", "mock", "--cluster-token-file", "unused",
            "--scheduler", &format!("http://{address}"),
        ]);
        let node = Arc::new(prover::ZirenProver::start(&args).await.unwrap());
        let control = tokio::spawn(control_loop(args, "token".into(), node));

        // Every wait after job 2, and time for one more heartbeat were there one.
        tokio::time::sleep(NEXT_JOB_WAITS.iter().sum::<Duration>() * 2 + Duration::from_secs(2)).await;
        control.abort();
        let beats = scheduler.beats.lock();
        let jobs: Vec<&str> = beats.iter().map(|(_, job)| job.as_str()).collect();
        // Job 1 given; done; asked twice; job 2 done; asked three times, then the usual period.
        assert_eq!(jobs, ["", "1", "", "", "2", "", "", ""]);
        for (asked, wait) in beats[4..].windows(2).zip(NEXT_JOB_WAITS) {
            assert!(asked[1].0 - asked[0].0 >= wait, "asked again too soon");
        }
    }
}
