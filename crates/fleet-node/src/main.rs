//! Outbound machine heartbeats. A slim Python child, the bridge, runs the node's workloads.
mod hardware;
mod logs;
mod runtime_delivery;
use anyhow::{Context, Result};
use clap::Parser;
use fleet_proto::fleet::v1::{
    worker_service_client::WorkerServiceClient, LogRequest, ProofFetch, WorkerEndSessionRequest,
    WorkerHeartbeatRequest,
};
use serde_json::{json, Value};
use std::{
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncSeekExt, AsyncWriteExt, BufReader},
    sync::Mutex,
};
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};

#[derive(Parser)]
struct NodeAgentArgs {
    #[arg(long, env = "FLEET_SCHEDULER")]
    scheduler: String,
    #[arg(long, env = "FLEET_CLUSTER_TOKEN_FILE")]
    cluster_token_file: PathBuf,
    #[arg(long)]
    scheduler_ca_file: Option<PathBuf>,
    #[arg(long)]
    name: String,
    #[arg(long)]
    apps: PathBuf,
    #[arg(long)]
    batches: PathBuf,
    #[arg(long)]
    jobs_dir: PathBuf,
    #[arg(long)]
    bridge: PathBuf,
    #[arg(long)]
    python: PathBuf,
    /// Private persistent companion, configured through the existing apps.yaml.
    #[arg(long)]
    shim_socket: Option<PathBuf>,
    /// Storage-only handler; it does not start a GPU server.
    #[arg(long)]
    proof_node_binary: Option<PathBuf>,
    /// Approved app storage, independent of enabled proof actors.
    #[arg(long, requires = "proof_node_binary")]
    proof_storage_root: Vec<PathBuf>,
}
struct BridgeSnapshot {
    report: Value,
    seen: Instant,
}
type Input = Arc<Mutex<tokio::process::ChildStdin>>;
async fn send(input: &Input, value: Value) -> Result<()> {
    let mut bytes = serde_json::to_vec(&value)?;
    bytes.push(b'\n');
    input.lock().await.write_all(&bytes).await?;
    Ok(())
}
async fn stopped() {
    let mut term =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).unwrap();
    tokio::select! {_=term.recv()=>{},_=tokio::signal::ctrl_c()=>{}}
}
/// The release this agent was built for, when the build named one (FLEET_VERSION).
const AGENT_VERSION: Option<&str> = option_env!("FLEET_VERSION");
/// The snapshot the agent sends: the bridge's report, marked not ready when it is stale,
/// named with the agent's release when it has one, and with the machine's hardware.
fn outbound(mut report: Value, stale: bool, version: Option<&str>, hardware: &Value) -> Value {
    if stale {
        report["ready"] = json!(false);
    }
    if let Some(version) = version {
        report["agent_version"] = json!(version);
    }
    report["hardware"] = hardware.clone();
    report
}
/// Tells the control plane this agent's session is over, so the agent that replaces it (a
/// restart, an upgrade) is admitted at once instead of after the session goes quiet. Best
/// effort: a scheduler without the call, or one out of reach, waits it out as before.
async fn end_session(endpoint: Endpoint, auth: tonic::metadata::MetadataValue<tonic::metadata::Ascii>, worker: &str, session: &str) {
    let ended = async {
        let mut client = connect(endpoint).await?;
        let mut request = tonic::Request::new(WorkerEndSessionRequest { worker_id: worker.into(), session: session.into() });
        request.metadata_mut().insert("authorization", auth);
        request.set_timeout(Duration::from_secs(3));
        client.end_session(request).await?;
        anyhow::Ok(())
    };
    match tokio::time::timeout(Duration::from_secs(5), ended).await {
        Ok(Ok(())) => tracing::info!(worker, "agent session ended"),
        Ok(Err(error)) => tracing::warn!(%error, "could not end the agent session; the next agent waits until it goes quiet"),
        Err(_) => tracing::warn!("ending the agent session timed out; the next agent waits until it goes quiet"),
    }
}
async fn connect(endpoint: Endpoint) -> Result<WorkerServiceClient<Channel>> {
    Ok(WorkerServiceClient::new(endpoint.connect().await?)
        .max_decoding_message_size(16 << 20)
        .max_encoding_message_size(16 << 20))
}
#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let a = NodeAgentArgs::parse();
    anyhow::ensure!(
        fleet_proto::artifacts::is_safe_id(&a.name),
        "invalid worker name"
    );
    let url = reqwest::Url::parse(&a.scheduler)?;
    anyhow::ensure!(
        url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none()
            && url.path() == "/",
        "scheduler must be an endpoint URL"
    );
    anyhow::ensure!(
        url.scheme() == "https"
            || (url.scheme() == "http"
                && matches!(url.host_str(), Some("127.0.0.1" | "localhost"))),
        "node connections require HTTPS outside loopback"
    );
    if let Some(path) = &a.shim_socket { runtime_delivery::validate_socket(path)?; }
    let secret = tokio::fs::read_to_string(&a.cluster_token_file).await?;
    let secret = secret.trim().to_owned();
    anyhow::ensure!(secret.len() >= 32, "cluster token too short");
    let auth: tonic::metadata::MetadataValue<_> = format!("Bearer {secret}").parse()?;
    let mut endpoint =
        Endpoint::from_shared(a.scheduler.clone())?.connect_timeout(Duration::from_secs(5));
    let mut http = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(5));
    if url.scheme() == "https" {
        fleet_proto::initialize_tls();
        let mut tls = ClientTlsConfig::new().with_webpki_roots();
        if let Some(ca) = &a.scheduler_ca_file {
            let bytes = tokio::fs::read(ca).await?;
            tls = tls.ca_certificate(Certificate::from_pem(&bytes));
            http = http.add_root_certificate(reqwest::Certificate::from_pem(&bytes)?);
        }
        endpoint = endpoint.tls_config(tls)?;
    }
    let mut command = tokio::process::Command::new(&a.python);
    command
        .current_dir(&a.bridge)
        .arg("-m")
        .arg("fleet_bridge.node")
        .arg("--apps")
        .arg(&a.apps)
        .arg("--batches")
        .arg(&a.batches)
        .arg("--jobs-dir")
        .arg(&a.jobs_dir);
    let mut child = command
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .context("starting the bridge")?;
    let input = Arc::new(Mutex::new(child.stdin.take().unwrap()));
    // The hardware does not change under a running agent: detect it once.
    let hardware = serde_json::to_value(tokio::task::spawn_blocking(hardware::detect).await?)?;
    tracing::info!(%hardware, "node hardware");
    let snapshot = Arc::new(Mutex::new(None::<BridgeSnapshot>));
    let reader_snapshot = snapshot.clone();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let reader = tokio::spawn(async move {
        while let Ok(Some(line)) = lines.next_line().await {
            if let Ok(v) = serde_json::from_str::<Value>(&line) {
                if v["report"].is_object() {
                    *reader_snapshot.lock().await = Some(BridgeSnapshot {
                        report: v["report"].clone(),
                        seen: Instant::now(),
                    });
                }
            }
        }
    });
    let http = http.build()?;
    let log_task = tokio::spawn(sync_logs(
        http.clone(),
        a.scheduler.clone(),
        secret.clone(),
        a.name.clone(),
        a.jobs_dir.clone(),
        snapshot.clone(),
        input.clone(),
    ));
    let session = uuid::Uuid::new_v4().to_string();
    let delivery = a.shim_socket.clone().map(|socket| runtime_delivery::DeliveryClient {
        http: http.clone(), scheduler: a.scheduler.clone(), secret: secret.clone(),
        worker: a.name.clone(), session: session.clone(), socket,
    });
    let heartbeat = async {
        let mut client = None;
        let mut fetches = tokio::task::JoinSet::new();
        let mut fetching = std::collections::HashSet::new();
        let mut deliveries = tokio::task::JoinSet::new();
        let mut delivering = std::collections::HashSet::new();
        let mut log_reads = tokio::task::JoinSet::new();
        loop {
            while let Some(Ok(ticket)) = deliveries.try_join_next() { delivering.remove(&ticket); }
            while let Some(result) = fetches.try_join_next() {
                if let Ok(ticket) = result {
                    fetching.remove(&ticket);
                }
            }
            let report = {
                let s = snapshot.lock().await;
                s.as_ref().map(|s| {
                    outbound(
                        s.report.clone(),
                        s.seen.elapsed() > Duration::from_secs(20),
                        AGENT_VERSION,
                        &hardware,
                    )
                })
            };
            let Some(report) = report else {
                tokio::time::sleep(Duration::from_millis(250)).await;
                continue;
            };
            if client.is_none() {
                match connect(endpoint.clone()).await {
                    Ok(c) => {
                        client = Some(c);
                        tracing::info!(worker=%a.name,"node connected to control plane");
                    }
                    Err(e) => {
                        tracing::warn!(error=%e,"node heartbeat connection unavailable");
                        tokio::time::sleep(Duration::from_secs(2)).await;
                        continue;
                    }
                }
            }
            let mut request = tonic::Request::new(WorkerHeartbeatRequest {
                worker_id: a.name.clone(),
                session: session.clone(),
                report: Some(serde_json::from_value(report)?),
                runtime_delivery_ready: delivery.is_some(),
                proof_fetch_ready: a.proof_node_binary.is_some()
                    && !a.proof_storage_root.is_empty(),
            });
            request.metadata_mut().insert("authorization", auth.clone());
            request.set_timeout(Duration::from_secs(10));
            match client.as_mut().unwrap().heartbeat(request).await {
                Ok(response) => {
                    let response = response.into_inner();
                    if let Some(delivery) = &delivery {
                        for offer in response.runtime_deliveries {
                            if deliveries.len() >= 2 || !delivering.insert(offer.ticket.clone()) { continue; }
                            let client = delivery.clone();
                            deliveries.spawn(async move { let ticket = offer.ticket.clone(); client.deliver(offer).await; ticket });
                        }
                    }
                    for fetch in response.proof_fetches {
                        if fetching.len() >= 4 || !fetching.insert(fetch.ticket.clone()) {
                            continue;
                        }
                        let http = http.clone();
                        let scheduler = a.scheduler.clone();
                        let secret = secret.clone();
                        let worker = a.name.clone();
                        let session = session.clone();
                        let binary = a.proof_node_binary.clone();
                        let roots = a.proof_storage_root.clone();
                        fetches.spawn(async move {
                            let ticket = fetch.ticket.clone();
                            if let Some(binary) = binary {
                                if let Err(error) = fetch_proof(http, &scheduler, &secret, &worker, &session, binary, roots, fetch).await {
                                    tracing::debug!(error=%error,"proof fetch relay failed; client may retry");
                                }
                            }
                            ticket
                        });
                    }
                    while log_reads.try_join_next().is_some() {}
                    for request in response.log_requests {
                        if log_reads.len() >= 4 {
                            continue;
                        }
                        let path = {
                            let s = snapshot.lock().await;
                            s.as_ref()
                                .and_then(|s| log_path(&s.report, &request.target))
                        };
                        log_reads.spawn(serve_log(
                            http.clone(),
                            a.scheduler.clone(),
                            secret.clone(),
                            a.name.clone(),
                            session.clone(),
                            path,
                            request,
                        ));
                    }
                    for execution in response.acknowledged_jobs {
                        if let Some((id, lease)) = execution.split_once('/') {
                            send(&input, json!({"reported":id,"lease":lease})).await?;
                        }
                    }
                    for id in response.acknowledged_results {
                        send(&input, json!({"ack":id})).await?;
                    }
                    for proof in response.acknowledged_proofs {
                        send(&input, json!({"proof_ack":proof})).await?;
                    }
                    for command in response.commands {
                        let parameters =
                            command.parameters.context("missing command parameters")?;
                        send(&input,json!({"command":{"id":command.id,"operation":command.operation,"parameters":parameters}})).await?;
                    }
                    tokio::time::sleep(Duration::from_secs(
                        response.heartbeat_secs.clamp(1, 10) as u64
                    ))
                    .await;
                }
                Err(e) => {
                    tracing::warn!(error=%e,"node heartbeat rejected; local execution continues");
                    client = None;
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }
            }
        }
        #[allow(unreachable_code)]
        Ok::<_, anyhow::Error>(())
    };
    tokio::select! {result=heartbeat=>{result?;},_=stopped()=>{},status=child.wait()=>{anyhow::bail!("the bridge exited: {:?}",status?);}}
    log_task.abort();
    reader.abort();
    let _ = child.kill().await;
    // Stopped: nothing of this agent reports any more.
    end_session(endpoint, auth, &a.name, &session).await;
    Ok(())
}

/// The node log this machine reported for a replica (`ENTRY-N`) or pod (`ENTRY@KEY`). Only
/// a path the bridge itself reported, and only a node log, is ever read.
fn log_path(report: &Value, target: &str) -> Option<PathBuf> {
    let name = format!("{target}.node.log");
    report["apps"]
        .as_array()?
        .iter()
        .flat_map(|app| app["logs"].as_array().into_iter().flatten())
        .filter_map(Value::as_str)
        .map(PathBuf::from)
        .find(|path| {
            path.is_absolute()
                && path.file_name().is_some_and(|f| f == name.as_str())
                && !path
                    .components()
                    .any(|c| c == std::path::Component::ParentDir)
        })
}

async fn serve_log(
    http: reqwest::Client,
    scheduler: String,
    secret: String,
    worker: String,
    session: String,
    path: Option<PathBuf>,
    request: LogRequest,
) {
    if request.ticket.len() != 64 || !request.ticket.bytes().all(|b| b.is_ascii_hexdigit()) {
        return;
    }
    let read = match path {
        Some(path) => {
            let (lines, offset) = (request.lines, request.offset);
            tokio::task::spawn_blocking(move || match offset {
                Some(offset) => logs::since(&path, offset),
                None => logs::tail(&path, lines),
            })
                .await
                .map_err(|_| "unavailable")
                .and_then(|r| {
                    r.map_err(|e| {
                        if e.kind() == std::io::ErrorKind::NotFound {
                            "missing"
                        } else {
                            "unavailable"
                        }
                    })
                })
        }
        None => Err("unconfigured"),
    };
    let mut reply = http
        .post(format!(
            "{}/internal/app-logs/{}",
            scheduler.trim_end_matches('/'),
            request.ticket
        ))
        .bearer_auth(secret)
        .header("x-fleet-worker", worker)
        .header("x-fleet-session", session)
        .timeout(Duration::from_secs(10));
    reply = match read {
        Ok((bytes, offset)) => reply.header("x-fleet-log-offset", offset).body(bytes),
        Err(code) => reply.header("x-fleet-log-error", code),
    };
    if let Err(error) = reply.send().await.and_then(|r| r.error_for_status()) {
        tracing::debug!(%error, "log reply failed; the client may retry");
    }
}

/// The storage handler stops at the first root that does not exist, so those go last: one
/// app's missing root must not hide the others' proofs.
fn existing_first(mut roots: Vec<PathBuf>) -> Vec<PathBuf> {
    roots.sort_by_key(|root| !root.is_dir());
    roots
}

async fn fetch_proof(
    http: reqwest::Client,
    scheduler: &str,
    secret: &str,
    worker: &str,
    session: &str,
    binary: PathBuf,
    roots: Vec<PathBuf>,
    fetch: ProofFetch,
) -> Result<()> {
    anyhow::ensure!(
        fetch.ticket.len() == 64 && fetch.ticket.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid fetch ticket"
    );
    let mut command = tokio::process::Command::new(binary);
    command.arg("fetch-artifact");
    for root in existing_first(roots) {
        command.arg("--storage-root").arg(root);
    }
    command
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    let result = async {
        let mut child = command.spawn()?;
        let mut stdin = child.stdin.take().unwrap();
        stdin.write_all(&serde_json::to_vec(&fetch)?).await?;
        drop(stdin);
        let mut bytes = Vec::new();
        child
            .stdout
            .take()
            .unwrap()
            .take(fleet_proto::artifacts::MAX_OUTPUT + 1)
            .read_to_end(&mut bytes)
            .await?;
        anyhow::ensure!(
            bytes.len() as u64 <= fleet_proto::artifacts::MAX_OUTPUT,
            "artifact exceeds size limit"
        );
        let status = child.wait().await?;
        Ok::<_, anyhow::Error>((status, bytes))
    };
    let result = tokio::time::timeout(Duration::from_secs(20), result).await;
    let mut request = http
        .post(format!(
            "{}/internal/proof-fetch/{}",
            scheduler.trim_end_matches('/'),
            fetch.ticket
        ))
        .bearer_auth(secret)
        .header("x-fleet-worker", worker)
        .header("x-fleet-session", session)
        .timeout(Duration::from_secs(30));
    request = match result {
        Ok(Ok((status, bytes))) if status.success() => request.body(bytes),
        Ok(Ok((status, _))) => request.header(
            "x-fleet-fetch-error",
            if status.code() == Some(4) {
                "missing"
            } else {
                "invalid"
            },
        ),
        _ => request.header("x-fleet-fetch-error", "unavailable"),
    };
    request.send().await?.error_for_status()?;
    Ok(())
}
async fn sync_logs(
    client: reqwest::Client,
    url: String,
    secret: String,
    worker: String,
    jobs_dir: PathBuf,
    snapshot: Arc<Mutex<Option<BridgeSnapshot>>>,
    input: Input,
) {
    loop {
        let jobs = {
            snapshot
                .lock()
                .await
                .as_ref()
                .and_then(|s| s.report["jobs"].as_array().cloned())
                .unwrap_or_default()
        };
        for job in jobs {
            let outcome = async {
                let Some(id) = job["id"].as_str() else {
                    return Ok(());
                };
                let Some(lease) = job["lease"].as_str() else {
                    return Ok(());
                };
                if !fleet_proto::artifacts::is_safe_id(id)
                    || !fleet_proto::artifacts::is_safe_id(lease)
                {
                    return Ok(());
                }
                let base = format!("{}/internal/jobs/{id}", url.trim_end_matches('/'));
                let request = |method, path: &str| {
                    client
                        .request(method, format!("{base}/{path}"))
                        .bearer_auth(&secret)
                        .header("x-fleet-worker", &worker)
                        .header("x-fleet-lease", lease)
                };
                let response = request(reqwest::Method::GET, "logs-offset")
                    .timeout(Duration::from_secs(10))
                    .send()
                    .await?
                    .error_for_status()?;
                let offset = response.json::<Value>().await?["offset"]
                    .as_u64()
                    .unwrap_or(0);
                let log = job["spec"]["log"]
                    .as_str()
                    .map(PathBuf::from)
                    .unwrap_or_else(|| jobs_dir.join(id).join("log"));
                let mut logs_done = true;
                match tokio::fs::File::open(log).await {
                    Ok(mut file) => {
                        let len = file.metadata().await?.len();
                        anyhow::ensure!(offset <= len, "local log is shorter than stored log");
                        if offset < len {
                            file.seek(std::io::SeekFrom::Start(offset)).await?;
                            let mut bytes = Vec::new();
                            file.take(1 << 20).read_to_end(&mut bytes).await?;
                            logs_done = offset + bytes.len() as u64 == len;
                            request(reqwest::Method::PUT, &format!("logs?offset={offset}"))
                                .body(bytes)
                                .timeout(Duration::from_secs(30))
                                .send()
                                .await?
                                .error_for_status()?;
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
                if job["logs_ready"].as_bool() != Some(true)
                    && logs_done
                    && job["cleaned"].as_bool() == Some(true)
                    && matches!(
                        job["status"]["state"].as_str(),
                        Some("succeeded" | "failed" | "cancelled" | "lost")
                    )
                {
                    send(&input, json!({"logs_ready":id,"lease":lease})).await?;
                }
                Ok::<_, anyhow::Error>(())
            }
            .await;
            if let Err(e) = outcome {
                tracing::debug!(error=%e,"job logs will retry");
            }
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_storage_roots_go_last() {
        let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (a, b) = (a.path().to_path_buf(), b.path().to_path_buf());
        let gone = a.join("gone");
        let roots = vec![gone.clone(), a.clone(), b.clone()];
        assert_eq!(existing_first(roots), [a, b, gone]);
    }

    #[test]
    fn a_replicas_or_pods_reported_node_log_is_found_by_its_name() {
        let report = json!({"apps": [
            {"name": "web", "logs": ["/logs/web-0.node.log", "/logs/web-1.node.log"]},
            {"name": "box", "logs": ["/logs/box@a1.node.log", "relative/box@b.node.log", "/logs/../box@c.node.log"]},
            {"name": "bare"},
        ]});
        let found = |target| log_path(&report, target);
        assert_eq!(found("web-1"), Some(PathBuf::from("/logs/web-1.node.log")));
        assert_eq!(found("box@a1"), Some(PathBuf::from("/logs/box@a1.node.log")));
        for unreported in ["web-2", "web", "box@b", "box@c", "bare-0"] {
            assert_eq!(found(unreported), None, "{unreported}");
        }
    }

    #[test]
    fn outbound_keeps_the_report_and_stamps_staleness_and_release() {
        let hardware = json!({"cpu_arch":"x86_64","gpus":[{"index":0,"name":"NVIDIA GeForce RTX 5090","architecture":"Blackwell"}]});
        let outbound = |r, stale, v| outbound(r, stale, v, &hardware);
        let fresh = outbound(json!({"version":3,"machine":"m","ready":true}), false, Some("0.1.5"));
        assert_eq!(fresh["version"], 3);
        assert_eq!(fresh["machine"], "m");
        assert_eq!(fresh["ready"], true);
        assert_eq!(fresh["agent_version"], "0.1.5");
        let stale = outbound(json!({"version":3,"machine":"m","ready":true}), true, Some("0.1.5"));
        assert_eq!(stale["ready"], false);
        assert_eq!(stale["agent_version"], "0.1.5");
        let unnamed = outbound(json!({"version":3,"machine":"m","ready":true}), false, None);
        assert!(unnamed.get("agent_version").is_none());
        assert_eq!(fresh["hardware"]["gpus"][0]["architecture"], "Blackwell");
        // What the agent sends must parse as the typed report it puts on the wire.
        let mut sent = fresh.clone();
        for k in ["total_gpus", "total_cpus", "free_gpus", "free_cpus"] { sent[k] = json!(0.0); }
        let typed: fleet_proto::fleet::model::v1::NodeReport = serde_json::from_value(sent).unwrap();
        assert_eq!(typed.hardware.unwrap().gpus[0].name, "NVIDIA GeForce RTX 5090");
    }

    /// A control plane that records the sessions agents end, with the token they sent.
    struct Ends(Arc<Mutex<Vec<(String, String, String)>>>);
    #[tonic::async_trait]
    impl fleet_proto::fleet::v1::worker_service_server::WorkerService for Ends {
        async fn heartbeat(&self, _: tonic::Request<WorkerHeartbeatRequest>,
        ) -> Result<tonic::Response<fleet_proto::fleet::v1::WorkerHeartbeatResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("not in this test"))
        }
        async fn end_session(&self, request: tonic::Request<WorkerEndSessionRequest>,
        ) -> Result<tonic::Response<fleet_proto::fleet::v1::WorkerEndSessionResponse>, tonic::Status> {
            let token = request.metadata().get("authorization").and_then(|v| v.to_str().ok()).unwrap_or("").to_owned();
            let r = request.into_inner();
            self.0.lock().await.push((r.worker_id, r.session, token));
            Ok(tonic::Response::new(fleet_proto::fleet::v1::WorkerEndSessionResponse {}))
        }
    }

    #[tokio::test]
    async fn a_stopping_agent_ends_its_own_session_with_its_token() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let ends = Arc::new(Mutex::new(Vec::new()));
        let incoming = tonic::transport::server::TcpIncoming::from_listener(listener, true, None).unwrap();
        tokio::spawn(tonic::transport::Server::builder()
            .add_service(fleet_proto::fleet::v1::worker_service_server::WorkerServiceServer::new(Ends(ends.clone())))
            .serve_with_incoming(incoming));
        let endpoint = Endpoint::from_shared(format!("http://{address}")).unwrap();
        end_session(endpoint, "Bearer secret".parse().unwrap(), "gpu-1", "session-1").await;
        assert_eq!(*ends.lock().await, [("gpu-1".to_string(), "session-1".to_string(), "Bearer secret".to_string())]);
    }

    #[tokio::test]
    async fn an_agent_stops_promptly_when_the_control_plane_is_out_of_reach() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener); // nothing listens there
        let endpoint = Endpoint::from_shared(format!("http://{address}")).unwrap().connect_timeout(Duration::from_secs(5));
        let started = Instant::now();
        end_session(endpoint, "Bearer secret".parse().unwrap(), "gpu-1", "session-1").await;
        assert!(started.elapsed() < Duration::from_secs(6), "{:?}", started.elapsed());
    }
}
