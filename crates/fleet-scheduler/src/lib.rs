pub mod check;
pub mod config;
pub mod control;
pub mod explorer;
pub mod fleet;
pub mod http;
pub mod placement;
pub mod preemption;
pub mod proof_api;
pub mod log_relay;
pub mod proof_fetch;
pub mod quota;
pub mod workloads;
pub mod store;
pub mod token;
pub mod router_control;
pub mod policy_gateway;
mod runtime_delivery;
mod openshell;

use std::future::IntoFuture;
use std::sync::Arc;

use tokio::sync::watch;
use tonic::transport::{Identity, Server, ServerTlsConfig};

use fleet_proto::fleet::v1::control_service_server::ControlServiceServer;

/// How long a stopping scheduler waits for the calls in flight. Nodes and callers wait for
/// the next one meanwhile, so it stays well under a node's `node_stale_secs`.
const DRAIN: std::time::Duration = std::time::Duration::from_secs(10);

/// Resolves on SIGTERM or Ctrl-C.
async fn terminated() {
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .expect("SIGTERM handler");
    tokio::select! {
        _ = term.recv() => {}
        _ = tokio::signal::ctrl_c() => {}
    }
}

/// Starts every listener and the dispatcher; returns when one of them stops, or after a
/// graceful stop on SIGTERM: listeners close, waits for nodes end, and other calls in flight
/// have `DRAIN` to finish. The listeners open before the records load, so a call made
/// meanwhile waits for its answer instead of being refused.
pub async fn serve(cfg: config::SchedulerConfig) -> anyhow::Result<()> {
    let cluster_token = fleet_proto::load_token(&cfg.cluster_token_file)?;
    let explorer_names = explorer::names_key(&cluster_token);
    let control_listener = tokio::net::TcpListener::bind(&cfg.control_addr).await?;
    let http_listener = tokio::net::TcpListener::bind(&cfg.http_addr).await?;
    let explorer_listener = match &cfg.explorer {
        Some(e) => Some(tokio::net::TcpListener::bind(&e.listen).await?),
        None => None,
    };
    let (store, _leader_lock): (Arc<dyn store::Store>, Option<store::PgLeaderLock>) =
        match &cfg.database_url {
            Some(url) => {
                let pg = store::PgStore::connect(url).await?;
                let lock = pg.acquire_leader_lock().await?;
                (Arc::new(pg), Some(lock))
            }
            None => {
                tracing::warn!("no database_url: jobs and tokens are kept in memory only");
                (Arc::new(store::MemoryStore::default()), None)
            }
        };
    let fleet = fleet::Scheduler::new(cfg.clone(), store, cluster_token.clone());
    let mut tokens = fleet.load_tokens().await?;
    if cfg.database_url.is_none() {
        // Nothing outside this process can issue one into memory: it issues its own.
        let path = cfg.data_dir.join("admin.token");
        let (admin, secret) = token::new_admin_token("in-memory scheduler");
        fleet.add_user_token(&admin.id, &admin.address, &admin.label, admin.token_hash.clone(), None, None, admin.permissions.clone()).await?;
        std::fs::create_dir_all(&cfg.data_dir)?;
        let _ = std::fs::remove_file(&path);
        write_secret(&path, &secret)?;
        tracing::warn!(path = %path.display(), "administrator token for this in-memory scheduler");
        tokens += 1;
    }
    let apps = fleet.load_apps().await?;
    let recovered = fleet.recover().await?;
    tracing::info!(
        tokens,
        apps,
        recovered_jobs = recovered,
        "scheduler state loaded"
    );

    let (stop_tx, stop_rx) = watch::channel(false);
    let stopping = move || {
        let mut rx = stop_rx.clone();
        async move {
            let _ = rx.wait_for(|stop| *stop).await;
        }
    };
    let workloads = Arc::new(workloads::WorkloadController::new(
        fleet.clone(),
        cluster_token.clone(),
    )?);
    let worker_service = tonic::codegen::InterceptedService::new(
        fleet_proto::fleet::v1::worker_service_server::WorkerServiceServer::new(
            workloads::NodeControlService(workloads.clone()),
        )
        .max_decoding_message_size(16 << 20)
        .max_encoding_message_size(16 << 20),
        token::ClusterTokenVerifier(Arc::new(cluster_token.clone())),
    );
    let control = tonic::codegen::InterceptedService::new(
        ControlServiceServer::new(control::ProverControlService {
            fleet: fleet.clone(),
        }),
        token::ClusterTokenVerifier(Arc::new(cluster_token)),
    );
    let mut control_server = Server::builder();
    if let Some(tls) = &cfg.control_tls {
        fleet_proto::initialize_tls();
        let identity = Identity::from_pem(
            std::fs::read(&tls.cert_path)?,
            std::fs::read(&tls.key_path)?,
        );
        control_server = control_server.tls_config(ServerTlsConfig::new().identity(identity))?;
    } else {
        tracing::warn!("control API without TLS: keep it on a trusted private network");
    }
    let control_task = control_server
        .add_service(control)
        .add_service(worker_service)
        .serve_with_incoming_shutdown(
            tonic::transport::server::TcpIncoming::from_listener(control_listener, true, None).map_err(anyhow::Error::msg)?,
            stopping(),
        );

    let http_state = http::HttpState {
        fleet: fleet.clone(),
        workloads: workloads.clone(),
    };
    let http = http::router(http_state);
    let http_task = http::serve(http_listener, http, stopping());
    // The public explorer, when configured: a listener of its own, so that only it is exposed.
    let explorer_task = match cfg.explorer.as_ref().zip(explorer_listener) {
        Some((e, listener)) => {
            tracing::info!(explorer = %e.listen, namespaces = e.namespaces.len(), "public explorer listening");
            Some(http::serve(listener, explorer::router(workloads.clone(), e.clone(), explorer_names), stopping()))
        }
        None => None,
    };
    let explorer_task = async move {
        match explorer_task {
            Some(t) => t.await,
            None => Ok(()),
        }
    };

    tracing::info!(control = %cfg.control_addr, http = %cfg.http_addr, "listening");
    let dispatcher = tokio::spawn(fleet.clone().dispatch_loop());
    let policy = workloads.policy.clone();
    let compute_controller = workloads.clone();
    let readiness_controller = workloads.clone();
    let readiness_observer = cfg.policy_gateway.as_ref().and_then(|p| p.openshell.as_ref())
        .and_then(|o| o.gateway.as_ref()).map(openshell::Observer::new).transpose()?;
    let readiness_loop = async move {
        if let Some(observer) = readiness_observer { observer.run(readiness_controller).await; }
        std::future::pending::<()>().await;
    };
    let openshell_cfg = cfg.policy_gateway.as_ref().and_then(|p| p.openshell.as_ref()).cloned();
    let compute_loop = async move {
        match openshell_cfg {
            // The gateway lives as long as the scheduler: the select below drops it on exit.
            Some(o) => openshell::run_gateway(compute_controller, o).await,
            None => std::future::pending().await,
        }
    };
    let receipt_loop = async move {
        if let Some(policy) = policy { policy.receipt_loop().await; }
        std::future::pending::<()>().await;
    };
    let launch_loop = openshell::launch_loop(workloads.clone());
    if let Some(days) = cfg.history_days {
        let w = workloads.clone();
        tokio::spawn(async move {
            loop {
                if let Err(e) = w.forget_history(days).await {
                    tracing::error!(error = %e, "finished batch jobs are not forgotten");
                }
                tokio::time::sleep(std::time::Duration::from_secs(86_400)).await;
            }
        });
    }
    let dispatch_loop = tokio::spawn(workloads.dispatch_loop());
    let f = fleet.clone();
    tokio::spawn(async move {
        terminated().await;
        f.stop_dispatching();
        tracing::info!("stopping: finishing calls in flight");
        let _ = stop_tx.send(true);
    });
    let drained = stopping();
    let cut = async move {
        drained.await;
        tokio::time::sleep(DRAIN).await;
    };
    let servers = async {
        tokio::try_join!(
            anyhow_of(control_task),
            http_task,
            explorer_task
        )?;
        tracing::info!("stopped");
        anyhow::Ok(())
    };
    tokio::select! {
        r = servers => r?,
        _ = cut => tracing::warn!("stopped with calls still in flight"),
        r = dispatcher => r?,
        r = dispatch_loop => r??,
        _ = receipt_loop => anyhow::bail!("policy receipt worker stopped"),
        _ = launch_loop => anyhow::bail!("OpenShell launch worker stopped"),
        _ = readiness_loop => anyhow::bail!("OpenShell readiness observer stopped"),
        _ = compute_loop => anyhow::bail!("OpenShell compute extension stopped"),
    }
    Ok(())
}

/// Issues an administrator's token into the configured database: its secret goes to `out`
/// (0600, never overwritten), its record to the database, where a running scheduler finds it
/// within a heartbeat.
pub async fn issue_admin_token(cfg: &config::SchedulerConfig, label: &str, out: &std::path::Path) -> anyhow::Result<store::Token> {
    use store::Store;
    let url = cfg.database_url.as_deref()
        .ok_or_else(|| anyhow::anyhow!("no database_url: an in-memory scheduler writes its own admin token to data_dir/admin.token"))?;
    let pg = store::PgStore::connect(url).await?;
    let (admin, secret) = token::new_admin_token(label);
    write_secret(out, &secret)?;
    if let Err(e) = pg.add_token(&admin).await {
        let _ = std::fs::remove_file(out);
        return Err(e);
    }
    Ok(admin)
}

fn write_secret(path: &std::path::Path, secret: &str) -> anyhow::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let mut f = std::fs::OpenOptions::new().write(true).create_new(true).mode(0o600).open(path)
        .map_err(|e| anyhow::anyhow!("creating {}: {e}", path.display()))?;
    f.write_all(format!("{secret}\n").as_bytes())?;
    Ok(())
}

async fn anyhow_of<E: Into<anyhow::Error>>(
    f: impl IntoFuture<Output = Result<(), E>>,
) -> anyhow::Result<()> {
    f.await.map_err(Into::into)
}
