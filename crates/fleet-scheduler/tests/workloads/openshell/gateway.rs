//! Opt-in fixtures for the pinned, unmodified gateway and for the embedded one behind the
//! packaged Envoy. Certificates are ephemeral.
use super::*;
use std::{path::Path, process::Command};
fn openssl(root: &Path, args: &[&str]) {
    let output = Command::new("openssl")
        .current_dir(root)
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "test certificate generation failed"
    );
}
pub(super) fn port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// Test CA, server (`localhost`, `openshell-gateway`, 127.0.0.1) and `OU=operator` client
/// certificates, launch-signing keys and `gateway.toml` (with `extra` appended) in `root`.
fn credentials(root: &Path, allow_driver_config: bool, extra: &str) {
    std::fs::set_permissions(root, std::fs::Permissions::from_mode(0o700)).unwrap();

    openssl(
        root,
        &[
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            "ca.key",
            "-out",
            "ca.pem",
            "-days",
            "1",
            "-subj",
            "/CN=shim-test-ca",
        ],
    );
    for (name, subject, extension) in [
        (
            "server",
            "/CN=localhost",
            "subjectAltName=DNS:localhost,DNS:openshell-gateway,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n",
        ),
        (
            "client",
            "/CN=shim-test/OU=operator",
            "extendedKeyUsage=clientAuth\n",
        ),
    ] {
        openssl(
            root,
            &[
                "req",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-keyout",
                &format!("{name}.key"),
                "-out",
                &format!("{name}.csr"),
                "-subj",
                subject,
            ],
        );
        std::fs::write(root.join(format!("{name}.ext")), extension).unwrap();
        openssl(
            root,
            &[
                "x509",
                "-req",
                "-in",
                &format!("{name}.csr"),
                "-CA",
                "ca.pem",
                "-CAkey",
                "ca.key",
                "-CAcreateserial",
                "-days",
                "1",
                "-out",
                &format!("{name}.pem"),
                "-extfile",
                &format!("{name}.ext"),
            ],
        );
    }
    openssl(
        root,
        &["genpkey", "-algorithm", "ED25519", "-out", "jwt.key"],
    );
    openssl(
        root,
        &["pkey", "-in", "jwt.key", "-pubout", "-out", "jwt.pub"],
    );
    std::fs::write(root.join("jwt.kid"), "shim-acceptance").unwrap();
    let mut config = format!(
        "[openshell]\nversion=2\n[openshell.gateway.gateway_jwt]\nsigning_key_path={:?}\npublic_key_path={:?}\nkid_path={:?}\ngateway_id=\"shim-acceptance\"\n",
        root.join("jwt.key"), root.join("jwt.pub"), root.join("jwt.kid")
    );
    if allow_driver_config {
        config.push_str("[openshell.drivers.docker]\nallow_driver_config = true\n");
    }
    config.push_str(extra);
    std::fs::write(root.join("gateway.toml"), config).unwrap();
    // Fleet refuses certificates others may write, whatever the umask.
    for name in ["ca.pem", "client.pem"] {
        std::fs::set_permissions(root.join(name), std::fs::Permissions::from_mode(0o644)).unwrap();
    }
}

pub(super) async fn start(
    root: &Path,
    socket: &Path,
) -> (
    tokio::process::Child,
    protocol::open_shell_client::OpenShellClient<tonic_native::transport::Channel>,
) {
    start_at(root, socket, port(), false).await
}

/// `allow_driver_config` must equal what the compute socket advertises.
pub(super) async fn start_at(
    root: &Path,
    socket: &Path,
    api_port: u16,
    allow_driver_config: bool,
) -> (
    tokio::process::Child,
    protocol::open_shell_client::OpenShellClient<tonic_native::transport::Channel>,
) {
    let binary = std::env::var_os("OPENSHELL_GATEWAY_BINARY").expect("native gateway binary");
    credentials(root, allow_driver_config, "");
    let log = std::fs::File::create(root.join("gateway.log")).unwrap();
    let mut gateway = tokio::process::Command::new(binary)
        .args([
            "--bind-address",
            "127.0.0.1",
            "--port",
            &api_port.to_string(),
            "--health-port",
            &port().to_string(),
            "--metrics-port",
            &port().to_string(),
            "--enable-mtls-auth",
            "true",
            "--enable-operator-auth",
            "true",
            "--compute-driver",
            "docker",
        ])
        .arg("--compute-driver-socket")
        .arg(socket)
        .arg("--config")
        .arg(root.join("gateway.toml"))
        .arg("--db-url")
        .arg(format!(
            "sqlite://{}?mode=rwc",
            root.join("gateway.db").display()
        ))
        .arg("--tls-cert")
        .arg(root.join("server.pem"))
        .arg("--tls-key")
        .arg(root.join("server.key"))
        .arg("--tls-client-ca")
        .arg(root.join("ca.pem"))
        .env("XDG_STATE_HOME", root.join("state"))
        .env("XDG_CONFIG_HOME", root.join("config"))
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let client = operator(root, api_port, || {
        assert!(
            gateway.try_wait().unwrap().is_none(),
            "native gateway exited: {}",
            std::fs::read_to_string(root.join("gateway.log")).unwrap()
        );
    })
    .await;
    (gateway, client)
}

/// The operator's client for the gateway on `api_port`; `alive` panics once it has exited.
async fn operator(
    root: &Path,
    api_port: u16,
    mut alive: impl FnMut(),
) -> protocol::open_shell_client::OpenShellClient<tonic_native::transport::Channel> {
    let tls = tonic_native::transport::ClientTlsConfig::new()
        .ca_certificate(tonic_native::transport::Certificate::from_pem(
            std::fs::read(root.join("ca.pem")).unwrap(),
        ))
        .identity(tonic_native::transport::Identity::from_pem(
            std::fs::read(root.join("client.pem")).unwrap(),
            std::fs::read(root.join("client.key")).unwrap(),
        ));
    let endpoint =
        tonic_native::transport::Endpoint::from_shared(format!("https://127.0.0.1:{api_port}"))
            .unwrap()
            .tls_config(tls)
            .unwrap();
    let connected = tokio::time::timeout(Duration::from_secs(45), async {
        loop {
            if let Ok(c) = endpoint.connect().await {
                break c;
            }
            alive();
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("gateway readiness");
    protocol::open_shell_client::OpenShellClient::new(connected)
}

/// The gateway embedded in the scheduler's process, configured as installation.md
/// documents (operator certificates on, user mTLS off), behind the packaged Envoy
/// (`deploy/gateway.yaml.in`), which runs in Docker on the host network.
pub(super) struct Embedded {
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<anyhow::Result<()>>,
    envoy: String,
    /// The gateway's own listener, which the scheduler calls as an operator.
    pub api_port: u16,
    /// Envoy's HTTPS listener, the stand-in for port 8905.
    pub envoy_port: u16,
    pub ca: Vec<u8>,
}

pub(super) async fn start_embedded(
    root: &Path,
    c: Arc<WorkloadController>,
) -> (
    Embedded,
    protocol::open_shell_client::OpenShellClient<tonic_native::transport::Channel>,
) {
    std::fs::create_dir_all(root).unwrap();
    credentials(root, false, "[openshell.gateway.mtls_auth]\nenabled = false\noperator_enabled = true\n");
    let api_port = port();
    let path = |name: &str| root.join(name).display().to_string();
    let args = vec![
        "--bind-address".to_string(), "127.0.0.1".into(),
        "--port".into(), api_port.to_string(),
        "--health-port".into(), port().to_string(),
        "--config".into(), path("gateway.toml"),
        "--db-url".into(), format!("sqlite://{}?mode=rwc", path("gateway.db")),
        "--tls-cert".into(), path("server.pem"),
        "--tls-key".into(), path("server.key"),
        "--tls-client-ca".into(), path("ca.pem"),
    ];
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let task = tokio::spawn(crate::openshell::serve_embedded(c, args,
        Box::pin(async move { let _ = stopped.await; })));
    let client = operator(root, api_port, || assert!(!task.is_finished(), "the embedded gateway exited")).await;

    // Envoy reads the same CA and server certificate, which also names openshell-gateway.
    let envoy_dir = root.join("envoy");
    std::fs::create_dir_all(envoy_dir.join("tls")).unwrap();
    for (from, to) in [("ca.pem", "ca.pem"), ("server.pem", "server.pem"), ("server.key", "server.key")] {
        std::fs::copy(root.join(from), envoy_dir.join("tls").join(to)).unwrap();
    }
    let envoy_port = port();
    let template = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../deploy/gateway.yaml.in")).unwrap();
    assert!(template.contains("port_value: 8905") && template.contains("port_value: 17670"));
    // Envoy shares the host's network, so the scheduler's other listeners point at a closed
    // port: on a control host, 9191 and 51001 are the real scheduler's.
    let closed = port();
    std::fs::write(envoy_dir.join("gateway.yaml"), template
        .replace("@SCHEDULER_IP@", "127.0.0.1")
        .replace("port_value: 8905", &format!("port_value: {envoy_port}"))
        .replace("port_value: 17670", &format!("port_value: {api_port}"))
        .replace("port_value: 9191", &format!("port_value: {closed}"))
        .replace("port_value: 51001", &format!("port_value: {closed}"))).unwrap();
    let envoy = format!("fleet-openshell-envoy-{}", uuid::Uuid::new_v4().simple());
    let image = "envoyproxy/envoy:v1.35.3";
    let compose = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../deploy/docker-compose.yml")).unwrap();
    assert!(compose.contains(image), "the test runs the Envoy image Compose deploys");
    let user = format!("{}:{}", unsafe { libc::getuid() }, unsafe { libc::getgid() });
    let run = Command::new("docker")
        .args(["run", "-d", "--name", &envoy, "--network", "host", "--user", &user, "--mount"])
        .arg(format!("type=bind,src={},dst=/etc/zkm-fleet,readonly", envoy_dir.display()))
        .args([image, "-c", "/etc/zkm-fleet/gateway.yaml", "--log-level", "warn"])
        .output()
        .unwrap();
    assert!(run.status.success(), "docker run: {}", String::from_utf8_lossy(&run.stderr));
    let ca = std::fs::read(root.join("ca.pem")).unwrap();
    let embedded = Embedded { stop: Some(stop), task, envoy, api_port, envoy_port, ca };
    tokio::time::timeout(Duration::from_secs(60), async {
        while tokio::net::TcpStream::connect(("127.0.0.1", envoy_port)).await.is_err() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("Envoy never listened: {}", embedded.envoy_logs()));
    (embedded, client)
}

impl Embedded {
    /// A supervisor's client: no client certificate, through Envoy.
    pub(super) async fn supervisor(
        &self,
    ) -> protocol::open_shell_client::OpenShellClient<tonic_native::transport::Channel> {
        let tls = tonic_native::transport::ClientTlsConfig::new()
            .ca_certificate(tonic_native::transport::Certificate::from_pem(self.ca.clone()));
        let channel = tonic_native::transport::Endpoint::from_shared(format!(
            "https://127.0.0.1:{}", self.envoy_port))
            .unwrap()
            .tls_config(tls)
            .unwrap()
            .connect()
            .await
            .unwrap_or_else(|e| panic!("Envoy: {e}: {}", self.envoy_logs()));
        protocol::open_shell_client::OpenShellClient::new(channel)
    }

    pub(super) fn envoy_logs(&self) -> String {
        let out = Command::new("docker").args(["logs", &self.envoy]).output().unwrap();
        String::from_utf8_lossy(&out.stderr).into_owned()
    }

    pub(super) async fn stop(&mut self) {
        let _ = Command::new("docker").args(["rm", "-f", &self.envoy]).output();
        self.stop.take().unwrap().send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(30), &mut self.task)
            .await
            .expect("the embedded gateway stops")
            .unwrap()
            .unwrap();
    }
}

impl Drop for Embedded {
    fn drop(&mut self) {
        if self.stop.is_some() {
            let _ = Command::new("docker").args(["rm", "-f", &self.envoy]).output();
            self.task.abort();
        }
    }
}
