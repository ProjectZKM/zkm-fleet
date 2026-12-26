//! SDK protocol and payload storage belong to the app, outside Fleet's control plane.
use axum::{
    extract::{Path as HttpPath, State},
    http::StatusCode,
    response::{IntoResponse, Response as HttpResponse},
    routing::get,
};
use clap::Parser;
use fleet_proto::sdk::SubmitProofRequest;
use fleet_proto::{
    artifacts,
    fleet::v1::{ProofInputs, ProofKind, ProveRequest},
    stage::v1::{
        self as stage,
        stage_service_server::{StageService, StageServiceServer},
    },
};
use prost::Message;
use std::{
    collections::{HashMap, HashSet},
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::Mutex;
use tonic::{transport::Server, Request, Response, Status};

#[derive(Parser)]
pub struct ProofAppArgs {
    #[arg(long, default_value = "127.0.0.1:51010")]
    pub stage_addr: std::net::SocketAddr,
    #[arg(long, default_value = "127.0.0.1:51011")]
    pub http_addr: std::net::SocketAddr,
    #[arg(long)]
    pub scheduler: String,
    /// Public CA bundle when the scheduler uses an operator-issued certificate.
    #[arg(long)]
    pub scheduler_ca_file: Option<PathBuf>,
    #[arg(long)]
    pub storage_root: PathBuf,
    /// Immutable Fleet namespace ID for this app endpoint.
    #[arg(long)]
    pub namespace: String,
    /// The programs this endpoint proves (repeat); each is an app of the namespace.
    #[arg(long, required_unless_present = "any_program")]
    pub elf_id: Vec<String>,
    /// Prove every program of the namespace through its shared prover app (elf_id 64 zeros).
    #[arg(long, conflicts_with = "elf_id")]
    pub any_program: bool,
    #[arg(long)]
    pub elf_file: Vec<PathBuf>,
    /// Namespace user token for older SDKs on this loopback-only endpoint.
    #[arg(long)]
    pub token_file: Option<PathBuf>,
}

#[derive(Clone)]
struct PublicValuesCredential {
    bearer: String,
    app: String,
    job_id: String,
    expires: Instant,
}

pub struct ProofAppServer {
    pub storage_root: PathBuf,
    pub elf_ids: HashSet<String>,
    pub token_file: Option<PathBuf>,
    pub namespace: String,
    pub scheduler: String,
    pub public_values_url: String,
    client: reqwest::Client,
    capabilities: Mutex<HashMap<String, PublicValuesCredential>>,
    /// Program -> the namespace's app of it, as the scheduler named it.
    apps: Mutex<HashMap<String, String>>,
}

/// The endpoint's programs, from its command line. With `--any-program` it is just
/// `ANY_ELF_ID`: a mode label, never a program a request may name (see `accepts`).
pub fn check_args(args: &ProofAppArgs) -> anyhow::Result<Vec<String>> {
    if args.any_program {
        return Ok(vec![fleet_proto::ANY_ELF_ID.into()]);
    }
    anyhow::ensure!(
        !args.elf_id.iter().any(|id| id == fleet_proto::ANY_ELF_ID),
        "{} is the id of no program: use --any-program",
        fleet_proto::ANY_ELF_ID
    );
    Ok(args.elf_id.clone())
}

impl ProofAppServer {
    /// Whether the endpoint proves program `elf_id`.
    fn accepts(&self, elf_id: &str) -> bool {
        // Only a SHA-256 names a program: the id is also a file name under `elf/`.
        let program = elf_id.len() == 64
            && elf_id.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            && elf_id != fleet_proto::ANY_ELF_ID;
        program && (self.any_program() || self.elf_ids.contains(elf_id))
    }

    /// Whether the endpoint proves every program through the shared prover app.
    fn any_program(&self) -> bool {
        self.elf_ids.contains(fleet_proto::ANY_ELF_ID)
    }

    pub fn new(
        storage_root: PathBuf,
        namespace: String,
        elf_ids: Vec<String>,
        scheduler: String,
        public_values_url: String,
    ) -> anyhow::Result<Self> {
        let url = reqwest::Url::parse(&scheduler)?;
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
            "scheduler requires HTTPS outside loopback"
        );
        anyhow::ensure!(
            namespace.len() == 32
                && namespace
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
            "namespace must be an immutable namespace ID"
        );
        anyhow::ensure!(
            !elf_ids.is_empty()
                && elf_ids.iter().all(|id| id.len() == 64
                    && id
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))),
            "ELF ids must be SHA-256 hashes"
        );
        anyhow::ensure!(
            elf_ids.len() == 1 || !elf_ids.iter().any(|id| id == fleet_proto::ANY_ELF_ID),
            "the shared prover app's id is not mixed with programs"
        );
        std::fs::create_dir_all(storage_root.join("elf"))?;
        std::fs::create_dir_all(storage_root.join("inputs"))?;
        std::fs::create_dir_all(storage_root.join("outputs"))?;
        Ok(Self {
            storage_root: storage_root.canonicalize()?,
            namespace,
            elf_ids: elf_ids.into_iter().collect(),
            token_file: None,
            scheduler: scheduler.trim_end_matches('/').into(),
            public_values_url,
            client: reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(75))
                .build()?,
            capabilities: Mutex::new(HashMap::new()),
            apps: Mutex::new(HashMap::new()),
        })
    }

    fn bearer<T>(&self, request: &Request<T>) -> Result<String, Status> {
        if let Some(header) = request.metadata().get("authorization") {
            return header
                .to_str()
                .ok()
                .filter(|s| s.starts_with("Bearer ") && s.len() > 7)
                .map(String::from)
                .ok_or_else(|| Status::unauthenticated("invalid user authorization"));
        }
        let path = self
            .token_file
            .as_ref()
            .ok_or_else(|| Status::unauthenticated("user token required"))?;
        let token = fleet_proto::load_token(path)
            .map_err(|_| Status::unauthenticated("configured user token is unavailable"))?;
        Ok(format!("Bearer {token}"))
    }

    async fn call(
        &self,
        bearer: &str,
        method: reqwest::Method,
        path: &str,
        body: Option<&SubmitProofRequest>,
    ) -> Result<serde_json::Value, Status> {
        let mut request = self
            .client
            .request(method, format!("{}{path}", self.scheduler))
            .header("authorization", bearer);
        if let Some(body) = body {
            request = request.json(body);
        }
        let response = request
            .send()
            .await
            .map_err(|e| Status::unavailable(e.to_string()))?;
        let code = response.status();
        if !code.is_success() {
            let text = response.text().await.unwrap_or_default();
            return Err(match code.as_u16() {
                401 => Status::unauthenticated(text),
                403 => Status::permission_denied(text),
                404 => Status::not_found(text),
                _ => Status::unavailable(text),
            });
        }
        response
            .json()
            .await
            .map_err(|e| Status::internal(e.to_string()))
    }

    /// The token belongs to this endpoint's namespace; with a program, the token may use
    /// the namespace's app of it, whose name it returns.
    async fn authorize(&self, bearer: &str, elf_id: Option<&str>) -> Result<Option<String>, Status> {
        let access = self
            .call(bearer, reqwest::Method::GET, "/access", None)
            .await?;
        if access["namespace"].as_str() != Some(self.namespace.as_str()) {
            return Err(Status::permission_denied(
                "token does not belong to this app's namespace",
            ));
        }
        match elf_id {
            Some(elf_id) => self.app_for(bearer, elf_id).await.map(Some),
            None => Ok(None),
        }
    }

    /// The namespace's app of program `elf_id`, among the apps the token may use: in
    /// any-program mode, the shared prover app.
    async fn app_for(&self, bearer: &str, elf_id: &str) -> Result<String, Status> {
        let elf_id = if self.any_program() { fleet_proto::ANY_ELF_ID } else { elf_id };
        if let Some(app) = self.apps.lock().await.get(elf_id) {
            return Ok(app.clone());
        }
        let apps = self.call(bearer, reqwest::Method::GET, "/apps", None).await?;
        let app = apps.as_array().into_iter().flatten()
            .find(|a| a["namespace"].as_str() == Some(self.namespace.as_str())
                && a["proof"]["elf_id"].as_str() == Some(elf_id))
            .and_then(|a| a["name"].as_str())
            .ok_or_else(|| Status::permission_denied("the program is no app this token may use"))?
            .to_string();
        self.apps.lock().await.insert(elf_id.into(), app.clone());
        Ok(app)
    }

    fn store(
        &self,
        directory: &str,
        bytes: &[u8],
    ) -> anyhow::Result<fleet_proto::fleet::v1::ArtifactRef> {
        anyhow::ensure!(
            bytes.len() as u64 <= artifacts::MAX_INPUT,
            "app input exceeds size limit"
        );
        let path = self
            .storage_root
            .join(directory)
            .join(artifacts::hash(bytes));
        let reference = artifacts::reference(&path, bytes)?;
        if path.exists() {
            artifacts::read(&reference, &self.storage_root, artifacts::MAX_INPUT)?;
            return Ok(reference);
        }
        let temp = path.with_extension(uuid::Uuid::new_v4().to_string());
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        std::fs::rename(temp, &path)?;
        std::fs::File::open(path.parent().unwrap())?.sync_all()?;
        Ok(reference)
    }

    fn select_elf(&self, request: &stage::GenerateProofRequest) -> anyhow::Result<String> {
        let supplied = request
            .elf_id
            .as_ref()
            .map(|id| id.trim_start_matches("0x").to_ascii_lowercase());
        let id = if !request.elf_data.is_empty() {
            let hash = artifacts::hash(&request.elf_data);
            anyhow::ensure!(
                supplied.as_ref().is_none_or(|id| id == &hash),
                "ELF hash mismatch"
            );
            hash
        } else {
            supplied
                .or_else(|| {
                    (self.elf_ids.len() == 1 && !self.any_program())
                        .then(|| self.elf_ids.iter().next().unwrap().clone())
                })
                .ok_or_else(|| anyhow::anyhow!("ELF bytes or an ELF id required"))?
        };
        anyhow::ensure!(
            self.accepts(&id),
            "ELF does not belong to this app endpoint"
        );
        Ok(id)
    }

    /// Read only references from an authenticated job record, under this app's root.
    async fn read_output(&self, job: &serde_json::Value, name: &str) -> Result<Vec<u8>, Status> {
        let field = match name {
            "proof.json" => "proof",
            "public_values.bin" => "public_values",
            _ => return Err(Status::invalid_argument("invalid output name")),
        };
        if job["state"] != "succeeded"
            || job["namespace"].as_str() != Some(&self.namespace)
            || !job["elf_id"]
                .as_str()
                .is_some_and(|id| self.accepts(id))
        {
            return Err(Status::permission_denied(
                "output belongs to another app or is not complete",
            ));
        }
        let outputs: fleet_proto::fleet::v1::ProofOutputs =
            serde_json::from_value(job["outputs"].clone())
                .map_err(|_| Status::failed_precondition("local output references unavailable"))?;
        artifacts::validate_outputs(&outputs).map_err(|e| Status::data_loss(e.to_string()))?;
        let reference = if field == "proof" {
            outputs.proof.unwrap()
        } else {
            outputs.public_values.unwrap()
        };
        let root = self.storage_root.join("outputs");
        tokio::task::spawn_blocking(move || {
            artifacts::read(&reference, &root, artifacts::MAX_OUTPUT)
        })
        .await
        .map_err(|e| Status::internal(e.to_string()))?
        .map_err(|e| Status::data_loss(e.to_string()))
    }

    fn prepare(&self, request: &stage::GenerateProofRequest) -> anyhow::Result<SubmitProofRequest> {
        anyhow::ensure!(artifacts::is_safe_id(&request.proof_id), "invalid proof_id");
        let elf_id = self.select_elf(request)?;
        let kind = fleet_proto::sdk::kind_for(request.from_step, request.target_step)
            .map_err(anyhow::Error::msg)?;
        if let Some(id) = &request.shrink_strategy {
            let known = fleet_proto::sdk::SHRINK_STRATEGIES;
            anyhow::ensure!(
                kind == ProofKind::Compressed,
                "shrink_strategy needs a compressed proof (target_step InAgg); valid ids: {}",
                known.join(", ")
            );
            anyhow::ensure!(
                known.contains(&id.as_str()),
                "unknown shrink_strategy {id:?}; valid ids: {}",
                known.join(", ")
            );
        }
        let elf = if request.elf_data.is_empty() {
            let path = self.storage_root.join("elf").join(&elf_id);
            let bytes = std::fs::read(&path)?;
            let reference = artifacts::reference(&path, &bytes)?;
            anyhow::ensure!(reference.sha256 == elf_id, "cached ELF hash mismatch");
            reference
        } else {
            anyhow::ensure!(
                artifacts::hash(&request.elf_data) == elf_id,
                "ELF does not belong to this app"
            );
            self.store("elf", &request.elf_data)?
        };
        let stdin_buffer = if request.private_input_stream.is_empty() {
            vec![]
        } else {
            bincode::deserialize(&request.private_input_stream)?
        };
        let input = ProveRequest {
            job_id: request.proof_id.clone(),
            elf_id: elf_id.clone(),
            elf: vec![],
            stdin_buffer,
            receipts: if request.receipts.is_empty() {
                request.receipt_inputs.clone()
            } else {
                anyhow::ensure!(
                    request.receipt_inputs.is_empty() || request.receipt_inputs == request.receipts,
                    "conflicting receipts fields"
                );
                request.receipts.clone()
            },
            kind: kind as i32,
            shrink_strategy: request.shrink_strategy.clone(),
        };
        let reference = self.store("inputs", &input.encode_to_vec())?;
        Ok(SubmitProofRequest {
            proof_id: request.proof_id.clone(),
            elf_id: elf_id.clone(),
            signature: request.signature.clone(),
            block_no: request.block_no,
            seg_size: request.seg_size,
            from_step: request.from_step,
            target_step: request.target_step,
            inputs: ProofInputs {
                input: Some(reference),
                elf: Some(elf),
                output_root: artifacts::file_uri(&self.storage_root.join("outputs"))?,
            },
        })
    }
}

#[derive(Clone)]
pub struct ProofAppStageService(pub Arc<ProofAppServer>);
impl std::ops::Deref for ProofAppStageService {
    type Target = Arc<ProofAppServer>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

#[tonic::async_trait]
impl StageService for ProofAppStageService {
    async fn generate_proof(
        &self,
        request: Request<stage::GenerateProofRequest>,
    ) -> Result<Response<stage::GenerateProofResponse>, Status> {
        let bearer = self.bearer(&request)?;
        let elf_id = self
            .select_elf(request.get_ref())
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let app_name = self.authorize(&bearer, Some(&elf_id)).await?.expect("a program's app");
        let start = Instant::now();
        let app = self.clone();
        let request = request.into_inner();
        let metadata = tokio::task::spawn_blocking(move || app.prepare(&request))
            .await
            .map_err(|e| Status::internal(e.to_string()))?
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let stored_ms = start.elapsed().as_millis();
        let admission = Instant::now();
        let response = self
            .call(
                &bearer,
                reqwest::Method::POST,
                &format!("/apps/{app_name}/jobs"),
                Some(&metadata),
            )
            .await?;
        tracing::info!(proof_id=%metadata.proof_id,stored_ms,admission_ms=admission.elapsed().as_millis(),"proof submitted using app storage references");
        Ok(Response::new(stage::GenerateProofResponse {
            proof_id: metadata.proof_id,
            status: response["status"]
                .as_i64()
                .unwrap_or(stage::Status::InternalError as i64) as i32,
            error_message: response["error_message"].as_str().unwrap_or("").into(),
            ..Default::default()
        }))
    }

    async fn get_status(
        &self,
        request: Request<stage::GetStatusRequest>,
    ) -> Result<Response<stage::GetStatusResponse>, Status> {
        let bearer = self.bearer(&request)?;
        self.authorize(&bearer, None).await?;
        let id = request.into_inner().proof_id;
        if !artifacts::is_safe_id(&id) {
            return Err(Status::invalid_argument("invalid proof_id"));
        }
        // The job is one of this endpoint's apps'.
        let mut found = None;
        let mut elf_ids: Vec<&String> = self.elf_ids.iter().collect();
        elf_ids.sort();
        for elf_id in elf_ids {
            let Ok(app) = self.app_for(&bearer, elf_id).await else { continue };
            match self.call(&bearer, reqwest::Method::GET, &format!("/apps/{app}/jobs/{id}"), None).await {
                Ok(job) => {
                    found = Some((app, job));
                    break;
                }
                Err(e) if e.code() == tonic::Code::NotFound || e.code() == tonic::Code::PermissionDenied => {}
                Err(e) => return Err(e),
            }
        }
        let Some((app, job)) = found else {
            return Ok(Response::new(stage::GetStatusResponse {
                proof_id: id,
                status: stage::Status::Unspecified as i32,
                ..Default::default()
            }));
        };
        let elf_id = job["elf_id"]
            .as_str()
            .ok_or_else(|| Status::internal("job ELF missing"))?;
        // Fleet records admission failures without an ELF; SDKs still poll their IDs.
        let rejected = job["state"] == "failed" && elf_id.is_empty();
        if job["app"].as_str() != Some(app.as_str()) || (!rejected && !self.accepts(elf_id)) {
            return Err(Status::permission_denied(
                "job belongs to another app endpoint",
            ));
        }
        let mut response = stage::GetStatusResponse {
            proof_id: id,
            ..Default::default()
        };
        match job["state"].as_str().unwrap_or("") {
            "queued" | "running" => {
                response.status = stage::Status::Computing as i32;
                response.step = if job["state"] == "running" {
                    stage::Step::InProve
                } else {
                    stage::Step::Init
                } as i32;
            }
            "failed" => {
                response.status = stage::Status::from_str_name(
                    &job["fail_status"]
                        .as_str()
                        .unwrap_or("internal_error")
                        .to_ascii_uppercase(),
                )
                .unwrap_or(stage::Status::InternalError) as i32;
                response.step = stage::Step::End as i32;
            }
            "succeeded" => {
                response.proof_with_public_inputs = self.read_output(&job, "proof.json").await?;
                response.status = stage::Status::Success as i32;
                response.step = stage::Step::End as i32;
                response.total_steps = job["cycles"].as_u64().unwrap_or(0);
                response.proving_time = job["prove_ms"].as_u64().unwrap_or(0);
                response.elf_id = elf_id.as_bytes().to_vec();
                let key = uuid::Uuid::new_v4().simple().to_string();
                let mut capabilities = self.capabilities.lock().await;
                capabilities.retain(|_, c| c.expires > Instant::now());
                capabilities.insert(
                    key.clone(),
                    PublicValuesCredential {
                        bearer,
                        app,
                        job_id: job["id"].as_str().unwrap().into(),
                        expires: Instant::now() + Duration::from_secs(300),
                    },
                );
                response.public_values_url = format!(
                    "{}/public-values/{key}",
                    self.public_values_url.trim_end_matches('/')
                );
            }
            _ => response.status = stage::Status::InternalError as i32,
        }
        Ok(Response::new(response))
    }
}

async fn values(State(app): State<Arc<ProofAppServer>>, HttpPath(key): HttpPath<String>) -> HttpResponse {
    let capability = app
        .capabilities
        .lock()
        .await
        .get(&key)
        .filter(|c| c.expires > Instant::now())
        .cloned();
    let Some(capability) = capability else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let job = match app
        .call(
            &capability.bearer,
            reqwest::Method::GET,
            &format!("/apps/{}/jobs/{}", capability.app, capability.job_id),
            None,
        )
        .await
    {
        Ok(job) => job,
        Err(_) => return StatusCode::NOT_FOUND.into_response(),
    };
    let Some(elf_id) = job["elf_id"].as_str() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if app
        .authorize(&capability.bearer, Some(elf_id))
        .await
        .is_err()
    {
        return StatusCode::NOT_FOUND.into_response();
    }
    match app.read_output(&job, "public_values.bin").await {
        Ok(bytes) => bytes.into_response(),
        Err(e) => (
            StatusCode::from_u16(fleet_proto::sdk::http_status_code(e.code())).unwrap(),
            e.message().to_owned(),
        )
            .into_response(),
    }
}

pub fn router(app: Arc<ProofAppServer>) -> axum::Router {
    axum::Router::new()
        .route("/public-values/:key", get(values))
        .with_state(app)
}

pub async fn serve(args: ProofAppArgs) -> anyhow::Result<()> {
    anyhow::ensure!(
        args.stage_addr.ip().is_loopback() && args.http_addr.ip().is_loopback(),
        "app endpoint must bind loopback; use an authenticated HTTPS gateway for external access"
    );
    let elf_ids = check_args(&args)?;
    let mut app = ProofAppServer::new(
        args.storage_root,
        args.namespace,
        elf_ids,
        args.scheduler,
        format!("http://{}", args.http_addr),
    )?;
    app.token_file = args.token_file;
    if let Some(ca) = args.scheduler_ca_file {
        app.client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(75))
            .add_root_certificate(reqwest::Certificate::from_pem(&std::fs::read(ca)?)?)
            .build()?;
    }
    for elf in args.elf_file {
        let bytes = std::fs::read(elf)?;
        anyhow::ensure!(
            app.accepts(&artifacts::hash(&bytes)),
            "ELF is not configured for this endpoint"
        );
        app.store("elf", &bytes)?;
    }
    let app = Arc::new(app);
    let listener = tokio::net::TcpListener::bind(args.http_addr).await?;
    let http = axum::serve(listener, router(app.clone()));
    let stage = Server::builder()
        .add_service(
            StageServiceServer::new(ProofAppStageService(app))
                .max_decoding_message_size(1 << 30)
                .max_encoding_message_size(1 << 30),
        )
        .serve(args.stage_addr);
    tokio::select! {r=http=>r?,r=stage=>r?};
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn multiple_programs_are_allowlisted_and_legacy_receipts_are_preserved() {
        let storage = tempfile::tempdir().unwrap();
        let first = artifacts::hash(b"first");
        let second = artifacts::hash(b"second");
        let app = ProofAppServer::new(
            storage.path().into(),
            "a".repeat(32),
            vec![first.clone(), second.clone()],
            "http://127.0.0.1:9191".into(),
            "http://127.0.0.1:51011".into(),
        )
        .unwrap();
        for (bytes, id) in [(b"first".as_slice(), first), (b"second".as_slice(), second)] {
            let mut request = stage::GenerateProofRequest {
                proof_id: "job".into(),
                elf_data: bytes.into(),
                target_step: Some(stage::Step::InAgg as i32),
                receipt_inputs: vec![vec![1, 2, 3]],
                ..Default::default()
            };
            let metadata = app.prepare(&request).unwrap();
            assert_eq!(metadata.elf_id, id);
            let input = artifacts::read(
                metadata.inputs.input.as_ref().unwrap(),
                storage.path(),
                artifacts::MAX_INPUT,
            )
            .unwrap();
            assert_eq!(
                ProveRequest::decode(input.as_slice()).unwrap().receipts,
                vec![vec![1, 2, 3]]
            );
            request.elf_data.clear();
            request.elf_id = Some(id);
            assert!(app.prepare(&request).is_ok());
            request.receipts = vec![vec![4, 5]];
            assert!(app.prepare(&request).is_err());
        }
        assert!(app
            .select_elf(&stage::GenerateProofRequest::default())
            .is_err());
        assert!(app
            .select_elf(&stage::GenerateProofRequest {
                elf_data: b"other".to_vec(),
                ..Default::default()
            })
            .is_err());
    }

    fn any_app(storage: &std::path::Path) -> ProofAppServer {
        ProofAppServer::new(
            storage.into(),
            "a".repeat(32),
            vec![fleet_proto::ANY_ELF_ID.into()],
            "http://127.0.0.1:9191".into(),
            "http://127.0.0.1:51011".into(),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn any_program_endpoint_takes_every_program_by_its_elf() {
        let storage = tempfile::tempdir().unwrap();
        let app = any_app(storage.path());
        for elf in [b"first".as_slice(), b"second".as_slice()] {
            let request = stage::GenerateProofRequest {
                proof_id: "job".into(),
                elf_data: elf.into(),
                target_step: Some(stage::Step::InAgg as i32),
                ..Default::default()
            };
            assert_eq!(app.prepare(&request).unwrap().elf_id, artifacts::hash(elf));
            // Stored, so a later request may name it without the bytes.
            let named = stage::GenerateProofRequest {
                elf_id: Some(artifacts::hash(elf)),
                elf_data: vec![],
                ..request
            };
            assert!(app.prepare(&named).is_ok());
        }
        assert!(app.accepts(&artifacts::hash(b"anything")));
        assert!(!app.accepts(fleet_proto::ANY_ELF_ID));
    }

    #[test]
    fn a_shrink_strategy_is_stored_only_for_compressed_proofs() {
        let storage = tempfile::tempdir().unwrap();
        let app = any_app(storage.path());
        let prepare = |strategy: Option<&str>, target: stage::Step| {
            app.prepare(&stage::GenerateProofRequest {
                proof_id: "job".into(),
                elf_data: b"program".to_vec(),
                target_step: Some(target as i32),
                shrink_strategy: strategy.map(Into::into),
                ..Default::default()
            })
        };
        let stored = |strategy| {
            let metadata = prepare(strategy, stage::Step::InAgg).unwrap();
            let input = metadata.inputs.input.as_ref().unwrap();
            let bytes = artifacts::read(input, storage.path(), artifacts::MAX_INPUT).unwrap();
            ProveRequest::decode(bytes.as_slice()).unwrap()
        };
        for id in fleet_proto::sdk::SHRINK_STRATEGIES {
            let input = stored(Some(id));
            assert_eq!(input.shrink_strategy.as_deref(), Some(id));
            assert_eq!(input.kind, ProofKind::Compressed as i32);
        }
        assert_eq!(stored(None).shrink_strategy, None);

        for (id, target) in [
            ("md5-v1", stage::Step::InAgg),
            ("", stage::Step::InAgg),
            ("keccak256-v1", stage::Step::InSnark),
        ] {
            let error = prepare(Some(id), target).unwrap_err().to_string();
            assert!(error.contains("keccak256-v1, sha256-v1, blake3-v1"), "{id}: {error}");
        }
    }

    /// Over gRPC: every strategy is submitted, and a bad one is INVALID_ARGUMENT before
    /// anything is submitted.
    #[tokio::test]
    async fn generate_proof_takes_each_shrink_strategy_and_refuses_others() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        let namespace = "a".repeat(32);
        let access = serde_json::json!({ "namespace": namespace });
        let apps = serde_json::json!([{
            "name": "prover",
            "namespace": namespace,
            "proof": { "elf_id": fleet_proto::ANY_ELF_ID },
        }]);
        let submitted = Arc::new(AtomicUsize::new(0));
        let counter = submitted.clone();
        let submit = move || {
            counter.fetch_add(1, SeqCst);
            async { axum::Json(serde_json::json!({ "status": 1 })) }
        };
        let scheduler = axum::Router::new()
            .route("/access", get(move || async move { axum::Json(access) }))
            .route("/apps", get(move || async move { axum::Json(apps) }))
            .route("/apps/prover/jobs", axum::routing::post(submit));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, scheduler).await.unwrap() });

        let storage = tempfile::tempdir().unwrap();
        let app = ProofAppServer::new(
            storage.path().into(),
            namespace,
            vec![fleet_proto::ANY_ELF_ID.into()],
            format!("http://{address}/"),
            "http://127.0.0.1:51011".into(),
        )
        .unwrap();
        let service = ProofAppStageService(Arc::new(app));
        let generate = |proof_id: &str, strategy: &str, target: stage::Step| {
            let mut request = Request::new(stage::GenerateProofRequest {
                proof_id: proof_id.into(),
                elf_data: b"program".to_vec(),
                target_step: Some(target as i32),
                shrink_strategy: Some(strategy.into()),
                ..Default::default()
            });
            let bearer = "Bearer user".parse().unwrap();
            request.metadata_mut().insert("authorization", bearer);
            service.generate_proof(request)
        };

        for id in fleet_proto::sdk::SHRINK_STRATEGIES {
            let job = format!("job-{id}");
            let response = generate(&job, id, stage::Step::InAgg).await.expect(id);
            assert_eq!(response.get_ref().proof_id, job);
        }
        let accepted = submitted.load(SeqCst);
        assert_eq!(accepted, fleet_proto::sdk::SHRINK_STRATEGIES.len());

        for (id, target) in [
            ("md5-v1", stage::Step::InAgg),
            ("", stage::Step::InAgg),
            ("keccak256-v1", stage::Step::InSnark),
        ] {
            let error = generate("refused", id, target).await.unwrap_err();
            let code = error.code();
            assert_eq!(code, tonic::Code::InvalidArgument, "{id:?}: {error}");
        }
        assert_eq!(submitted.load(SeqCst), accepted, "refused yet submitted");
    }

    #[test]
    fn any_program_is_not_mixed_with_programs() {
        // Mixed, it would accept every program yet look each up by its own id.
        let storage = tempfile::tempdir().unwrap();
        assert!(ProofAppServer::new(
            storage.path().into(),
            "a".repeat(32),
            vec![fleet_proto::ANY_ELF_ID.into(), artifacts::hash(b"first")],
            "http://127.0.0.1:9191".into(),
            "http://127.0.0.1:51011".into(),
        )
        .is_err());
    }

    #[tokio::test]
    async fn any_program_endpoint_needs_a_real_program() {
        let storage = tempfile::tempdir().unwrap();
        let app = any_app(storage.path());
        assert!(
            app.select_elf(&stage::GenerateProofRequest::default()).is_err(),
            "no ELF and no id"
        );
        // A valid proof id, so the request fails for the missing ELF, not for its id.
        let unseen = stage::GenerateProofRequest {
            proof_id: "job".into(),
            elf_id: Some(artifacts::hash(b"never-sent")),
            ..Default::default()
        };
        assert!(app.prepare(&unseen).is_err(), "named but never stored");
        let zero = stage::GenerateProofRequest {
            elf_id: Some(fleet_proto::ANY_ELF_ID.into()),
            ..Default::default()
        };
        assert!(app.select_elf(&zero).is_err(), "the reserved id");
    }

    #[test]
    fn any_program_flag_replaces_elf_ids() {
        let base = [
            "fleet-proof-app", "--scheduler", "http://127.0.0.1:1", "--storage-root", "/tmp/x",
            "--namespace", "n",
        ];
        assert!(ProofAppArgs::try_parse_from(base.iter().chain(&["--any-program"])).unwrap().any_program);
        assert!(ProofAppArgs::try_parse_from(base.iter().chain(&["--any-program", "--elf-id", "ab"])).is_err());
        assert!(ProofAppArgs::try_parse_from(base).is_err(), "one of the two is required");
        // `serve` refuses `--elf-id 000…0`: the mode is chosen with the flag.
        let zero = ProofAppArgs::try_parse_from(base.iter().chain(&["--elf-id", fleet_proto::ANY_ELF_ID])).unwrap();
        assert!(check_args(&zero).is_err());
    }

    #[test]
    fn any_program_endpoint_takes_only_program_ids() {
        // Review finding: an id is a file name under elf/, so only a SHA-256 may name one.
        let storage = tempfile::tempdir().unwrap();
        let app = any_app(storage.path());
        let outside = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(outside.path(), b"not this endpoint's").unwrap();
        for id in [
            outside.path().to_str().unwrap().to_string(),
            "../../etc/hostname".to_string(),
            "not-a-hash".to_string(),
        ] {
            let request = stage::GenerateProofRequest {
                proof_id: "job".into(),
                elf_id: Some(id.clone()),
                ..Default::default()
            };
            let error = app.select_elf(&request).unwrap_err().to_string();
            assert!(error.contains("does not belong"), "{id}: {error}");
            assert!(!app.accepts(&id), "{id}");
        }
    }
}
