//! The Ziren SDK, used as it is: one `ProverClient` per node.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

use lru::LruCache;
use parking_lot::Mutex;
use tokio::sync::watch;
use tonic::{metadata::MetadataValue, Request, Status};

use fleet_proto::fleet::v1::{ProofKind, ProveRequest, ProveResponse};
use zkm_cuda::ZKMGpuServer;
use zkm_prover::ZKMProver;
use zkm_sdk::provers::{CudaProver, ErasedShrinkMode, ProofOpts};
use zkm_sdk::{
    ProverClient, ZKMProof, ZKMProofKind, ZKMProofWithPublicValues, ZKMProvingKey, ZKMStdin,
    ZKMVerifyingKey,
};

use crate::ProverArgs;

type Keys = Arc<(ZKMProvingKey, ZKMVerifyingKey)>;
type Outcome = Result<ProveResponse, (tonic::Code, String)>;

/// How long a node stays ready after its GPU server last answered Ready.
const READY_GRACE: Duration = Duration::from_secs(15);

/// Results kept for jobs whose caller went away (a scheduler restart): it asks again.
const FINISHED_KEPT: usize = 4;

struct ActiveProof {
    job_id: String,
    done: watch::Receiver<Option<Outcome>>,
}

pub struct ZirenProver {
    client: Arc<ProverClient>,
    backend: String,
    gpu_endpoint: String,
    keys: Mutex<LruCache<String, Keys>>,
    /// One proof at a time: the GPU server serialises anyway, and the CPU prover takes every core.
    /// Lock order: `running` before `finished`.
    running: Mutex<Option<ActiveProof>>,
    finished: Mutex<LruCache<String, Outcome>>,
    http: reqwest::Client,
    /// Last time the GPU server answered Ready.
    last_ready: Mutex<Option<Instant>>,
}

impl ZirenProver {
    pub async fn start(args: &ProverArgs) -> anyhow::Result<Self> {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()?;
        let client = match args.backend.as_str() {
            "cpu" => tokio::task::spawn_blocking(ProverClient::cpu).await?,
            "mock" => ProverClient::mock(),
            "cuda" => {
                let deadline = Instant::now() + Duration::from_secs(args.ready_timeout);
                while !gpu_ready(&http, &args.gpu_endpoint).await {
                    anyhow::ensure!(
                        Instant::now() < deadline,
                        "GPU server at {} never became ready",
                        args.gpu_endpoint
                    );
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }
                let endpoint = args.gpu_endpoint.clone();
                tokio::task::spawn_blocking(move || ProverClient {
                    prover: Box::new(CudaProver::new(
                        // Match the upstream CUDA client: proof generation is
                        // remote, so do not prewarm every CPU compose circuit.
                        ZKMProver::uninitialized(),
                        ZKMGpuServer::External { endpoint },
                    )),
                })
                .await?
            }
            other => anyhow::bail!("unknown backend {other}"),
        };
        Ok(Self {
            client: Arc::new(client),
            backend: args.backend.clone(),
            gpu_endpoint: args.gpu_endpoint.clone(),
            keys: Mutex::new(LruCache::new(
                NonZeroUsize::new(args.pk_cache.max(1)).unwrap(),
            )),
            running: Mutex::new(None),
            finished: Mutex::new(LruCache::new(NonZeroUsize::new(FINISHED_KEPT).unwrap())),
            http,
            last_ready: Mutex::new(None),
        })
    }

    pub fn zkm_version(&self) -> &str {
        zkm_sdk::ZKM_CIRCUIT_VERSION
    }

    /// A GPU server busy with a proof can answer Ready late; reporting the node not
    /// ready then keeps the scheduler from sending the next job for a heartbeat. So a
    /// node that is proving is ready, and one failed probe soon after a good one is a
    /// slow answer, not an outage (an unreachable server fails jobs as unavailable).
    pub async fn ready(&self) -> bool {
        if self.backend != "cuda" || self.running_job().is_some() {
            return true;
        }
        if gpu_ready(&self.http, &self.gpu_endpoint).await {
            *self.last_ready.lock() = Some(Instant::now());
            return true;
        }
        self.last_ready
            .lock()
            .is_some_and(|t| t.elapsed() < READY_GRACE)
    }

    pub fn cached(&self) -> Vec<String> {
        self.keys.lock().iter().map(|(k, _)| k.clone()).collect()
    }

    /// The job being proved, if any.
    pub fn running_job(&self) -> Option<String> {
        self.running.lock().as_ref().map(|r| r.job_id.clone())
    }

    async fn keys_for(&self, elf_id: &str, elf: Vec<u8>) -> Result<Keys, Status> {
        if let Some(k) = self.keys.lock().get(elf_id) {
            return Ok(k.clone());
        }
        if elf.is_empty() {
            return Err(Status::failed_precondition("elf_missing"));
        }
        let got = zkm_elf_id(&elf);
        if got != elf_id {
            return Err(Status::invalid_argument(format!(
                "elf does not hash to {elf_id} (got {got})"
            )));
        }
        let client = self.client.clone();
        let t = Instant::now();
        let keys = tokio::task::spawn_blocking(move || client.setup(&elf))
            .await
            .map_err(|e| Status::internal(format!("setup panicked: {e}")))?;
        tracing::info!(
            elf_id,
            setup_ms = t.elapsed().as_millis() as u64,
            "program set up"
        );
        let keys = Arc::new(keys);
        self.keys.lock().put(elf_id.to_string(), keys.clone());
        Ok(keys)
    }

    /// Starts the proof in its own task, so it finishes even when the caller goes away, or
    /// joins the running or a finished proof of the same job.
    pub async fn prove(self: &Arc<Self>, req: ProveRequest) -> Result<ProveResponse, Status> {
        let mut done = {
            let mut running = self.running.lock();
            if let Some(out) = self.finished.lock().get(&req.job_id) {
                tracing::info!(job = %req.job_id, "returning the result of a finished proof");
                return out.clone().map_err(|(code, msg)| Status::new(code, msg));
            }
            match &*running {
                Some(r) if r.job_id == req.job_id => {
                    tracing::info!(job = %req.job_id, "joining the running proof");
                    r.done.clone()
                }
                Some(_) => return Err(Status::resource_exhausted("node busy")),
                None => {
                    let (tx, rx) = watch::channel(None);
                    *running = Some(ActiveProof {
                        job_id: req.job_id.clone(),
                        done: rx.clone(),
                    });
                    let me = self.clone();
                    tokio::spawn(async move {
                        let job_id = req.job_id.clone();
                        let out = me
                            .run(req)
                            .await
                            .map_err(|s| (s.code(), s.message().to_string()));
                        {
                            let mut running = me.running.lock();
                            if out.is_ok() {
                                me.finished.lock().put(job_id, out.clone());
                            }
                            *running = None;
                        }
                        let _ = tx.send(Some(out));
                    });
                    rx
                }
            }
        };
        let out = done
            .wait_for(Option::is_some)
            .await
            .map_err(|_| Status::internal("the proof task ended"))?
            .clone();
        out.expect("waited for Some")
            .map_err(|(code, msg)| Status::new(code, msg))
    }

    async fn run(&self, req: ProveRequest) -> Result<ProveResponse, Status> {
        let t0 = Instant::now();
        // A direct probe: ready() is true while this very job counts as running.
        if self.backend == "cuda" && !gpu_ready(&self.http, &self.gpu_endpoint).await {
            return Err(Status::unavailable("GPU server not ready"));
        }
        let kind = match ProofKind::try_from(req.kind).unwrap_or(ProofKind::Unspecified) {
            ProofKind::Core => ZKMProofKind::Core,
            ProofKind::Compressed => ZKMProofKind::Compressed,
            ProofKind::Groth16 => ZKMProofKind::Groth16,
            ProofKind::Plonk => ZKMProofKind::Plonk,
            ProofKind::CompressToGroth16 => ZKMProofKind::CompressToGroth16,
            ProofKind::Unspecified => {
                return Err(Status::invalid_argument("proof kind unspecified"))
            }
        };
        // Checked before the proof is made, not after.
        let shrink: Option<ErasedShrinkMode> = match req.shrink_strategy.as_deref() {
            None => None,
            Some(_) if kind != ZKMProofKind::Compressed => {
                return Err(Status::invalid_argument(
                    "shrink_strategy needs a compressed proof",
                ))
            }
            Some(id) => Some(ErasedShrinkMode::from_id(id).ok_or_else(|| {
                Status::invalid_argument(format!("unknown shrink_strategy {id:?}"))
            })?),
        };
        let keys = self.keys_for(&req.elf_id, req.elf).await?;
        let proofs = req
            .receipts
            .iter()
            .map(|r| bincode::deserialize(r))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| Status::invalid_argument(format!("receipt: {e}")))?;
        let stdin = ZKMStdin {
            buffer: req.stdin_buffer,
            ptr: 0,
            proofs,
        };
        let client = self.client.clone();
        let elf_id = req.elf_id.clone();
        let job_id = req.job_id.clone();
        let (proof, cycles, server_ms, execution_ms) = tokio::task::spawn_blocking(move || {
            // Clear any previous failed attempt's partial server timing.
            let _ = client.prover.take_prove_ms();
            let started = Instant::now();
            let r = client
                .prover
                .prove_with_cycles(&keys.0, &stdin, kind, Some(elf_id))
                .and_then(|(proof, cycles)| match &shrink {
                    Some(mode) => Ok((shrunk(&client, proof, mode)?, cycles)),
                    None => Ok((proof, cycles)),
                });
            // Both stopwatches cover the shrink too.
            let execution_ms = started.elapsed().as_millis() as u64;
            let server_ms = client.prover.take_prove_ms();
            r.map(|(p, c)| (p, c, server_ms, execution_ms))
        })
        .await
        .map_err(|e| Status::internal(format!("prover panicked: {e}")))?
        .map_err(|e| {
            // The GPU server went away mid-proof: not the job's fault, the scheduler retries it.
            let msg = format!("{e:#}");
            if msg.contains("error sending request") || msg.contains("onnection refused") {
                Status::unavailable(msg)
            } else {
                Status::internal(msg)
            }
        })?;
        if self.backend == "mock" {
            if let Some(ms) = std::env::var("FLEET_MOCK_DELAY_MS")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
            {
                tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
            }
        }
        let prove_ms = fleet_ziren_node::timing::prove_ms(&self.backend, server_ms, execution_ms)
            .map_err(|e| Status::failed_precondition(e.to_string()))?;
        let proof_json = serde_json::to_vec(&proof.proof)
            .map_err(|e| Status::internal(format!("encoding proof: {e}")))?;
        let wall_ms = t0.elapsed().as_millis() as u64;
        tracing::info!(job = %job_id, cycles, prove_ms, wall_ms, proof_bytes = proof_json.len(), "proved");
        Ok(ProveResponse {
            proof_json,
            public_values: proof.public_values.to_vec(),
            cycles,
            prove_ms,
            wall_ms,
            zkm_version: proof.zkm_version,
        })
    }
}

/// The compressed proof `proof`, shrunk under `mode` where the client proves.
fn shrunk(
    client: &ProverClient,
    mut proof: ZKMProofWithPublicValues,
    mode: &ErasedShrinkMode,
) -> anyhow::Result<ZKMProofWithPublicValues> {
    let ZKMProof::Compressed(reduced) = proof.proof else {
        anyhow::bail!("the prover returned a proof of another kind than compressed");
    };
    let opts = ProofOpts::default().zkm_prover_opts;
    proof.proof = ZKMProof::Shrink(client.prover.shrink_erased(*reduced, mode, opts)?);
    Ok(proof)
}

fn zkm_elf_id(elf: &[u8]) -> String {
    use sha2_digest::digest;
    digest(elf)
}

mod sha2_digest {
    use std::fmt::Write;

    pub fn digest(bytes: &[u8]) -> String {
        let h = <sha2::Sha256 as sha2::Digest>::digest(bytes);
        h.iter().fold(String::with_capacity(64), |mut s, b| {
            let _ = write!(s, "{b:02x}");
            s
        })
    }
}

/// `POST …/twirp/api.ProverService/Ready` in protobuf: an empty request, and
/// `{ready: true}` answers as the two bytes `08 01`.
async fn gpu_ready(http: &reqwest::Client, endpoint: &str) -> bool {
    let url = format!("{}/api.ProverService/Ready", endpoint.trim_end_matches('/'));
    match http
        .post(&url)
        .header("content-type", "application/protobuf")
        .body(Vec::<u8>::new())
        .send()
        .await
    {
        Ok(r) if r.status().is_success() => r
            .bytes()
            .await
            .map(|b| b.as_ref() == [0x08, 0x01])
            .unwrap_or(false),
        _ => false,
    }
}

#[derive(Clone)]
pub struct BearerTokenInterceptor(MetadataValue<tonic::metadata::Ascii>);

impl BearerTokenInterceptor {
    pub fn new(token: &str) -> anyhow::Result<Self> {
        Ok(Self(format!("Bearer {token}").parse()?))
    }
}

impl tonic::service::Interceptor for BearerTokenInterceptor {
    fn call(&mut self, mut req: Request<()>) -> Result<Request<()>, Status> {
        req.metadata_mut().insert("authorization", self.0.clone());
        Ok(req)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    /// The smallest guest: a 32-bit MIPS ELF of one segment that halts with exit code 0.
    fn halting_guest() -> Vec<u8> {
        const HEADERS: u32 = 52 + 32;
        const BASE: u32 = 0x1_0000;
        let code: [u32; 5] = [
            0x2402_0000, // addiu $v0, $zero, 0 (HALT)
            0x2404_0000, // addiu $a0, $zero, 0
            0x2405_0000, // addiu $a1, $zero, 0
            0x0000_000c, // syscall
            0x0000_0000, // nop
        ];
        let size = code.len() as u32 * 4;
        let mut elf = b"\x7fELF\x01\x01\x01".to_vec();
        elf.resize(16, 0);
        let half = |elf: &mut Vec<u8>, v: &[u16]| v.iter().for_each(|v| elf.extend(v.to_le_bytes()));
        let word = |elf: &mut Vec<u8>, v: &[u32]| v.iter().for_each(|v| elf.extend(v.to_le_bytes()));
        half(&mut elf, &[2, 8]); // ET_EXEC, EM_MIPS
        word(&mut elf, &[1, BASE, 52, 0, 0]); // version, entry, phoff, shoff, flags
        half(&mut elf, &[52, 32, 1, 40, 0, 0]); // header sizes and counts
        word(&mut elf, &[1, HEADERS, BASE, BASE, size, size, 5, 4]); // PT_LOAD, R+X
        word(&mut elf, &code);
        elf
    }

    fn request(job: &str, kind: ProofKind, strategy: Option<&str>) -> ProveRequest {
        let elf = halting_guest();
        ProveRequest {
            job_id: job.into(),
            elf_id: zkm_elf_id(&elf),
            elf,
            kind: kind as i32,
            shrink_strategy: strategy.map(Into::into),
            ..Default::default()
        }
    }

    /// One mock prover for every case: making one is the slow part.
    #[tokio::test]
    async fn a_compressed_job_is_shrunk_only_when_asked() {
        // The SDK's mock pre-builds every compose program, which takes many minutes in a
        // debug build, and uses none of them. An empty list builds none.
        std::env::set_var("ZIREN_PREWARM_BANDS", "");
        let args = ProverArgs::parse_from([
            "fleet-ziren-node", "--name", "n", "--backend", "mock", "--scheduler",
            "http://127.0.0.1:1", "--cluster-token-file", "/nonexistent",
        ]);
        let prover = Arc::new(ZirenProver::start(&args).await.unwrap());

        let plain = prover.prove(request("plain", ProofKind::Compressed, None)).await.unwrap();
        let proof: ZKMProof = serde_json::from_slice(&plain.proof_json).unwrap();
        assert!(matches!(proof, ZKMProof::Compressed(_)));

        for id in fleet_proto::sdk::SHRINK_STRATEGIES {
            let shrunk = prover
                .prove(request(&format!("shrunk-{id}"), ProofKind::Compressed, Some(id)))
                .await
                .expect(id);
            match serde_json::from_slice(&shrunk.proof_json).unwrap() {
                ZKMProof::Shrink(proof) => assert_eq!(proof.strategy(), id),
                _ => panic!("{id}: not a shrink proof"),
            }
            assert_eq!(shrunk.public_values, plain.public_values, "{id}");
            assert_eq!(shrunk.zkm_version, plain.zkm_version, "{id}");
            assert_eq!(shrunk.cycles, plain.cycles, "{id}");
        }

        for (job, kind, strategy) in [
            ("unknown", ProofKind::Compressed, "md5-v1"),
            ("groth16", ProofKind::Groth16, "keccak256-v1"),
        ] {
            let error = prover.prove(request(job, kind, Some(strategy))).await.unwrap_err();
            assert_eq!(error.code(), tonic::Code::InvalidArgument, "{job}: {error}");
        }
    }

    /// The endpoint checks ids against its own list, without the SDK.
    #[test]
    fn the_sdk_knows_every_strategy_the_endpoint_takes() {
        for id in fleet_proto::sdk::SHRINK_STRATEGIES {
            let mode: ErasedShrinkMode = ErasedShrinkMode::from_id(id).expect(id);
            assert_eq!(mode.id(), id);
        }
    }
}
