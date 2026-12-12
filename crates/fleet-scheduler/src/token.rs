//! Bearer authentication and SDK request signer recovery.

use std::str::FromStr;

use alloy_primitives::{Address, Signature};
use tonic::{metadata::MetadataValue, Request, Status};

pub const HEADER: &str = "authorization";

/// What a token may do. An administrator's token holds admin and may do everything; any
/// other holds some of read, submit and manage, within its namespace and tag.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Permission {
    /// List and inspect apps, batches, their jobs and the namespace.
    Read,
    /// Consume the control stream of an explicitly enrolled data router.
    RouterSync,
    /// Trusted backend: assert end-user identities and revoke sessions in its namespace.
    RouterDelegate,
    /// Submit proof and batch jobs; cancel a batch job.
    Submit,
    /// Register, delete, update, scale, enable and disable apps and batches.
    Manage,
    /// Namespaces, quotas, tokens, allocations, preemption and nodes, in any namespace.
    Admin,
}

impl Permission {
    /// The permissions a namespace's token may hold.
    pub const ISSUABLE: [Permission; 5] = [Permission::Read, Permission::Submit, Permission::Manage, Permission::RouterSync, Permission::RouterDelegate];

    pub fn name(self) -> &'static str {
        match self {
            Permission::Read => "read",
            Permission::RouterSync => "router_sync",
            Permission::RouterDelegate => "router_delegate",
            Permission::Submit => "submit",
            Permission::Manage => "manage",
            Permission::Admin => "admin",
        }
    }
}

/// Whether the caller holds `permission`; `None` is an administrator, who holds all of them,
/// as does a token with admin.
pub fn allowed(caller: Option<&fleet_proto::model::v1::Token>, permission: Permission) -> bool {
    caller.is_none_or(|c| c.permissions.iter().any(|p| p == permission.name() || p == Permission::Admin.name()))
}

/// A new administrator's token: its record (no namespace, the admin permission alone, a signer
/// address nobody holds the key of) and the secret its holder sends as `Bearer`.
pub fn new_admin_token(label: &str) -> (fleet_proto::model::v1::Token, String) {
    use rand::RngCore;
    use sha2::Digest;
    let random = |n: usize| {
        let mut bytes = vec![0u8; n];
        rand::rngs::OsRng.fill_bytes(&mut bytes);
        hex::encode(bytes)
    };
    let secret = random(48);
    let token = fleet_proto::model::v1::Token {
        id: random(16),
        address: random(20),
        label: label.into(),
        created_ms: crate::fleet::now_ms(),
        token_hash: Some(hex::encode(sha2::Sha256::digest(secret.as_bytes()))),
        permissions: vec![Permission::Admin.name().into()],
        ..Default::default()
    };
    (token, secret)
}

/// Constant-time comparison, so a wrong token leaks nothing through timing.
pub fn equal(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

pub fn bearer_matches(header: Option<&str>, token: &str) -> bool {
    header
        .and_then(|h| h.strip_prefix("Bearer "))
        .map_or(false, |got| equal(got.as_bytes(), token.as_bytes()))
}

/// A tonic interceptor that admits only requests carrying `Bearer <token>`.
#[derive(Clone)]
pub struct ClusterTokenVerifier(pub std::sync::Arc<String>);

impl tonic::service::Interceptor for ClusterTokenVerifier {
    fn call(&mut self, req: Request<()>) -> Result<Request<()>, Status> {
        let header = req.metadata().get(HEADER).and_then(|v| v.to_str().ok());
        if bearer_matches(header, &self.0) {
            Ok(req)
        } else {
            Err(Status::unauthenticated("missing or wrong cluster token"))
        }
    }
}

/// A tonic interceptor that adds `Bearer <token>` to outgoing requests.
#[derive(Clone)]
pub struct BearerTokenInterceptor(pub MetadataValue<tonic::metadata::Ascii>);

impl BearerTokenInterceptor {
    pub fn new(token: &str) -> anyhow::Result<Self> {
        Ok(Self(format!("Bearer {token}").parse()?))
    }
}

impl tonic::service::Interceptor for BearerTokenInterceptor {
    fn call(&mut self, mut req: Request<()>) -> Result<Request<()>, Status> {
        req.metadata_mut().insert(HEADER, self.0.clone());
        Ok(req)
    }
}

/// The message a job's signature signs, as its callers' signer signs it.
pub use fleet_stage_client::signed_message;

/// Recovers the signer of a request signature as produced by the SDK.
pub fn recover_signer(
    signature: &str,
    proof_id: &str,
    block_no: Option<u64>,
    seg_size: u32,
) -> anyhow::Result<Address> {
    let sig = Signature::from_str(signature.trim())
        .map_err(|e| anyhow::anyhow!("malformed signature: {e}"))?;
    let msg = signed_message(proof_id, block_no, seg_size);
    sig.recover_address_from_msg(msg.as_bytes())
        .map_err(|e| anyhow::anyhow!("signature does not recover: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bearer_check() {
        assert!(bearer_matches(Some("Bearer s3cret"), "s3cret"));
        assert!(!bearer_matches(Some("Bearer s3cre"), "s3cret"));
        assert!(!bearer_matches(Some("s3cret"), "s3cret"));
        assert!(!bearer_matches(None, "s3cret"));
    }

    use alloy_primitives::eip191_hash_message;
    use k256::ecdsa::SigningKey;

    fn sign(key: &SigningKey, msg: &str) -> String {
        let hash = eip191_hash_message(msg.as_bytes());
        let (sig, recid) = key.sign_prehash_recoverable(hash.as_slice()).unwrap();
        let mut bytes = sig.to_bytes().to_vec();
        bytes.push(27 + recid.to_byte());
        hex::encode(bytes)
    }

    #[test]
    fn recovers_the_signer_of_an_sdk_style_signature() {
        let key = SigningKey::from_slice(&[7u8; 32]).unwrap();
        let expected = Address::from_public_key(key.verifying_key());
        for (block_no, msg) in [(None, "p-1&0"), (Some(42), "p-1&42&0")] {
            let sig = sign(&key, msg);
            assert_eq!(recover_signer(&sig, "p-1", block_no, 0).unwrap(), expected);
            assert_eq!(
                recover_signer(&format!("0x{sig}"), "p-1", block_no, 0).unwrap(),
                expected
            );
        }
    }

    #[test]
    fn a_signature_over_another_request_recovers_someone_else() {
        let key = SigningKey::from_slice(&[7u8; 32]).unwrap();
        let expected = Address::from_public_key(key.verifying_key());
        let sig = sign(&key, "p-1&0");
        let got = recover_signer(&sig, "p-2", None, 0).unwrap();
        assert_ne!(got, expected);
    }

    /// trusted-shim's network prover, which the policy preflight submits with, keeps its own
    /// signer; what it sends must recover to its key here too.
    #[tokio::test]
    async fn trusted_shim_signer() {
        use fleet_proto::stage::v1::{self as stage, stage_service_server::{StageService, StageServiceServer}};
        use sha2::{Digest, Sha256};
        use std::sync::{Arc, Mutex};
        use trusted_shim::proof::{ProgramRef, ProofNetwork, ProofRequest};

        #[derive(Clone, Default)]
        struct Recorder(Arc<Mutex<Vec<stage::GenerateProofRequest>>>);
        #[tonic::async_trait]
        impl StageService for Recorder {
            async fn generate_proof(&self, request: tonic::Request<stage::GenerateProofRequest>)
                -> Result<tonic::Response<stage::GenerateProofResponse>, tonic::Status> {
                let request = request.into_inner();
                let proof_id = request.proof_id.clone();
                self.0.lock().unwrap().push(request);
                Ok(tonic::Response::new(stage::GenerateProofResponse {
                    status: stage::Status::Computing as i32, proof_id, ..Default::default()
                }))
            }
            async fn get_status(&self, _: tonic::Request<stage::GetStatusRequest>)
                -> Result<tonic::Response<stage::GetStatusResponse>, tonic::Status> {
                Err(tonic::Status::unimplemented("not used"))
            }
        }
        let recorder = Recorder::default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(tonic::transport::Server::builder().add_service(StageServiceServer::new(recorder.clone()))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)));

        let key = SigningKey::from_slice(&[7u8; 32]).unwrap();
        let elf = b"\x7fELF-policy-fixture".to_vec();
        let program = ProgramRef { kind: trusted_shim::contracts::ProofKind::PolicyEvaluation,
            program_sha256: hex::encode(Sha256::digest(&elf)), verifying_key_sha256: "00".repeat(32) };
        let channel = tonic_native::transport::Endpoint::from_shared(format!("http://{address}")).unwrap().connect_lazy();
        let network = trusted_shim::network::ZirenNetwork::from_channel(channel, "token", program.clone(), elf).unwrap()
            .with_fleet_signer(&key.to_bytes()).unwrap();
        network.submit(&ProofRequest { request_id: "job-1".into(), program, witness: vec![1], expected_public_values: vec![1] })
            .await.unwrap();
        let sent = recorder.0.lock().unwrap().pop().unwrap();
        assert_eq!(recover_signer(&sent.signature, &sent.proof_id, sent.block_no, sent.seg_size).unwrap(),
            Address::from_public_key(key.verifying_key()));
        server.abort();
    }

    #[test]
    fn stage_client_signer() {
        let signer = fleet_stage_client::Signer::from_hex(&"07".repeat(32)).unwrap();
        for (block_no, seg_size) in [(None, 0), (Some(42), 0), (Some(42), 22), (None, 22)] {
            let sig = signer.sign("p-1", block_no, seg_size).unwrap();
            assert_eq!(recover_signer(&sig, "p-1", block_no, seg_size).unwrap(), signer.address());
            assert_ne!(recover_signer(&sig, "p-1", block_no, seg_size + 1).unwrap(), signer.address());
        }
    }

}
