//! Calls a Fleet proof endpoint (`stage.v1.StageService`): the client types, the job
//! signer the scheduler checks, and an authenticated channel.
//!
//! ```no_run
//! # async fn run() -> anyhow::Result<()> {
//! use fleet_stage_client::{connect, v1::{GenerateProofRequest, GetStatusRequest, Step}, Signer};
//! let signer = Signer::from_hex("0x…")?; // the key of the namespace token's address
//! let mut client = connect("https://prover.example:8902", "TOKEN").await?;
//! let mut request = GenerateProofRequest {
//!     proof_id: "job-1".into(), elf_id: Some("…".into()),
//!     from_step: Some(Step::Init as i32), target_step: Some(Step::InAgg as i32), ..Default::default()
//! };
//! signer.sign_request(&mut request)?;
//! client.generate_proof(request).await?;
//! let status = client.get_status(GetStatusRequest { proof_id: "job-1".into() }).await?.into_inner();
//! # Ok(()) }
//! ```

use alloy_primitives::{eip191_hash_message, Address, Signature};
use k256::ecdsa::SigningKey;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
use tonic::{metadata::MetadataValue, Request, Status};

/// `stage.v1`, generated from the Ziren SDK's `stage.proto`.
pub mod v1 {
    tonic::include_proto!("stage.v1");
}

/// What a job's signature signs (an EIP-191 personal message): `proof_id&block_no&seg_size`,
/// or `proof_id&seg_size` without a block number, with the request's own values.
pub fn signed_message(proof_id: &str, block_no: Option<u64>, seg_size: u32) -> String {
    match block_no {
        Some(b) => format!("{proof_id}&{b}&{seg_size}"),
        None => format!("{proof_id}&{seg_size}"),
    }
}

/// Signs jobs with the key whose address the namespace token carries.
pub struct Signer(SigningKey);

impl Signer {
    /// From a hex secp256k1 private key, with or without `0x`.
    pub fn from_hex(key: &str) -> anyhow::Result<Self> {
        let bytes = hex::decode(key.trim().trim_start_matches("0x"))?;
        Ok(Self(SigningKey::from_slice(&bytes).map_err(|e| anyhow::anyhow!("invalid private key: {e}"))?))
    }

    /// The address the scheduler recovers from its signatures.
    pub fn address(&self) -> Address {
        Address::from_private_key(&self.0)
    }

    /// A job's signature: `0x` and 65 bytes of hex, as the Ziren SDK's network prover sends it.
    pub fn sign(&self, proof_id: &str, block_no: Option<u64>, seg_size: u32) -> anyhow::Result<String> {
        let hash = eip191_hash_message(signed_message(proof_id, block_no, seg_size));
        let (signature, id) = self.0.sign_prehash_recoverable(hash.as_slice())
            .map_err(|e| anyhow::anyhow!("signing failed: {e}"))?;
        let signature = Signature::from_signature_and_parity(signature, id.is_y_odd());
        Ok(format!("0x{}", hex::encode(signature.as_bytes())))
    }

    /// Sets `request.signature` for its `proof_id`, `block_no` and `seg_size`.
    pub fn sign_request(&self, request: &mut v1::GenerateProofRequest) -> anyhow::Result<()> {
        request.signature = self.sign(&request.proof_id, request.block_no, request.seg_size)?;
        Ok(())
    }
}

/// Sends `Bearer <token>` with every call.
#[derive(Clone)]
pub struct Bearer(MetadataValue<tonic::metadata::Ascii>);

impl tonic::service::Interceptor for Bearer {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        request.metadata_mut().insert("authorization", self.0.clone());
        Ok(request)
    }
}

pub type Client = v1::stage_service_client::StageServiceClient<InterceptedService<Channel, Bearer>>;

/// A client of the endpoint at `url` that sends `token`: over https, or plain http only to
/// a loopback address, since the token would otherwise cross the network in the clear.
pub async fn connect(url: &str, token: &str) -> anyhow::Result<Client> {
    let endpoint = Endpoint::from_shared(url.to_owned())?;
    let uri = endpoint.uri();
    let endpoint = match uri.scheme_str() {
        Some("https") => endpoint.tls_config(ClientTlsConfig::new().with_native_roots())?,
        Some("http") if uri.host().is_some_and(loopback) => endpoint,
        _ => anyhow::bail!("{url}: the endpoint is https, or http on a loopback address"),
    };
    let bearer = Bearer(format!("Bearer {token}").parse()?);
    Ok(v1::stage_service_client::StageServiceClient::with_interceptor(endpoint.connect().await?, bearer))
}

fn loopback(host: &str) -> bool {
    host == "localhost" || host.trim_matches(['[', ']']).parse::<std::net::IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    #[test]
    fn message_forms() {
        assert_eq!(signed_message("p-1", None, 0), "p-1&0");
        assert_eq!(signed_message("p-1", Some(7), 22), "p-1&7&22");
    }

    #[test]
    fn signature_recovers() {
        let signer = Signer::from_hex(&"11".repeat(32)).unwrap();
        for (block_no, seg_size) in [(None, 0), (Some(7), 22)] {
            let signature = signer.sign("p-1", block_no, seg_size).unwrap();
            assert!(signature.starts_with("0x") && signature.len() == 132, "{signature}");
            // As the scheduler's token::recover_signer recovers it.
            let recovered = Signature::from_str(&signature).unwrap()
                .recover_address_from_msg(signed_message("p-1", block_no, seg_size).as_bytes()).unwrap();
            assert_eq!(recovered, signer.address());
        }
    }

    #[test]
    fn loopback_hosts() {
        assert!(["localhost", "127.0.0.1", "[::1]"].iter().all(|h| loopback(h)));
        assert!(!["10.0.0.1", "prover.example"].iter().any(|h| loopback(h)));
    }

    #[tokio::test]
    async fn plain_http_only_on_loopback() {
        let refused = connect("http://prover.example:8902", "t").await.err().unwrap();
        assert!(refused.to_string().contains("https"), "{refused}");
    }
}
