//! Metadata and step mapping shared by the SDK endpoint and admission adapter.
pub use crate::model::v1::SubmitProofRequest;
use crate::{
    fleet::v1::ProofKind,
    stage::v1::Step};

/// The compact shrink strategies a compressed request may name: the ids that the Ziren SDK's
/// `ErasedShrinkMode::from_id` knows (a fleet-ziren-node test holds the two together).
pub const SHRINK_STRATEGIES: [&str; 3] = ["keccak256-v1", "sha256-v1", "blake3-v1"];

pub fn kind_for(
    from_step: Option<i32>,
    target_step: Option<i32>,
) -> Result<ProofKind, &'static str> {
    let from = from_step.unwrap_or(Step::Init as i32);
    let target = target_step.unwrap_or(Step::InSnark as i32);
    match (Step::try_from(from), Step::try_from(target)) {
        (Ok(Step::Init), Ok(Step::InAgg)) => Ok(ProofKind::Compressed),
        (Ok(Step::Init), Ok(Step::InSnark)) => Ok(ProofKind::Groth16),
        (Ok(Step::InAgg), Ok(Step::InSnark)) => Ok(ProofKind::CompressToGroth16),
        _ => Err("only Init->InAgg (compressed), Init->InSnark (groth16) and InAgg->InSnark are supported"),
    }
}

/// Both HTTP adapters expose the same retry and storage failure classes.
pub fn http_status_code(code: tonic::Code) -> u16 {
    match code {
        tonic::Code::NotFound => 404,
        tonic::Code::Unavailable => 503,
        tonic::Code::ResourceExhausted => 429,
        tonic::Code::DeadlineExceeded => 504,
        tonic::Code::DataLoss => 502,
        tonic::Code::FailedPrecondition => 409,
        _ => 500,
    }
}

#[cfg(test)]
mod tests {
    use crate::{fleet::v1::ProveRequest, stage::v1::GenerateProofRequest};
    use prost::Message;

    /// Ziren's SDK and Zacto encode the same field, and a request without it is as before.
    #[test]
    fn the_shrink_strategy_is_stage_field_17() {
        let request = GenerateProofRequest {
            shrink_strategy: Some("keccak256-v1".into()),
            ..Default::default()
        };
        let bytes = request.encode_to_vec();
        // Field 17, length-delimited: 17 << 3 | 2 = 138, the varint 8A 01; then the length.
        assert_eq!(bytes, [&[0x8A, 0x01, 12], b"keccak256-v1".as_slice()].concat());
        assert_eq!(GenerateProofRequest::decode(bytes.as_slice()).unwrap(), request);
        assert!(GenerateProofRequest::default().encode_to_vec().is_empty());
    }

    #[test]
    fn a_job_input_carries_the_shrink_strategy() {
        let input = ProveRequest { shrink_strategy: Some("blake3-v1".into()), ..Default::default() };
        assert_eq!(ProveRequest::decode(input.encode_to_vec().as_slice()).unwrap(), input);
        // An input stored before the field existed.
        assert_eq!(ProveRequest::decode([].as_slice()).unwrap().shrink_strategy, None);
    }
}
