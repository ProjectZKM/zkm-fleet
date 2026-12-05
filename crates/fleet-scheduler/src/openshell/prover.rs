//! How the scheduler proves OpenShell's policy work: each launch's and exec's decision,
//! and each change of an app's policy.
use fleet_proto::model::v1::AppPolicy;
use trusted_shim::{
    network::ZirenNetwork,
    proof::{ProgramRef, ProofNetwork, ProofReceipt, ProofRequest, ProofStatus, ReceiptVerifier},
    Error, Result,
};

/// Proves OpenShell's policy work. As a [`ProofNetwork`], it proves a launch's or an exec's
/// decision: the scheduler submits the decision's witness and polls for the receipt, which
/// the policy ledger verifies before it grants the launch. [`Self::policy_change`] proves a
/// change of an app's policy before the change takes effect.
#[async_trait::async_trait]
pub(crate) trait OpenShellProver: ProofNetwork {
    /// Proves that an app's policy changes, before the scheduler stores the change. An error
    /// refuses the change.
    async fn policy_change(&self, change: &PolicyChange<'_>) -> Result<()>;
}

/// A change of an app's OpenShell policy, set or removed by its owner.
#[allow(dead_code)] // For a prover that proves changes; no prover here reads it.
pub(crate) struct PolicyChange<'a> {
    pub namespace: &'a str,
    pub app: &'a str,
    /// The app's policy before the change: `None` when it has none.
    pub from: Option<&'a AppPolicy>,
    /// Its policy after the change: `None` when the change removes it.
    pub to: Option<&'a AppPolicy>,
}

/// The remote proof network that `policy_gateway.preflight` configures. Its policy guest
/// proves decisions; a policy change is not proved.
#[async_trait::async_trait]
impl OpenShellProver for ZirenNetwork {
    async fn policy_change(&self, _: &PolicyChange<'_>) -> Result<()> {
        Ok(())
    }
}

/// The prover, and the ledger's verifier, of a scheduler without a proof network. The ledger
/// evaluates each decision itself and matches a receipt against the decision it staged, so
/// this receipt adds nothing to that native decision: nothing is proved.
pub(crate) struct Unproven;
const UNPROVEN: &[u8] = b"unproven";

#[async_trait::async_trait]
impl ProofNetwork for Unproven {
    async fn submit(&self, request: &ProofRequest) -> Result<String> {
        Ok(request.request_id.clone())
    }
    async fn status(&self, job_id: &str) -> Result<ProofStatus> {
        Ok(ProofStatus::Complete(ProofReceipt { job_id: job_id.into(), encoded_receipt: UNPROVEN.into() }))
    }
}

#[async_trait::async_trait]
impl OpenShellProver for Unproven {
    async fn policy_change(&self, _: &PolicyChange<'_>) -> Result<()> {
        Ok(())
    }
}

impl ReceiptVerifier for Unproven {
    fn verify(&self, _: &ProgramRef, receipt: &ProofReceipt, _: &[u8]) -> Result<()> {
        if receipt.encoded_receipt == UNPROVEN {
            Ok(())
        } else {
            Err(Error::Untrusted)
        }
    }
}
