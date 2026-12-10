//! Wire types.
//!
//! `stage::v1` is a verbatim copy of the Ziren SDK's `stage.proto`, so the SDK's
//! network prover (`ZKM_PROVER=network`) talks to an app's proof endpoint unchanged.
//! `fleet::v1` is internal: scheduler <-> nodes.

pub mod artifacts;
pub mod json;
pub mod models;
pub mod sdk;
pub mod workload;

pub use fleet::model;

/// The `elf_id` that labels a shared prover app and its provers. The scheduler uses it to
/// find them: the app accepts any program, and its provers take any of its jobs. Never a
/// program's id: jobs carry the ELF's real SHA-256.
pub const ANY_ELF_ID: &str = "0000000000000000000000000000000000000000000000000000000000000000";

/// Preserve Fleet's TLS backend when another library also enables AWS-LC.
/// Tonic 0.12 uses Rustls's global builder, which cannot choose automatically
/// with both providers enabled. An embedder's explicit choice takes precedence.
pub fn initialize_tls() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

/// Shared file credential handling for endpoints; tokens never enter command arguments.
pub fn load_token(path: &std::path::Path) -> anyhow::Result<String> {
    let token = std::fs::read_to_string(path)?.trim().to_owned();
    anyhow::ensure!(token.len() >= 32, "token in {} is shorter than 32 characters", path.display());
    Ok(token)
}

pub mod stage {
    pub mod v1 {
        tonic::include_proto!("stage.v1");
    }
}

pub mod fleet {
    pub mod model {
        pub mod v1 {
            tonic::include_proto!("fleet.model.v1");
        }
    }
    pub mod v1 {
        tonic::include_proto!("fleet.v1");
    }
}
