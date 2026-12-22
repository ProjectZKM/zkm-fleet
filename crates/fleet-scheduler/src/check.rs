//! `fleet-scheduler check`: whether this release can start on a host's configuration and
//! state, while another scheduler uses them.
use std::{fs, io::ErrorKind, os::unix::fs::DirBuilderExt, path::Path, sync::Arc};

use crate::{config::SchedulerConfig, fleet::Scheduler, store, workloads::WorkloadController};

/// Reads the database and every record of the data directory as a start does. It opens a
/// copy of what a start may write (the policy ledger, launches and deliveries) and the
/// records themselves, which loading only reads. The embedded OpenShell gateway and the
/// listeners are not started, so neither is checked.
pub async fn check(cfg: SchedulerConfig) -> anyhow::Result<()> {
    let token = fleet_proto::load_token(&cfg.cluster_token_file)?;
    if let Some(url) = &cfg.database_url {
        store::PgStore::check(url).await?;
    }
    let scratch = Scratch(std::env::temp_dir().join(format!("fleet-check-{}", uuid::Uuid::new_v4())));
    fs::DirBuilder::new().mode(0o700).create(&scratch.0)?;
    let live = std::path::absolute(&cfg.data_dir)?;
    copy(&live.join("policy"), &scratch.0.join("policy"))?;
    let records = scratch.0.join("workloads");
    fs::create_dir(&records)?;
    copy(&live.join("workloads/runtime-deliveries"), &records.join("runtime-deliveries"))?;
    for entry in found(fs::read_dir(live.join("workloads")))?.into_iter().flatten() {
        let entry = entry?;
        let to = records.join(entry.file_name());
        if entry.file_type()?.is_dir() && !to.exists() {
            std::os::unix::fs::symlink(entry.path(), to)?;
        }
    }
    let cfg = SchedulerConfig { data_dir: scratch.0.clone(), ..cfg };
    let fleet = Scheduler::new(cfg, Arc::new(store::MemoryStore::default()), token.clone());
    WorkloadController::load(fleet, token)?;
    println!("this release can start on this configuration and state");
    Ok(())
}

/// A directory of this check's own, removed when it ends.
struct Scratch(std::path::PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        // Its links go, not what they name.
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// None for what is not there: a fresh host has no records, and a running scheduler may
/// remove one while it is copied.
fn found<T>(r: std::io::Result<T>) -> std::io::Result<Option<T>> {
    match r {
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        r => r.map(Some),
    }
}

/// Copies a private directory's files with their modes.
fn copy(from: &Path, to: &Path) -> std::io::Result<()> {
    let Some(entries) = found(fs::read_dir(from))? else {
        return Ok(());
    };
    fs::DirBuilder::new().mode(0o700).create(to)?;
    for entry in entries {
        let entry = entry?;
        let to = to.join(entry.file_name());
        let kind = entry.file_type()?;
        if kind.is_dir() {
            copy(&entry.path(), &to)?;
        } else if kind.is_file() {
            found(fs::copy(entry.path(), to))?;
        }
    }
    Ok(())
}
