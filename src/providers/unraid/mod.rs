pub mod collect;
pub mod types;

use anyhow::Result;
use async_trait::async_trait;

use super::{Provider, ProviderSnapshot};
use crate::config::{BackupJobConfig, Thresholds, UnraidConfig};
use collect::{collect, ssh_config};

pub struct UnraidProvider {
    name: String,
    ssh: crate::providers::ssh::SshConfig,
    backups: Vec<BackupJobConfig>,
    thresholds: Thresholds,
    /// The stacks switched off on purpose (`[docker] disabled_stacks`).
    disabled_stacks: Vec<String>,
}

impl UnraidProvider {
    pub fn new(
        cfg: &UnraidConfig,
        backups: Vec<BackupJobConfig>,
        thresholds: Thresholds,
        disabled_stacks: Vec<String>,
    ) -> Result<Self> {
        let ssh = ssh_config(cfg)?;
        Ok(Self {
            name: cfg.name.clone(),
            ssh,
            backups,
            thresholds,
            disabled_stacks,
        })
    }
}

#[async_trait]
impl Provider for UnraidProvider {
    fn name(&self) -> &str {
        &self.name
    }

    async fn snapshot(&self) -> Result<ProviderSnapshot> {
        let snap = collect(
            &self.name,
            &self.ssh,
            &self.backups,
            &self.thresholds,
            &self.disabled_stacks,
        )
        .await?;
        let score = snap.health_score;
        let issues = snap.issues.clone();
        Ok(ProviderSnapshot {
            provider: self.name.clone(),
            score,
            issues,
            data: super::SnapshotData::Unraid(Box::new(snap)),
        })
    }
}
