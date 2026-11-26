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
}

impl UnraidProvider {
    pub fn new(
        cfg: &UnraidConfig,
        backups: Vec<BackupJobConfig>,
        thresholds: Thresholds,
    ) -> Result<Self> {
        let ssh = ssh_config(cfg)?;
        Ok(Self {
            name: cfg.name.clone(),
            ssh,
            backups,
            thresholds,
        })
    }
}

#[async_trait]
impl Provider for UnraidProvider {
    fn name(&self) -> &str {
        &self.name
    }

    async fn snapshot(&self) -> Result<ProviderSnapshot> {
        let snap = collect(&self.name, &self.ssh, &self.backups, &self.thresholds).await?;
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
