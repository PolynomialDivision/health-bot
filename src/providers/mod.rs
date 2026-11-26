pub mod ssh;
pub mod unraid;

use anyhow::Result;
use async_trait::async_trait;

use unraid::types::{HealthIssue, UnraidSnapshot};

/// All monitoring data from a single provider poll.
#[allow(dead_code)]
pub struct ProviderSnapshot {
    pub provider: String,
    pub score: u8,
    pub issues: Vec<HealthIssue>,
    pub data: SnapshotData,
}

/// Tagged union of provider-specific snapshot data.
/// Add new variants here when implementing OPNsense, UniFi, etc.
pub enum SnapshotData {
    Unraid(Box<UnraidSnapshot>),
    // OPNsense(Box<OpnsenseSnapshot>),  -- future
    // UniFi(Box<UnifiSnapshot>),         -- future
}

impl SnapshotData {
    pub fn as_unraid(&self) -> Option<&UnraidSnapshot> {
        match self {
            Self::Unraid(s) => Some(s),
        }
    }
}

#[allow(dead_code)]
/// A pluggable monitoring provider.
///
/// Add new infrastructure sources by implementing this trait.
/// The core bot dispatches to all registered providers and aggregates results.
#[async_trait]
pub trait Provider: Send + Sync {
    fn name(&self) -> &str;
    async fn snapshot(&self) -> Result<ProviderSnapshot>;
}
