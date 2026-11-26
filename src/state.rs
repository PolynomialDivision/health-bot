use std::{
    collections::{HashMap, HashSet},
    path::Path,
};

use anyhow::Result;
use chrono::{DateTime, NaiveDate, Utc};
use serde::{Deserialize, Serialize};

/// How long an alerted issue must be gone before its cooldown is forgotten.
pub const RESOLVE_GRACE_MINUTES: i64 = 30;

#[derive(Serialize, Deserialize, Default, Clone)]
pub struct State {
    /// When each alert code was last sent to Matrix.
    /// Key = alert code (e.g. "disk_smart_fail:sda").
    #[serde(default)]
    pub last_alert_sent: HashMap<String, DateTime<Utc>>,

    /// Since when each alerted code has been gone (see `clear_resolved_alerts`).
    #[serde(default)]
    pub resolved_since: HashMap<String, DateTime<Utc>>,

    /// The action of the running parity sync ("Parity check"), for its completion message:
    /// once it is done, the array no longer says what it was.
    #[serde(default)]
    pub parity_action: Option<String>,

    /// Date the daily report last fired. Used to prevent double-fire on restart.
    #[serde(default)]
    pub last_daily_report: Option<NaiveDate>,

    /// ISO week number the weekly summary last fired.
    #[serde(default)]
    pub last_weekly_report: Option<u32>,

    /// Failed reads of Prometheus in a row (reported as unreachable from three on).
    #[serde(default)]
    pub prometheus_failures: u32,

    /// Whether a parity sync was active in the previous tick.
    #[serde(default)]
    pub parity_syncing: bool,

    /// Backup names that were OK in the previous tick (to detect recovery).
    #[serde(default)]
    pub backups_ok: HashSet<String>,

    /// False until backups_ok has been seeded from at least one real tick.
    /// Prevents false "backup completed" on first startup.
    #[serde(default)]
    pub backups_initialized: bool,
}

impl State {
    pub async fn load(path: &Path) -> Result<Self> {
        if tokio::fs::metadata(path).await.is_ok() {
            let s = tokio::fs::read_to_string(path).await?;
            // A damaged file must not keep the bot from starting; its cooldowns start over.
            Ok(serde_json::from_str(&s).unwrap_or_else(|e| {
                tracing::warn!(
                    "State file {} unreadable, starting fresh: {e}",
                    path.display()
                );
                Self::default()
            }))
        } else {
            Ok(Self::default())
        }
    }

    pub async fn save(&self, path: &Path) -> Result<()> {
        mxbot_common::persist::save_json_atomic(path, self).await
    }

    /// Returns true if the cooldown window has elapsed for this alert code.
    pub fn should_send_alert(&self, code: &str, cooldown_secs: u64) -> bool {
        match self.last_alert_sent.get(code) {
            None => true,
            Some(last) => {
                let elapsed = Utc::now().signed_duration_since(*last).num_seconds();
                elapsed >= cooldown_secs as i64
            }
        }
    }

    pub fn record_alert(&mut self, code: &str) {
        self.last_alert_sent.insert(code.to_owned(), Utc::now());
    }

    /// Forget the cooldown of issues that are gone, so one that comes back later is reported
    /// right away: once it has been gone for `RESOLVE_GRACE_MINUTES`. An issue that comes and
    /// goes from poll to poll (a container in a restart loop, a disk at its temperature limit,
    /// a flapping Prometheus alert, a shaky SSH connection) is reported once per cooldown, not
    /// on every return. `unknown`: codes this round could not see (a source that failed to
    /// answer); they are kept as they are.
    pub fn clear_resolved_alerts(
        &mut self,
        active_codes: &[String],
        unknown: &dyn Fn(&str) -> bool,
        now: DateTime<Utc>,
    ) {
        let grace = chrono::Duration::minutes(RESOLVE_GRACE_MINUTES);
        let resolved_since = &mut self.resolved_since;
        self.last_alert_sent.retain(|code, _| {
            if active_codes.contains(code) {
                resolved_since.remove(code);
                return true;
            }
            if unknown(code) {
                return true;
            }
            let since = *resolved_since.entry(code.clone()).or_insert(now);
            if now.signed_duration_since(since) >= grace {
                resolved_since.remove(code);
                return false;
            }
            true
        });
        let alerted = &self.last_alert_sent;
        self.resolved_since
            .retain(|code, _| alerted.contains_key(code));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn later(minutes: i64) -> DateTime<Utc> {
        Utc::now() + chrono::Duration::minutes(minutes)
    }

    #[test]
    fn cooldowns_of_unseen_codes_are_kept() {
        let mut state = State::default();
        state.record_alert("disk:sda");
        state.record_alert("prometheus:ServiceDown:service=wiki");
        // Prometheus did not answer: its codes stay, the host's resolved one goes
        let prom = |c: &str| c.starts_with("prometheus:");
        state.clear_resolved_alerts(&[], &prom, later(0));
        state.clear_resolved_alerts(&[], &prom, later(RESOLVE_GRACE_MINUTES));
        assert!(state
            .last_alert_sent
            .contains_key("prometheus:ServiceDown:service=wiki"));
        assert!(!state.last_alert_sent.contains_key("disk:sda"));
        state.clear_resolved_alerts(&[], &|_: &str| false, later(RESOLVE_GRACE_MINUTES));
        state.clear_resolved_alerts(&[], &|_: &str| false, later(2 * RESOLVE_GRACE_MINUTES));
        assert!(state.last_alert_sent.is_empty());
        assert!(state.resolved_since.is_empty());
    }

    #[test]
    fn an_issue_that_comes_and_goes_is_reported_once_per_cooldown() {
        // A container in a restart loop: seen restarting, then running, then restarting …
        let code = "container_not_running:flappy".to_owned();
        let none = |_: &str| false;
        let mut state = State::default();
        assert!(state.should_send_alert(&code, 86400));
        state.record_alert(&code);
        for minute in 1..=20 {
            let active = if minute % 2 == 0 {
                vec![code.clone()]
            } else {
                vec![]
            };
            state.clear_resolved_alerts(&active, &none, later(minute));
            assert!(!state.should_send_alert(&code, 86400), "resent at {minute}");
        }
        // Gone for good: forgotten after the grace, so a new failure is news again.
        state.clear_resolved_alerts(&[], &none, later(21));
        state.clear_resolved_alerts(&[], &none, later(21 + RESOLVE_GRACE_MINUTES - 1));
        assert!(!state.should_send_alert(&code, 86400));
        state.clear_resolved_alerts(&[], &none, later(21 + RESOLVE_GRACE_MINUTES));
        assert!(state.should_send_alert(&code, 86400));
    }

    #[test]
    fn alert_cooldown_suppresses_repeats_until_it_expires() {
        let mut state = State::default();
        assert!(state.should_send_alert("disk_temp_warn:sda", 3600));
        state.record_alert("disk_temp_warn:sda");
        assert!(!state.should_send_alert("disk_temp_warn:sda", 3600));
        assert!(state.should_send_alert("disk_temp_warn:sda", 0));

        state
            .last_alert_sent
            .insert("old".into(), Utc::now() - chrono::Duration::hours(2));
        assert!(state.should_send_alert("old", 3600));
    }

    #[test]
    fn resolved_alerts_are_forgotten() {
        let mut state = State::default();
        state.record_alert("a");
        state.record_alert("b");
        state.clear_resolved_alerts(&["b".to_owned()], &|_: &str| false, later(0));
        assert!(!state.should_send_alert("a", 3600));
        state.clear_resolved_alerts(
            &["b".to_owned()],
            &|_: &str| false,
            later(RESOLVE_GRACE_MINUTES),
        );
        assert!(state.should_send_alert("a", 3600));
        assert!(!state.should_send_alert("b", 3600));
    }

    #[tokio::test]
    async fn corrupt_state_file_loads_as_default() {
        let dir = std::env::temp_dir().join(format!("health-bot-state-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("state.json");
        std::fs::write(&path, "{not json").unwrap();
        let state = State::load(&path).await.unwrap();
        assert!(state.last_alert_sent.is_empty());

        let mut saved = State::default();
        saved.record_alert("x");
        saved.save(&path).await.unwrap();
        assert!(State::load(&path)
            .await
            .unwrap()
            .last_alert_sent
            .contains_key("x"));
        std::fs::remove_dir_all(&dir).ok();
    }
}
