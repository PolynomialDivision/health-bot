use std::collections::{HashMap, HashSet};

use chrono::{DateTime, NaiveDate, Utc};
use mxbot_common::{
    matrix_sdk::ruma::{OwnedEventId, OwnedRoomId},
    reaction::Buttons,
};
use serde::{Deserialize, Serialize};

use crate::providers::unraid::types::IssueLevel;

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

    /// When Prometheus' always-firing `Watchdog` was last seen fresh: from then on its absence
    /// means "Prometheus evaluates no rules" (before it was ever seen, the rule may not be
    /// deployed yet). The image before ignores it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub watchdog_seen: Option<DateTime<Utc>>,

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

    /// The alert messages (`[alerts] one_message`): the alerts of one round on one message,
    /// edited as they are resolved, repeated in its thread. Not written while there is none.
    /// An image before this one reads the file and leaves the field out when it writes it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub alert_messages: Vec<AlertMessage>,

    /// Maintenance windows (`!health quiet`): the running one, and ended ones for a week (their
    /// message may still be edited). The image before ignores it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub quiets: Vec<Quiet>,
}

/// A maintenance window: new alerts of `scope` are held on its message instead of raised, and
/// raised as usual at its end if still active.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Quiet {
    /// Its message's name as a live message (`quiet:<when it began>`).
    pub id: String,
    pub room: OwnedRoomId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event: Option<OwnedEventId>,
    /// `all`, or a group prefix (`switch/sw-example`, `ap`).
    pub scope: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub started: DateTime<Utc>,
    pub until: DateTime<Utc>,
    /// When it ended (its time ran out, or `!health quiet off`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended: Option<DateTime<Utc>>,
    /// The alerts it held, each `resolved` once gone.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub held: Vec<AlertLine>,
}

impl Quiet {
    /// Whether it holds an alert of `group` (none: a host issue, or no group annotation).
    pub fn holds(&self, group: Option<&str>) -> bool {
        self.scope == "all" || group.is_some_and(|g| crate::alerts::covers(&self.scope, g))
    }
}

/// One message in the alert room with the alerts one round raised.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct AlertMessage {
    /// Its name as a live message (`alert:<when it was raised>`).
    pub id: String,
    pub room: OwnedRoomId,
    /// Its event, once it is out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event: Option<OwnedEventId>,
    pub raised: DateTime<Utc>,
    /// Its alerts, the critical ones first.
    pub lines: Vec<AlertLine>,
    /// The bot's reactions under it (the 🔕 button), as placed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub buttons: Option<Buttons>,
    /// Its newest repeat in its thread: each alert's code and what it said then.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub repeated: Vec<(String, String)>,
    /// The annotations of the Prometheus alerts of that repeat, by code (the image before
    /// ignores it and shows `repeated`).
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub repeated_detail: HashMap<String, Detail>,
    /// The alerts that joined it last (their group's or parent's message), for the note in its
    /// thread.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub joined: Vec<String>,
    /// The alerts resolved last whose resolution is a note in its thread.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub resolved_note: Vec<String>,
}

fn is_zero(n: &u32) -> bool {
    *n == 0
}

/// One alert on an [`AlertMessage`].
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct AlertLine {
    pub code: String,
    pub level: IssueLevel,
    /// The server it is about, and what it said when it was raised.
    pub server: String,
    pub message: String,
    /// Since when it is gone, once it is resolved (gone for the grace).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved: Option<DateTime<Utc>>,
    /// How often it was repeated (its resolution is then also a note in the thread).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub repeats: u32,
    /// When it joined its message, if later than the message was raised (grouping).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raised: Option<DateTime<Utc>>,
    /// A Prometheus alert's parts as it was raised (none: a host issue, or a line of the image
    /// before, shown as `message`). The image before ignores it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<Detail>,
}

/// A Prometheus alert's annotations as the room reads them (plan 5.2: labels are identity,
/// annotations are presentation). Nothing here changes which alert it is.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Default)]
pub struct Detail {
    /// The device the line is about (`subject`); without it the server's name, as before.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
    pub summary: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    /// Since when it is active (`activeAt`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since: Option<DateTime<Utc>>,
    /// `suspected_cause`: only ever shown as "Possible causes: …".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cause: Option<String>,
    /// `action`: "Next: …".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action: Option<String>,
    /// The Grafana link (`[links] grafana_url` + `dashboard`, a time range around `since`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub link: Option<Link>,
    /// `group` and `parent`: which open message a new alert joins.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<String>,
    /// `kind: event`: shown once, never resolved, never repeated.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub event: bool,
    /// `settle`: how long it must be gone to count as resolved (none: the default grace).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settle_secs: Option<i64>,
}

/// A link under an alert.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Link {
    pub title: String,
    pub url: String,
}

impl AlertMessage {
    /// Whether every alert on it is resolved.
    pub fn is_resolved(&self) -> bool {
        self.lines.iter().all(|line| line.resolved.is_some())
    }

    /// Whether one of its alerts can still be repeated (active, and no event): what the 🔕
    /// button is for.
    pub fn repeatable(&self) -> bool {
        self.lines
            .iter()
            .any(|line| line.resolved.is_none() && !line.is_event())
    }

    /// The groups of its active alerts: an alert of one of them, or whose parent is one, joins
    /// it.
    pub fn open_groups(&self) -> Vec<&str> {
        self.lines
            .iter()
            .filter(|line| line.resolved.is_none())
            .filter_map(|line| line.detail.as_ref()?.group.as_deref())
            .collect()
    }

    /// The alert of `code` on it that is not resolved yet.
    pub fn active(&self, code: &str) -> Option<&AlertLine> {
        self.lines
            .iter()
            .find(|line| line.code == code && line.resolved.is_none())
    }
}

impl AlertLine {
    /// A `kind: event` alert: shown once, never edited to resolved, never repeated.
    pub fn is_event(&self) -> bool {
        self.detail.as_ref().is_some_and(|d| d.event)
    }
}

impl State {
    /// Returns true if the cooldown window has elapsed at `now` for this alert code.
    pub fn should_send_alert(&self, code: &str, cooldown_secs: u64, now: DateTime<Utc>) -> bool {
        match self.last_alert_sent.get(code) {
            None => true,
            Some(last) => {
                let elapsed = now.signed_duration_since(*last).num_seconds();
                elapsed >= cooldown_secs as i64
            }
        }
    }

    /// The alert of `code` was sent at `now`.
    pub fn record_alert(&mut self, code: &str, now: DateTime<Utc>) {
        self.last_alert_sent.insert(code.to_owned(), now);
    }

    /// Forget the cooldown of issues that are gone, so one that comes back later is reported
    /// right away: once it has been gone for its alert's `settle`, or else for
    /// `RESOLVE_GRACE_MINUTES`. An issue that comes and
    /// goes from poll to poll (a container in a restart loop, a disk at its temperature limit,
    /// a flapping Prometheus alert, a shaky SSH connection) is reported once per cooldown, not
    /// on every return. `unknown`: codes this round could not see (a source that failed to
    /// answer); they are kept as they are.
    ///
    /// The codes forgotten now, each with since when it was gone.
    pub fn clear_resolved_alerts(
        &mut self,
        active_codes: &[String],
        unknown: &dyn Fn(&str) -> bool,
        now: DateTime<Utc>,
    ) -> HashMap<String, DateTime<Utc>> {
        let default = chrono::Duration::minutes(RESOLVE_GRACE_MINUTES);
        let settle: HashMap<String, chrono::Duration> = self
            .alert_messages
            .iter()
            .flat_map(|message| &message.lines)
            .filter_map(|line| {
                let secs = line.detail.as_ref()?.settle_secs?;
                Some((line.code.clone(), chrono::Duration::seconds(secs.max(0))))
            })
            .collect();
        let resolved_since = &mut self.resolved_since;
        let mut forgotten = HashMap::new();
        self.last_alert_sent.retain(|code, _| {
            if active_codes.contains(code) {
                resolved_since.remove(code);
                return true;
            }
            if unknown(code) {
                return true;
            }
            let since = *resolved_since.entry(code.clone()).or_insert(now);
            let grace = settle.get(code).copied().unwrap_or(default);
            if now.signed_duration_since(since) >= grace {
                resolved_since.remove(code);
                forgotten.insert(code.clone(), since);
                return false;
            }
            true
        });
        let alerted = &self.last_alert_sent;
        self.resolved_since
            .retain(|code, _| alerted.contains_key(code));
        forgotten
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
        state.record_alert("disk:sda", Utc::now());
        state.record_alert("prometheus:ServiceDown:service=wiki", Utc::now());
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
        assert!(state.should_send_alert(&code, 86400, Utc::now()));
        state.record_alert(&code, Utc::now());
        for minute in 1..=20 {
            let active = if minute % 2 == 0 {
                vec![code.clone()]
            } else {
                vec![]
            };
            state.clear_resolved_alerts(&active, &none, later(minute));
            assert!(
                !state.should_send_alert(&code, 86400, Utc::now()),
                "resent at {minute}"
            );
        }
        // Gone for good: forgotten after the grace, so a new failure is news again.
        state.clear_resolved_alerts(&[], &none, later(21));
        state.clear_resolved_alerts(&[], &none, later(21 + RESOLVE_GRACE_MINUTES - 1));
        assert!(!state.should_send_alert(&code, 86400, Utc::now()));
        state.clear_resolved_alerts(&[], &none, later(21 + RESOLVE_GRACE_MINUTES));
        assert!(state.should_send_alert(&code, 86400, Utc::now()));
    }

    #[test]
    fn alert_cooldown_suppresses_repeats_until_it_expires() {
        let mut state = State::default();
        assert!(state.should_send_alert("disk_temp_warn:sda", 3600, Utc::now()));
        state.record_alert("disk_temp_warn:sda", Utc::now());
        assert!(!state.should_send_alert("disk_temp_warn:sda", 3600, Utc::now()));
        assert!(state.should_send_alert("disk_temp_warn:sda", 0, Utc::now()));

        state
            .last_alert_sent
            .insert("old".into(), Utc::now() - chrono::Duration::hours(2));
        assert!(state.should_send_alert("old", 3600, Utc::now()));
    }

    #[test]
    fn resolved_alerts_are_forgotten() {
        let mut state = State::default();
        state.record_alert("a", Utc::now());
        state.record_alert("b", Utc::now());
        state.clear_resolved_alerts(&["b".to_owned()], &|_: &str| false, later(0));
        assert!(!state.should_send_alert("a", 3600, Utc::now()));
        state.clear_resolved_alerts(
            &["b".to_owned()],
            &|_: &str| false,
            later(RESOLVE_GRACE_MINUTES),
        );
        assert!(state.should_send_alert("a", 3600, Utc::now()));
        assert!(!state.should_send_alert("b", 3600, Utc::now()));
    }

    #[tokio::test]
    async fn corrupt_state_file_loads_as_default() {
        use mxbot_common::persist::{IfDamaged, JsonFile};
        let dir = std::env::temp_dir().join(format!("health-bot-state-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("state.json");
        std::fs::write(&path, "{not json").unwrap();
        let state: JsonFile<State> = JsonFile::open(&path, IfDamaged::Quarantine).await.unwrap();
        assert!(state.read(|s| s.last_alert_sent.is_empty()));

        state
            .change(|s| s.record_alert("x", Utc::now()))
            .await
            .unwrap();
        let reopened: JsonFile<State> = JsonFile::open(&path, IfDamaged::Quarantine).await.unwrap();
        assert!(reopened.read(|s| s.last_alert_sent.contains_key("x")));
        std::fs::remove_dir_all(&dir).ok();
    }
}
