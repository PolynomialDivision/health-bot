use std::collections::{HashMap, HashSet};

use chrono::{DateTime, NaiveDate, Utc};
use mxbot_common::{
    matrix_sdk::ruma::{OwnedEventId, OwnedRoomId, OwnedUserId},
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

    /// The alerts an admin acknowledged with 🔕 on their message, by code (also once ended: a
    /// 🔕 given before counts no more). The image before ignores it.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub acknowledged: HashMap<String, Ack>,

    /// The monitoring's own warnings (`kind: data`) held as information for the daily report
    /// instead of raised, by code (also ended ones, until a report named them). The image
    /// before ignores it.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub held_info: HashMap<String, HeldInfo>,

    /// The newest message to a resident about an alert of theirs (`[residents]`), by
    /// `<person>/<alert name>`: kept past the alert's end, so that nothing follows for
    /// `reminder_days`. The image before ignores it.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub resident_notices: HashMap<String, ResidentNotice>,

    /// When the messages to residents of the last hour were sent (`max_new_per_hour`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub resident_sent: Vec<DateTime<Utc>>,

    /// The alert room was told that notices to residents are held back (once, until none is).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub resident_held_told: bool,

    /// Notices to residents wait for a house directory that cannot be read (until it can).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resident_directory_unreadable: Option<Unreadable>,

    /// The house alerts (`[house]`, src/house.rs): their incidents in the house room. Not
    /// written while empty; the image before ignores it.
    #[serde(default, skip_serializing_if = "HouseState::is_empty")]
    pub house: HouseState,
}

/// What the house alerts keep ([`crate::house`]).
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct HouseState {
    /// The incidents, open ones and resolved ones for a while (their edit may still wait).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub incidents: Vec<Incident>,
    /// When the warning incidents of the last hour were opened (`max_new_warnings_per_hour`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings_opened: Vec<DateTime<Utc>>,
    /// Since when the house loop cannot read Prometheus, or Prometheus evaluates no rules.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blind_since: Option<DateTime<Utc>>,
    /// The house room's notice that the monitoring is blind (edited once it is back).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blind_notice: Option<BlindNotice>,
}

impl HouseState {
    pub fn is_empty(&self) -> bool {
        self == &HouseState::default()
    }
}

/// The notice in the house room that the monitoring has been blind for long.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct BlindNotice {
    /// Its name as a live message (`house-blind:<when blind began>`).
    pub id: String,
    pub since: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event: Option<OwnedEventId>,
    /// When the monitoring was back.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended: Option<DateTime<Utc>>,
}

/// One incident in the house room: the alert of its first stage and the alerts of the later
/// stages (`parent`), on one message with a thread.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Incident {
    /// Its message's name as a live message (`house:<when it was opened>`).
    pub id: String,
    pub opened: DateTime<Utc>,
    /// Since when its first stage is active (`activeAt`, else when it was opened).
    pub since: DateTime<Utc>,
    /// Its first stage's `kind`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// `kind: event`: posted once, never reminded, never edited to resolved.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub event: bool,
    /// Its alerts, the first stage first, the others in the order they joined.
    pub stages: Vec<Stage>,
    /// Its severity now: one of its critical stages fires (or did last).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub critical: bool,
    /// It was critical at some point (its resolution is a note in the thread).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub was_critical: bool,
    /// Its message, once it is out, and the bot's buttons under it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_id: Option<OwnedEventId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub buttons: Option<Buttons>,
    /// The bot's messages in its thread (the newest ones).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<HouseNote>,
    /// The number of the next note.
    #[serde(default)]
    pub next_note: u32,
    /// Who said with ✋ that they take care of it, while that holds (or until its expiry
    /// was told).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ack: Option<HouseAck>,
    /// A ✋ given before this does not count (the stage it was for is over, or it was the one
    /// that expired).
    pub ack_floor: DateTime<Utc>,
    /// When the house was last told about it (its post, a new stage, a reminder).
    pub last_notified: DateTime<Utc>,
    #[serde(default)]
    pub reminders: u32,
    /// Its line in the admin room, once it was critical.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mirror: Option<HouseMirror>,
    /// Since when none of its alerts fires.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gone: Option<DateTime<Utc>>,
    /// Since when it is over (none of its alerts fired for its `settle`): when it went.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved: Option<DateTime<Utc>>,
}

/// One alert of an [`Incident`]: a stage.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Stage {
    /// The alert's code (its identity).
    pub code: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub critical: bool,
    /// `subject`, else its summary.
    pub subject: String,
    /// Its summary (for the admin room).
    pub summary: String,
    /// `resident_de` and `resident_en`.
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub link: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settle_secs: Option<i64>,
    /// It fired in the last read.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub firing: bool,
}

/// A ✋ that holds an incident's reminders.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct HouseAck {
    pub by: OwnedUserId,
    /// Their display name then.
    pub name: String,
    /// The reaction, the message it is on (read as long as it holds), and when it was given.
    pub tap: OwnedEventId,
    pub on: OwnedEventId,
    pub at: DateTime<Utc>,
    pub until: DateTime<Utc>,
}

impl HouseAck {
    pub fn holds(&self, now: DateTime<Utc>) -> bool {
        now < self.until
    }
}

/// A message of the bot's in an incident's thread.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct HouseNote {
    /// Its number in the incident (its live message is `<incident>/note:<n>`).
    pub n: u32,
    pub what: NoteKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event: Option<OwnedEventId>,
}

/// What a note in an incident's thread says.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum NoteKind {
    /// A new stage (its index in `stages`), with @room if it is critical.
    Stage { stage: usize, room: bool },
    /// Nobody acknowledged it, with @room if it is critical.
    Reminder { room: bool },
    /// `by`'s ✋ ran out and it still fires: them, and @room if it is critical.
    Expired {
        by: OwnedUserId,
        name: String,
        room: bool,
    },
    /// Someone acknowledged it (quiet).
    Acknowledged { name: String, until: DateTime<Utc> },
    /// It is over, after this many seconds.
    Resolved { after_secs: i64 },
}

/// An incident's line in the admin room.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct HouseMirror {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event: Option<OwnedEventId>,
}

/// Since when notices wait for the directory, and whether the alert room was told (once).
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Unreadable {
    pub since: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub told: bool,
}

/// A message to a resident about an alert of theirs ([`crate::residents`]).
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct ResidentNotice {
    /// The alert (its code) the message is about.
    pub code: String,
    /// When it was sent.
    pub sent: DateTime<Utc>,
    pub room: OwnedRoomId,
    pub event: OwnedEventId,
    /// What it says, for its edits.
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub link: Option<String>,
    /// It is a reminder.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub reminder: bool,
    /// `kind: event`: never edited to resolved.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub once: bool,
    /// The alert's `settle` (none: the default grace).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settle_secs: Option<i64>,
    /// Since when the alert is gone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gone: Option<DateTime<Utc>>,
    /// The alert is resolved (gone for its grace), and whether the message says so.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub resolved: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub shown_resolved: bool,
}

/// An alert acknowledged by an admin's 🔕: no repeats, and no new message when it comes back,
/// until it is worse than then, for [`crate::alerts::ACKNOWLEDGED_FOR`] from the 🔕, while it
/// is not gone for longer than [`crate::alerts::ACKNOWLEDGED_GONE_AT_MOST`].
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Ack {
    /// When the 🔕 was given.
    pub at: DateTime<Utc>,
    /// The alert's level and value (the sectors of a disk) as its message showed them then.
    pub level: IssueLevel,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<f64>,
    /// What it said, as the daily report names it.
    pub headline: String,
    /// The alert message whose 🔕 it is (taken back there, it ends).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// Since when the alert is gone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gone: Option<DateTime<Utc>>,
    /// When it ended before its time: the alert got worse.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended: Option<DateTime<Utc>>,
}

impl Ack {
    /// Whether it holds the alert at `now`.
    pub fn holds(&self, now: DateTime<Utc>) -> bool {
        self.ended.is_none() && now < self.at + crate::alerts::ACKNOWLEDGED_FOR
    }
}

/// A `kind: data` warning held as information (see [`crate::alerts::hold_as_info`]).
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct HeldInfo {
    /// Since when it is active (Prometheus' `activeAt`, or when the bot first saw it), across
    /// pauses shorter than its `settle`.
    pub since: DateTime<Utc>,
    /// Its subject (none: the server) and summary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
    pub summary: String,
    /// Since when it is gone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gone: Option<DateTime<Utc>>,
    /// Its `settle`: gone that long, it is over.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settle_secs: Option<i64>,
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
    /// The alerts of its newest repeat that are worse than when they were acknowledged (the
    /// image before ignores it and shows them as still active).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub repeated_worse: Vec<String>,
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
    /// Its value as last shown (the sectors of a disk): an acknowledgement holds up to it. The
    /// image before ignores it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<f64>,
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
    /// `kind`: what is wrong (`outage`, `fault`, `data`, `event`; `state` in the WAN family and
    /// the rules before run E5 of the evaluation). An alert joins only a line of its kind. The
    /// image before ignores it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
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

    /// Whether an alert of `detail` joins it: one of its active alerts is of the alert's group or
    /// its parent's, and of the same kind ([`same_kind`]): an outage of a switch under the
    /// outage of the switch above, a failed backup's stale backup; not the outage of a switch
    /// under a port of the switch above that goes up and down.
    pub fn joins(&self, detail: &Detail) -> bool {
        let keys: Vec<&str> = detail
            .group
            .iter()
            .chain(&detail.parent)
            .map(String::as_str)
            .collect();
        self.lines
            .iter()
            .filter(|line| line.resolved.is_none())
            .filter_map(|line| line.detail.as_ref())
            .any(|open| {
                open.group.as_deref().is_some_and(|g| keys.contains(&g))
                    && same_kind(open.kind_of(), detail.kind_of())
            })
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

impl Detail {
    /// Its kind; an event of a line the image before kept (without `kind`) too.
    pub fn kind_of(&self) -> Option<&str> {
        self.kind
            .as_deref()
            .or(if self.event { Some("event") } else { None })
    }
}

/// Whether alerts of kinds `a` and `b` belong on one message: the same kind. `state` (the WAN
/// family, and every alert of the rules before run E5) and no kind at all (a line kept before
/// kinds were read) say nothing more and go with `outage`, `fault` and each other, as before;
/// `data` and `event` only with their own kind.
pub fn same_kind(a: Option<&str>, b: Option<&str>) -> bool {
    let unsaid = |k: Option<&str>| matches!(k, None | Some("state"));
    let a_state = |k: Option<&str>| matches!(k, None | Some("state" | "outage" | "fault"));
    a == b || (unsaid(a) && a_state(b)) || (unsaid(b) && a_state(a))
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
