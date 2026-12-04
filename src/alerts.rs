//! Alerts into the alert room. With `[alerts] one_message` (the default) an alert lives on one
//! message: the alerts a round raises are one message ([`AlertMessage`], a live message of the
//! bot's), each line edited to "resolved after …" once its issue is gone, repeats after the
//! cooldown in the message's thread, and 🔕 from an admin on it acknowledges its alerts for 30
//! days: no repeats and no new message when one comes back, until it gets worse.
//! Switched off, each alert is a message of its own, repeated as a new one, and nothing is
//! said when it is resolved.

use std::{collections::HashMap, path::Path};

use chrono::{DateTime, Utc};
use matrix_sdk::ruma::{EventId, OwnedRoomId, RoomId};
use mxbot_common::{
    clock::Zone,
    format::Text,
    live::{self, Live, Purpose, Show, Shown, View},
    matrix_sdk,
    outbox::{json::JsonStore, Outbox, Policy},
    persist::JsonFile,
    reaction::{self, Buttons},
    send::{Occurrence, SendKey},
};
use tracing::{debug, info, warn};

use crate::{
    context::BotContext,
    format,
    providers::unraid::types::{HealthIssue, IssueLevel},
    state::{Ack, AlertLine, AlertMessage, Detail, HeldInfo, Quiet, State, RESOLVE_GRACE_MINUTES},
};

/// The Prometheus alerts' annotations by code (host issues have none).
pub type Details = HashMap<String, Detail>;

/// Whether the group prefix `prefix` (from `blinds`, or a quiet's scope) covers `group`:
/// `ap` covers `ap` and `ap/x`, `switch/a` covers `switch/a` but not `switch/ab`.
pub fn covers(prefix: &str, group: &str) -> bool {
    let prefix = prefix.trim_end_matches('/');
    !prefix.is_empty()
        && (group == prefix
            || group
                .strip_prefix(prefix)
                .is_some_and(|rest| rest.starts_with('/')))
}

/// The reaction that acknowledges an alert message's alerts, and the bot's button for it.
pub const MUTE: &str = "🔕";
/// How long an admin's 🔕 acknowledges an alert from when it was given (evaluation of
/// 2026-12-04, run E6): no repeats, and no new message when it comes back, unless it gets worse.
pub const ACKNOWLEDGED_FOR: chrono::Duration = chrono::Duration::days(30);
/// An acknowledged alert gone this long is forgotten: when it comes back, it is news. Longer
/// than the gaps of the lasting conditions the evaluation saw over its week (a port that goes up
/// and down 404 times in 7 days, the switches' management every 20 minutes).
pub const ACKNOWLEDGED_GONE_AT_MOST: chrono::Duration = chrono::Duration::days(7);
/// A warning of the monitoring itself (`kind: data`) is information for the daily report until
/// it has lasted this long (evaluation 2026-12-04, run E6).
pub const INFO_AT_MOST: chrono::Duration = chrono::Duration::hours(24);
/// How long a resolved alert message is kept in the state file (its edit is long out by then).
const KEEP_RESOLVED: chrono::Duration = chrono::Duration::days(7);
/// The live message of an alert message's repeat in its thread: its name and this.
const REPEAT: &str = "/repeat";
/// A quiet's message: its name starts so.
pub const QUIET: &str = "quiet:";
/// The notice in its thread that alerts on an alert message are resolved.
const RESOLVED: &str = "/resolved";
/// The note in its thread that alerts joined an alert message.
const JOINED: &str = "/joined";
/// At most this many alerts on one message (its size): further ones are a new message.
pub const MAX_LINES: usize = 20;

/// Whether `id` is a note in an alert message's thread (posted once, never edited).
fn is_note(id: &str) -> bool {
    id.ends_with(REPEAT) || id.ends_with(JOINED) || id.ends_with(RESOLVED)
}
/// The alert messages' outbox in the store, and its queue in the status file.
pub const OUTBOX_FILE: &str = "alerts-outbox.json";
const OUTBOX_QUEUE: &str = "alert messages";

/// Check active issues against the dedup state and send any new/recurred alerts.
/// `unknown`: codes this round could not see (a source that did not answer): their cooldown stays.
pub async fn process_alerts(
    ctx: &BotContext,
    issues: &[HealthIssue],
    details: &Details,
    server_name: &str,
    unknown: &(dyn Fn(&str) -> bool + Sync),
) {
    let cooldown = ctx.config.alerts.cooldown_secs;
    let active_codes: Vec<String> = issues.iter().map(|i| i.code.clone()).collect();

    // Clear state entries for issues that have resolved
    // Also when nothing is sent: what is gone since when survives a restart.
    let now = ctx.clock.now();
    let forgotten = match ctx
        .state
        .change(|state| state.clear_resolved_alerts(&active_codes, unknown, now))
        .await
    {
        Ok(forgotten) => forgotten,
        Err(not_saved) => {
            warn!("Failed to save the alert state: {}", not_saved.error);
            not_saved.value
        }
    };

    // Group by level for batching
    let criticals: Vec<&HealthIssue> = issues
        .iter()
        .filter(|i| i.level == IssueLevel::Critical)
        .collect();
    let warnings: Vec<&HealthIssue> = issues
        .iter()
        .filter(|i| i.level == IssueLevel::Warning)
        .collect();
    // the monitoring's own warnings are information for a day; acknowledged alerts are quiet
    // until they get worse
    let held = hold_as_info(ctx, issues, details, unknown, now).await;
    let acks = match ctx.alerts.is_some() && ctx.config.alerts.mutes() {
        true => acknowledgements(ctx, issues, unknown, now).await,
        false => Acks::default(),
    };
    // an event (kind: event) is shown once: never repeated while it lasts
    let event = |code: &str| details.get(code).is_some_and(|d| d.event);
    let due: Vec<&HealthIssue> = criticals
        .into_iter()
        .chain(warnings)
        .filter(|issue| !held.contains(&issue.code))
        // acknowledged: quiet when it comes back; on its message its repeat looks again whether
        // the 🔕 is still there
        .filter(|issue| {
            !acks.holding.contains(&issue.code)
                || ctx.state.read(|s| {
                    s.alert_messages
                        .iter()
                        .any(|m| m.active(&issue.code).is_some())
                })
        })
        .filter(|issue| {
            acks.worse.contains(&issue.code)
                || ctx.state.read(|state| {
                    state.should_send_alert(&issue.code, cooldown, now)
                        && !(event(&issue.code) && state.last_alert_sent.contains_key(&issue.code))
                })
        })
        .collect();
    let due = hold_for_quiet(ctx, due, issues, details, server_name, unknown, now).await;

    if let Some(live) = &ctx.alerts {
        on_one_message(
            ctx,
            live,
            &due,
            details,
            server_name,
            &forgotten,
            &acks,
            now,
        )
        .await;
        return;
    }

    for issue in due {
        info!(code = %issue.code, "Sending alert");

        let line = AlertLine {
            code: issue.code.clone(),
            level: issue.level.clone(),
            server: server_name.to_owned(),
            message: issue.message.clone(),
            resolved: None,
            repeats: 0,
            raised: None,
            detail: details.get(&issue.code).cloned(),
            value: issue.value,
        };
        let msg = format::message(into_text(entry(&line, now, ctx.zone)));

        let key = SendKey::fresh();
        if let Err(e) = post_to_room(ctx, &ctx.alert_room_id, &msg, &key).await {
            warn!(code = %issue.code, "Failed to send alert: {e}");
        } else {
            ctx.state
                .change(|state| state.record_alert(&issue.code, now))
                .await
                .ok();
        }
    }
}

// ── Quiet (maintenance) ─────────────────────────────────────────────────────

/// The longest quiet `!health quiet` sets.
pub const QUIET_AT_MOST: chrono::Duration = chrono::Duration::days(7);

/// Plan 6.6: while a quiet holds, the `due` alerts it covers that are on no message yet are
/// held on its message instead of raised (not recorded: at its end, those still active are due
/// and raised as usual); the others are returned. A quiet whose time ran out is ended first.
/// Its message lists what it holds, edited quietly as they come and go.
async fn hold_for_quiet<'a>(
    ctx: &BotContext,
    due: Vec<&'a HealthIssue>,
    issues: &[HealthIssue],
    details: &Details,
    server_name: &str,
    unknown: &(dyn Fn(&str) -> bool + Sync),
    now: DateTime<Utc>,
) -> Vec<&'a HealthIssue> {
    let changed = ctx
        .state
        .change(|state| {
            let mut ended = Vec::new();
            for quiet in &mut state.quiets {
                if quiet.ended.is_none() && quiet.until <= now {
                    quiet.ended = Some(now);
                    ended.push(quiet.id.clone());
                }
            }
            state
                .quiets
                .retain(|q| q.ended.is_none_or(|e| now - e < KEEP_RESOLVED));
            let running = state.quiets.iter().find(|q| q.ended.is_none()).cloned();
            (ended, running)
        })
        .await;
    let (ended, running) = changed.unwrap_or_else(|not_saved| {
        warn!("Failed to save the quiet: {}", not_saved.error);
        not_saved.value
    });
    for id in ended {
        info!(%id, "Quiet over: what it held and is still active is raised now");
        show_quiet(ctx, &id).await;
    }
    let Some(quiet) = running else {
        return due;
    };
    let on_message = |code: &str| {
        ctx.state
            .read(|s| s.alert_messages.iter().any(|m| m.active(code).is_some()))
    };
    let group = |code: &str| details.get(code).and_then(|d| d.group.clone());
    let (held, due): (Vec<&HealthIssue>, Vec<&HealthIssue>) = due
        .into_iter()
        .partition(|issue| quiet.holds(group(&issue.code).as_deref()) && !on_message(&issue.code));
    let active: Vec<&str> = issues.iter().map(|i| i.code.as_str()).collect();
    let changed = ctx
        .state
        .change(|state| {
            let Some(q) = state.quiets.iter_mut().find(|q| q.id == quiet.id) else {
                return false;
            };
            let mut changed = false;
            for issue in &held {
                if !q.held.iter().any(|line| line.code == issue.code) {
                    q.held.push(AlertLine {
                        code: issue.code.clone(),
                        level: issue.level.clone(),
                        server: server_name.to_owned(),
                        message: issue.message.clone(),
                        resolved: None,
                        repeats: 0,
                        raised: Some(now),
                        detail: details.get(&issue.code).cloned(),
                        value: issue.value,
                    });
                    changed = true;
                }
            }
            for line in &mut q.held {
                if unknown(&line.code) {
                    continue;
                }
                match (active.contains(&line.code.as_str()), line.resolved) {
                    (false, None) => line.resolved = Some(now),
                    (true, Some(_)) => line.resolved = None,
                    _ => continue,
                }
                changed = true;
            }
            changed
        })
        .await
        .unwrap_or_else(|not_saved| not_saved.value);
    if changed {
        show_quiet(ctx, &quiet.id).await;
    }
    due
}

/// The quiet `id`'s message brought up to date (posted, if it is not out yet).
pub async fn show_quiet(ctx: &BotContext, id: &str) {
    let Some(live) = &ctx.alerts else {
        return;
    };
    let Some(quiet) = ctx
        .state
        .read(|s| s.quiets.iter().find(|q| q.id == id).cloned())
    else {
        return;
    };
    let shown = match quiet.event {
        Some(_) => live.update(id, &quiet.room).await,
        None => live.show(id, &quiet.room).await,
    };
    if let Err(error) = shown {
        warn!(%id, "Quiet message not shown: {error:#}");
    }
}

/// A time of a quiet in the bot's zone: the time on the day it began, the day too after.
pub fn quiet_time(at: DateTime<Utc>, started: DateTime<Utc>, zone: Zone) -> String {
    since_label(at, started, zone)
}

/// What a quiet's message shows: while it runs, until when, its scope, and the alerts it holds
/// that are still active; once over, how many it held and how many are raised now.
fn quiet_text(quiet: &Quiet, zone: Zone) -> Text {
    let scope = match &quiet.reason {
        Some(reason) => format!("{} ({reason})", quiet.scope),
        None => quiet.scope.clone(),
    };
    let active: Vec<&AlertLine> = quiet.held.iter().filter(|l| l.resolved.is_none()).collect();
    let alerts = |n: usize| match n {
        1 => "1 alert".to_owned(),
        n => format!("{n} alerts"),
    };
    let mut pieces = match quiet.ended {
        None => vec![
            Piece::Markup(format!(
                "🔧 **Quiet until {}**: ",
                quiet_time(quiet.until, quiet.started, zone)
            )),
            Piece::Plain(format!(
                "{scope} · {}",
                match (quiet.held.len(), active.len()) {
                    (0, _) => "no alert held".to_owned(),
                    (n, m) if n == m => format!("{} held", alerts(n)),
                    (n, m) => format!("{} held, {m} still active", alerts(n)),
                }
            )),
        ],
        Some(ended) => vec![
            Piece::Markup(format!(
                "🔧 **Quiet ended at {}**: ",
                quiet_time(ended, quiet.started, zone)
            )),
            Piece::Plain(format!(
                "{scope} · {}",
                match (quiet.held.len(), active.len()) {
                    (0, _) => "no alert was held".to_owned(),
                    (n, 0) => format!("{} held, none still active", alerts(n)),
                    (n, m) => format!("{} held, {m} still active and raised now", alerts(n)),
                }
            )),
        ],
    };
    if quiet.ended.is_none() {
        for line in active {
            pieces.push(Piece::Markup("\n".to_owned()));
            pieces.extend(headline(line, line.detail.as_ref()));
        }
    }
    into_text(pieces)
}

/// An alert as the room reads it: `🔴 **NAS**: Array degraded`.
fn alert_line(level: &IssueLevel, server: &str, message: &str) -> String {
    format!("{} **{}**: {}", level.emoji(), server, message)
}

/// Post `text` into `room_id` under `key` (a send repeated under the same key is the same
/// message to the homeserver).
pub async fn send_to_room(
    ctx: &BotContext,
    room_id: &OwnedRoomId,
    text: &str,
    key: &SendKey,
) -> anyhow::Result<()> {
    let room = ctx
        .client
        .get_room(room_id)
        .ok_or_else(|| anyhow::anyhow!("Room {room_id} not joined"))?;
    mxbot_common::send::post(&room, &format::markdown(text), key).await?;
    Ok(())
}

/// [`send_to_room`] for a message that is made already.
pub async fn post_to_room(
    ctx: &BotContext,
    room_id: &OwnedRoomId,
    message: &mxbot_common::format::Message,
    key: &SendKey,
) -> anyhow::Result<()> {
    let room = ctx
        .client
        .get_room(room_id)
        .ok_or_else(|| anyhow::anyhow!("Room {room_id} not joined"))?;
    mxbot_common::send::post(&room, message, key).await?;
    Ok(())
}

// ── An alert on one message ──────────────────────────────────────────────────

/// The alert messages as live messages: posted, edited and repeated through their own outbox
/// (`alerts-outbox.json`), rendered from the state file when they go out.
pub struct AlertMessages {
    state: JsonFile<State>,
    /// The 🔕 button under a message while one of its alerts is active.
    mute: bool,
    /// Where "since 14:32" is.
    zone: Zone,
}

/// The alert messages of `state` with their outbox at `outbox` (rows a stop cut off go again);
/// the buttons the state file says are under them are known from the start.
pub async fn open(
    client: matrix_sdk::Client,
    state: JsonFile<State>,
    mute: bool,
    zone: Zone,
    outbox: &Path,
) -> anyhow::Result<Live<AlertMessages>> {
    open_with(client, state, mute, zone, outbox, Policy::default()).await
}

/// [`open`] with the outbox's `policy` (tests: no pause between tries).
pub async fn open_with(
    client: matrix_sdk::Client,
    state: JsonFile<State>,
    mute: bool,
    zone: Zone,
    outbox: &Path,
    policy: Policy,
) -> anyhow::Result<Live<AlertMessages>> {
    let source = AlertMessages {
        state: state.clone(),
        mute,
        zone,
    };
    let outbox = Outbox::new(OUTBOX_QUEUE, JsonStore::open(outbox)?).with_policy(policy);
    outbox.reconcile().await?;
    let live = Live::new(client, source, outbox);
    for message in state.read(|state| state.alert_messages.clone()) {
        if let (Some(event), Some(buttons)) = (&message.event, message.buttons) {
            live.know_buttons(&message.room, event, buttons);
        }
    }
    Ok(live)
}

impl AlertMessages {
    fn message(&self, id: &str) -> Option<AlertMessage> {
        self.state.read(|state| {
            state
                .alert_messages
                .iter()
                .find(|message| message.id == id)
                .cloned()
        })
    }
}

impl live::Source for AlertMessages {
    async fn shown(&self) -> Vec<Shown> {
        self.state.read(|state| {
            let quiets = state.quiets.iter().filter_map(|quiet| {
                let event = quiet.event.as_ref()?;
                Some(Shown::new(quiet.id.clone(), &quiet.room, event))
            });
            state
                .alert_messages
                .iter()
                .filter_map(|message| {
                    let event = message.event.as_ref()?;
                    Some(Shown::new(message.id.clone(), &message.room, event))
                })
                .chain(quiets)
                .collect()
        })
    }

    async fn render(&self, id: &str, room: &RoomId, purpose: Purpose) -> Option<View> {
        if id.starts_with(QUIET) {
            let quiet = self.state.read(|s| {
                s.quiets
                    .iter()
                    .find(|q| q.id == id && q.room == room)
                    .cloned()
            })?;
            return Some(View::new(
                format::message(quiet_text(&quiet, self.zone)).notice(),
            ));
        }
        if let Some(of) = id.strip_suffix(RESOLVED) {
            let message = self.message(of).filter(|m| m.room == room)?;
            return resolved_view(&message, purpose, self.zone);
        }
        if let Some(of) = id.strip_suffix(JOINED) {
            let message = self.message(of).filter(|m| m.room == room)?;
            return joined_view(&message, purpose);
        }
        if let Some(of) = id.strip_suffix(REPEAT) {
            let message = self.message(of).filter(|m| m.room == room)?;
            return repeat_view(&message, purpose);
        }
        let message = self.message(id).filter(|m| m.room == room)?;
        // resolved before it went out: nothing to say any more (as before: an alert not sent
        // yet when it was gone was never sent)
        if purpose == Purpose::Post && message.is_resolved() {
            return None;
        }
        let buttons: &[&str] = match self.mute && message.repeatable() {
            true => &[MUTE],
            false => &[],
        };
        Some(View::new(format::message(alert_text(&message, self.zone))).buttons(buttons))
    }

    async fn posted(&self, id: &str, room: &RoomId, event: &EventId) {
        if is_note(id) {
            return;
        }
        if id.starts_with(QUIET) {
            let event = event.to_owned();
            let kept = self
                .state
                .change(|state| {
                    if let Some(q) = state
                        .quiets
                        .iter_mut()
                        .find(|q| q.id == id && q.room == room)
                    {
                        q.event = Some(event);
                    }
                })
                .await;
            if let Err(not_saved) = kept {
                warn!("Failed to save the quiet's message: {}", not_saved.error);
            }
            return;
        }
        self.change(id, room, |message| message.event = Some(event.to_owned()))
            .await;
    }

    async fn buttons_placed(&self, id: &str, room: &RoomId, _event: &EventId, buttons: &Buttons) {
        if is_note(id) {
            return;
        }
        let buttons = buttons.clone();
        self.change(id, room, |message| message.buttons = Some(buttons))
            .await;
    }
}

impl AlertMessages {
    async fn change(&self, id: &str, room: &RoomId, f: impl FnOnce(&mut AlertMessage)) {
        let changed = self
            .state
            .change(|state| {
                if let Some(message) = state
                    .alert_messages
                    .iter_mut()
                    .find(|m| m.id == id && m.room == room)
                {
                    f(message);
                }
            })
            .await;
        if let Err(not_saved) = changed {
            warn!("Failed to save an alert message: {}", not_saved.error);
        }
    }
}

/// What an alert message shows: an entry per alert, the active ones as raised, the resolved
/// ones with how long they lasted. Entries of more than one line are paragraphs.
fn alert_text(message: &AlertMessage, zone: Zone) -> Text {
    let entries: Vec<Vec<Piece>> = message
        .lines
        .iter()
        .map(|line| entry(line, message.raised, zone))
        .collect();
    let gap = match entries.iter().any(|e| several_lines(e)) {
        true => "\n\n",
        false => "\n",
    };
    let mut pieces = Vec::new();
    for (n, entry) in entries.into_iter().enumerate() {
        if n > 0 {
            pieces.push(Piece::Markup(gap.to_owned()));
        }
        pieces.extend(entry);
    }
    into_text(pieces)
}

/// A part of an alert's entry: the bot's markup (a host issue, a line of the image before),
/// or text from Prometheus, always shown as it is.
#[derive(Debug, Clone, PartialEq)]
enum Piece {
    Markup(String),
    Plain(String),
    Bold(String),
    Link(String, String),
}

fn into_text(pieces: Vec<Piece>) -> Text {
    pieces
        .into_iter()
        .fold(Text::new(), |text, piece| match piece {
            Piece::Markup(markup) => text.trusted_markup(markup),
            Piece::Plain(plain) => text.push(plain),
            Piece::Bold(bold) => text.bold(bold),
            // not Text::link: mxbot-common writes a `%` in the URL as `%25` there, so a path
            // the rule escaped (`%2F` in a port name) would reach Grafana escaped twice. The
            // URL is checked in prometheus::dashboard_link (no space, bracket or quote).
            Piece::Link(label, url) => text.trusted_markup(format!(
                "[{}]({url})",
                mxbot_common::format::literal(&label)
            )),
        })
}

fn several_lines(pieces: &[Piece]) -> bool {
    pieces.iter().any(|piece| match piece {
        Piece::Plain(text) | Piece::Markup(text) => text.contains('\n'),
        _ => false,
    })
}

/// One alert as the room reads it. `raised`: when its message was raised (the start of
/// "resolved after", and the day "since" is counted from).
///
/// A host issue, and a line the image before raised, read as before:
/// `🔴 **<server>**: <issue>`. A Prometheus alert with a `subject`:
///
/// ```text
/// 🟡 **<subject>**: <summary>, since 14:32
/// <description>
/// Possible causes: <suspected_cause>.
/// Next: <action>.
/// 📈 [<title>](<grafana_url><dashboard>&from=…&to=now)
/// ```
fn entry(line: &AlertLine, raised: DateTime<Utc>, zone: Zone) -> Vec<Piece> {
    let raised = line.raised.unwrap_or(raised);
    // an event reads as it was raised, also once it is over
    let resolved = line.resolved.filter(|_| !line.is_event());
    let resolved_after = resolved.map(|gone| {
        let lasted = gone.signed_duration_since(raised).num_seconds().max(0) as u64;
        format::duration_human(lasted)
    });
    let Some(detail) = &line.detail else {
        return vec![Piece::Markup(match resolved_after {
            None => alert_line(&line.level, &line.server, &line.message),
            Some(after) => format!(
                "✅ **{}**: {} (resolved after {after})",
                line.server, line.message
            ),
        })];
    };
    let (head, headline) = match &detail.subject {
        Some(subject) => (subject.clone(), detail.summary.clone()),
        None => (line.server.clone(), line.message.clone()),
    };
    if let Some(after) = resolved_after {
        return vec![
            Piece::Markup("✅ ".to_owned()),
            Piece::Bold(head),
            Piece::Plain(format!(": {headline} (resolved after {after})")),
        ];
    }
    let mut first = format!(": {headline}");
    if let (Some(_), Some(since)) = (&detail.subject, detail.since) {
        first.push_str(&format!(", since {}", since_label(since, raised, zone)));
    }
    let mut pieces = vec![
        Piece::Markup(format!("{} ", line.level.emoji())),
        Piece::Bold(head),
        Piece::Plain(first),
    ];
    let mut more = String::new();
    if detail.subject.is_some() && !detail.description.is_empty() {
        more.push_str(&format!("\n{}", detail.description));
    }
    if let Some(cause) = &detail.cause {
        more.push_str(&format!("\nPossible causes: {}", sentence(cause)));
    }
    if let Some(action) = &detail.action {
        more.push_str(&format!("\nNext: {}", sentence(action)));
    }
    if !more.is_empty() {
        pieces.push(Piece::Plain(more));
    }
    if let Some(link) = &detail.link {
        pieces.push(Piece::Markup("\n📈 ".to_owned()));
        pieces.push(Piece::Link(link.title.clone(), link.url.clone()));
    }
    pieces
}

/// `since` in the bot's zone: the time on the day the message was raised, the day too before.
pub(crate) fn since_label(since: DateTime<Utc>, raised: DateTime<Utc>, zone: Zone) -> String {
    let (since, raised) = (zone.local(since), zone.local(raised));
    match since.date() == raised.date() {
        true => since.format("%H:%M").to_string(),
        false => since.format("%a %d %b %H:%M").to_string(),
    }
}

/// `text` ending in a full stop.
fn sentence(text: &str) -> String {
    let text = text.trim();
    match text.ends_with(['.', '!', '?']) {
        true => text.to_owned(),
        false => format!("{text}."),
    }
}

/// The headline of an alert: `🟡 **<subject>**: <summary>`, or its line as before.
fn headline(line: &AlertLine, detail: Option<&Detail>) -> Vec<Piece> {
    match detail {
        Some(Detail {
            subject: Some(subject),
            summary,
            ..
        }) => vec![
            Piece::Markup(format!("{} ", line.level.emoji())),
            Piece::Bold(subject.clone()),
            Piece::Plain(format!(": {summary}")),
        ],
        Some(_) => vec![
            Piece::Markup(format!("{} ", line.level.emoji())),
            Piece::Bold(line.server.clone()),
            Piece::Plain(format!(": {}", line.message)),
        ],
        None => vec![Piece::Markup(alert_line(
            &line.level,
            &line.server,
            &line.message,
        ))],
    }
}

/// The notice in `message`'s thread that alerts on it are resolved: each line as the edit shows
/// it (plan 6.8).
fn resolved_view(message: &AlertMessage, purpose: Purpose, zone: Zone) -> Option<View> {
    if purpose != Purpose::Post {
        return None;
    }
    let root = message.event.as_ref()?;
    let mut pieces = Vec::new();
    for code in &message.resolved_note {
        let Some(line) = message
            .lines
            .iter()
            .rev()
            .find(|l| &l.code == code && l.resolved.is_some())
        else {
            continue;
        };
        if !pieces.is_empty() {
            pieces.push(Piece::Markup("\n".to_owned()));
        }
        pieces.extend(entry(line, message.raised, zone));
    }
    if pieces.is_empty() {
        return None;
    }
    Some(View::new(
        format::message(into_text(pieces))
            .notice()
            .thread_fallback(root, root),
    ))
}

/// The note in `message`'s thread that alerts joined it: their headlines, quiet (a notice).
fn joined_view(message: &AlertMessage, purpose: Purpose) -> Option<View> {
    if purpose != Purpose::Post {
        return None;
    }
    let root = message.event.as_ref()?;
    let mut pieces = vec![Piece::Markup("➕ **Joined this alert**".to_owned())];
    for code in &message.joined {
        let Some(line) = message.active(code) else {
            continue;
        };
        pieces.push(Piece::Markup("\n".to_owned()));
        pieces.extend(headline(line, line.detail.as_ref()));
    }
    if pieces.len() == 1 {
        return None;
    }
    Some(View::new(
        format::message(into_text(pieces))
            .notice()
            .thread_fallback(root, root),
    ))
}

/// The newest repeat of `message` in its thread: its alerts that are still active, as they
/// read when it was due (a Prometheus alert with a subject: its headline). Posted only (a
/// repeat is never edited), and only once the message is out.
fn repeat_view(message: &AlertMessage, purpose: Purpose) -> Option<View> {
    if purpose != Purpose::Post {
        return None;
    }
    let root = message.event.as_ref()?;
    let mut pieces = Vec::new();
    // those worse than when they were acknowledged first, under their own heading
    for (worse, heading) in [
        (true, "📈 **Worse than when acknowledged**"),
        (false, "🔁 **Still active**"),
    ] {
        let mut any = false;
        for (code, text) in &message.repeated {
            let Some(line) = message.active(code) else {
                continue;
            };
            if message.repeated_worse.contains(code) != worse {
                continue;
            }
            if !any {
                if !pieces.is_empty() {
                    pieces.push(Piece::Markup("\n".to_owned()));
                }
                pieces.push(Piece::Markup(heading.to_owned()));
                any = true;
            }
            pieces.push(Piece::Markup("\n".to_owned()));
            match message.repeated_detail.get(code) {
                Some(Detail {
                    subject: Some(subject),
                    summary,
                    ..
                }) => pieces.extend([
                    Piece::Markup(format!("{} ", line.level.emoji())),
                    Piece::Bold(subject.clone()),
                    Piece::Plain(format!(": {summary}")),
                ]),
                _ => pieces.push(Piece::Markup(text.clone())),
            }
        }
    }
    if pieces.is_empty() {
        return None;
    }
    Some(View::new(
        format::message(into_text(pieces)).thread_fallback(root, root),
    ))
}

/// What the acknowledgements say this round: the alerts they hold (quiet), and those that got
/// worse than when they were acknowledged (due now, the acknowledgement ended).
#[derive(Default)]
pub(crate) struct Acks {
    holding: std::collections::HashSet<String>,
    worse: std::collections::HashSet<String>,
}

/// The acknowledgements at `now`, kept up to date with this round's `issues`: an active alert
/// at a higher level, or with a higher value (more reallocated sectors), than when it was
/// acknowledged is worse and ends its acknowledgement; one that is gone is forgotten after
/// [`ACKNOWLEDGED_GONE_AT_MOST`] (`unknown`: codes this round could not see, kept as they are).
async fn acknowledgements(
    ctx: &BotContext,
    issues: &[HealthIssue],
    unknown: &(dyn Fn(&str) -> bool + Sync),
    now: DateTime<Utc>,
) -> Acks {
    let active: HashMap<&str, &HealthIssue> = issues.iter().map(|i| (i.code.as_str(), i)).collect();
    let changed = ctx
        .state
        .change(|state| {
            let mut acks = Acks::default();
            if state.acknowledged.is_empty() {
                return acks;
            }
            for (code, ack) in &mut state.acknowledged {
                match active.get(code.as_str()) {
                    Some(issue) => {
                        ack.gone = None;
                        if !ack.holds(now) {
                            continue;
                        }
                        let worse = issue.level.rank() > ack.level.rank()
                            || matches!((issue.value, ack.value), (Some(v), Some(was)) if v > was);
                        if worse {
                            info!(%code, "Acknowledged alert got worse: reported again");
                            ack.ended = Some(now);
                            acks.worse.insert(code.clone());
                        } else {
                            acks.holding.insert(code.clone());
                        }
                    }
                    None if unknown(code) => {}
                    None => {
                        ack.gone.get_or_insert(now);
                    }
                }
            }
            state.acknowledged.retain(|_, ack| {
                ack.gone
                    .is_none_or(|gone| now - gone < ACKNOWLEDGED_GONE_AT_MOST)
            });
            acks
        })
        .await;
    changed.unwrap_or_else(|not_saved| {
        warn!("Failed to save the acknowledgements: {}", not_saved.error);
        not_saved.value
    })
}

/// The server could not say who reacted how: nothing is decided on it this round.
#[derive(Debug)]
struct Unsure;

/// When an admin last gave 🔕 on `event` (none: no admin did), read from the server each time,
/// so a 🔕 given while the bot was away counts and one taken back does not.
async fn newest_admin_tap(
    ctx: &BotContext,
    room: &RoomId,
    event: &EventId,
) -> Result<Option<DateTime<Utc>>, Unsure> {
    let Some(room) = ctx.client.get_room(room) else {
        return Err(Unsure);
    };
    let collected = match reaction::collect(&room, event).await {
        Ok(collected) => collected,
        Err(error) => {
            warn!(event_id = %event, "Could not read an alert's reactions: {error}");
            return Err(Unsure);
        }
    };
    Ok(collected
        .taps
        .iter()
        .filter(|tap| Some(&tap.sender) != collected.own.as_ref())
        .filter(|tap| reaction::is_one_of(&tap.key, &[MUTE]))
        .filter(|tap| {
            let admin = ctx.bot.is_admin(&tap.sender);
            if !admin {
                debug!(event_id = %event, "A 🔕 from someone who is no admin: not counted");
            }
            admin
        })
        .filter_map(|tap| DateTime::from_timestamp_millis(i64::from(tap.at.0)))
        .max())
}

/// Learns the acknowledgement an admin's 🔕 on `message` gives: its active alerts that were on
/// it when the 🔕 came (an alert that joined later is not acknowledged by it), unless one was
/// acknowledged by that 🔕 or a newer one before (an acknowledgement that ended stays ended).
/// The level and value an alert is acknowledged at are those its message showed; `now`: the
/// values of this round, for a line kept before values were (none: as shown). A 🔕 taken back
/// ends what it acknowledged.
async fn learn_acknowledgement(
    ctx: &BotContext,
    message: &AlertMessage,
    now: &[&HealthIssue],
) -> Result<(), Unsure> {
    let Some(event) = &message.event else {
        return Ok(());
    };
    let newest = newest_admin_tap(ctx, &message.room, event).await?;
    let Some(tap) = newest else {
        let kept = ctx
            .state
            .change(|state| {
                state.acknowledged.retain(|code, ack| {
                    let taken_back = ack.message.as_deref() == Some(message.id.as_str());
                    if taken_back {
                        info!(%code, "The 🔕 was taken back: no longer acknowledged");
                    }
                    !taken_back
                })
            })
            .await;
        if let Err(not_saved) = kept {
            warn!("Failed to save an acknowledgement: {}", not_saved.error);
        }
        return Ok(());
    };
    let current: HashMap<&str, Option<f64>> =
        now.iter().map(|i| (i.code.as_str(), i.value)).collect();
    let kept = ctx
        .state
        .change(|state| {
            let Some(message) = state.alert_messages.iter().find(|m| m.id == message.id) else {
                return;
            };
            for line in message.lines.iter().filter(|l| l.resolved.is_none()) {
                if line.is_event() || line.raised.is_some_and(|joined| joined > tap) {
                    continue;
                }
                if state
                    .acknowledged
                    .get(&line.code)
                    .is_some_and(|ack| ack.at >= tap)
                {
                    // taken back, and an older one given before it is the newest now
                    let ack = &state.acknowledged[&line.code];
                    if ack.at > tap && ack.message.as_deref() == Some(message.id.as_str()) {
                        state.acknowledged.remove(&line.code);
                    } else {
                        continue;
                    }
                }
                info!(code = %line.code, "Alert acknowledged by an admin's 🔕");
                let value = line
                    .value
                    .or_else(|| current.get(line.code.as_str()).copied().flatten());
                state.acknowledged.insert(
                    line.code.clone(),
                    Ack {
                        at: tap,
                        level: line.level.clone(),
                        value,
                        headline: headline_text(line),
                        message: Some(message.id.clone()),
                        gone: None,
                        ended: None,
                    },
                );
            }
        })
        .await;
    if let Err(not_saved) = kept {
        warn!("Failed to save an acknowledgement: {}", not_saved.error);
    }
    Ok(())
}

/// An alert's headline as plain text: `<subject>: <summary>`, or what its line says.
fn headline_text(line: &AlertLine) -> String {
    match &line.detail {
        Some(Detail {
            subject: Some(subject),
            summary,
            ..
        }) => format!("{subject}: {summary}"),
        _ => line.message.clone(),
    }
}

/// Until when each alert (its code) is acknowledged at `now` (sooner if it gets worse), with
/// what admins' 🔕 on the open alert messages say now (a question to the server per message).
/// `None` when the server could not say for one of them. Nothing is asked, and nothing is
/// acknowledged, when 🔕 is switched off.
pub async fn acknowledged_until(
    ctx: &BotContext,
    now: DateTime<Utc>,
) -> Option<HashMap<String, DateTime<Utc>>> {
    if ctx.alerts.is_none() || !ctx.config.alerts.mutes() {
        return Some(HashMap::new());
    }
    let messages = ctx.state.read(|state| state.alert_messages.clone());
    let mut sure = true;
    for message in messages.iter().filter(|m| !m.is_resolved()) {
        sure &= learn_acknowledgement(ctx, message, &[]).await.is_ok();
    }
    if !sure {
        return None;
    }
    Some(ctx.state.read(|state| {
        state
            .acknowledged
            .iter()
            .filter(|(_, ack)| ack.holds(now))
            .map(|(code, ack)| (code.clone(), ack.at + ACKNOWLEDGED_FOR))
            .collect()
    }))
}

/// The acknowledged alerts that are active, as the daily report names them in one line.
pub fn acknowledged_line(state: &State, now: DateTime<Utc>) -> Option<String> {
    let mut named: Vec<&str> = state
        .acknowledged
        .values()
        .filter(|ack| ack.holds(now) && ack.gone.is_none())
        .map(|ack| ack.headline.as_str())
        .collect();
    named.sort_unstable();
    (!named.is_empty()).then(|| named.join(" · "))
}

// ── The monitoring's own warnings ─────────────────────────────────────────────────

/// The time of the newest daily report at or before `now`.
pub(crate) fn last_report_at(ctx: &BotContext, now: DateTime<Utc>) -> DateTime<Utc> {
    let time = ctx.config.schedule.daily_report_time;
    let today = ctx.zone.at_time(ctx.zone.local(now).date(), time);
    match today <= now {
        true => today,
        false => ctx
            .zone
            .at_time(ctx.zone.local(now).date() - chrono::Days::new(1), time),
    }
}

/// The evaluation's run E6: a warning that the monitoring sees something badly (`kind: data`:
/// failed reads, a switch's management that answers unreliably, missing speed tests) is
/// information for the daily report, not a message, until it has lasted more than
/// [`INFO_AT_MOST`] at a daily report; then it is raised as usual, right after that report,
/// the switches' together on one message rather than one by one at night (so at most two days
/// after it began). A critical one (no backup state at all) is raised at once, as is one already on a
/// message. A pause shorter than its `settle` does not start it anew. Returns the codes held;
/// keeps them in the state for the report, the ended ones until a report named them.
pub(crate) async fn hold_as_info(
    ctx: &BotContext,
    issues: &[HealthIssue],
    details: &Details,
    unknown: &(dyn Fn(&str) -> bool + Sync),
    now: DateTime<Utc>,
) -> std::collections::HashSet<String> {
    let report = last_report_at(ctx, now);
    let changed = ctx
        .state
        .change(|state| {
            let on_message: std::collections::HashSet<String> = state
                .alert_messages
                .iter()
                .flat_map(|m| m.lines.iter().filter(|l| l.resolved.is_none()))
                .map(|l| l.code.clone())
                .collect();
            let mut held = std::collections::HashSet::new();
            let mut seen = Vec::new();
            for issue in issues {
                let Some(detail) = details.get(&issue.code) else {
                    continue;
                };
                if detail.kind.as_deref() != Some("data") || issue.level != IssueLevel::Warning {
                    continue;
                }
                seen.push(issue.code.clone());
                if on_message.contains(&issue.code) {
                    state.held_info.remove(&issue.code);
                    continue;
                }
                let start = detail.since.unwrap_or(now).min(now);
                let entry = state
                    .held_info
                    .entry(issue.code.clone())
                    .and_modify(|held| {
                        let settle = chrono::Duration::seconds(
                            held.settle_secs
                                .unwrap_or(RESOLVE_GRACE_MINUTES * 60)
                                .max(0),
                        );
                        if held.gone.is_some_and(|gone| now - gone >= settle) {
                            held.since = start;
                        }
                        held.gone = None;
                        held.since = held.since.min(start);
                    })
                    .or_insert_with(|| HeldInfo {
                        since: start,
                        subject: None,
                        summary: String::new(),
                        gone: None,
                        settle_secs: None,
                    });
                entry.subject = detail.subject.clone();
                entry.summary = detail.summary.clone();
                entry.settle_secs = detail.settle_secs;
                if entry.since + INFO_AT_MOST > report {
                    held.insert(issue.code.clone());
                } else {
                    info!(code = %issue.code, "Monitoring warning for more than a day: raised");
                    state.held_info.remove(&issue.code);
                }
            }
            for (code, entry) in &mut state.held_info {
                if !seen.contains(code) && !unknown(code) {
                    entry.gone.get_or_insert(now);
                }
            }
            // over (gone for its settle) and named by a report since it ended
            state.held_info.retain(|_, entry| {
                let settle = chrono::Duration::seconds(
                    entry
                        .settle_secs
                        .unwrap_or(RESOLVE_GRACE_MINUTES * 60)
                        .max(0),
                );
                !entry
                    .gone
                    .is_some_and(|gone| now - gone >= settle && gone < report)
            });
            held
        })
        .await;
    changed.unwrap_or_else(|not_saved| {
        warn!("Failed to save the held information: {}", not_saved.error);
        not_saved.value
    })
}

/// The held monitoring warnings as the daily report lists them at `now`: `(subject, text)`,
/// the active ones with since when, the ended ones with when they were.
pub fn held_info_lines(state: &State, now: DateTime<Utc>, zone: Zone) -> Vec<(String, String)> {
    let mut held: Vec<&HeldInfo> = state.held_info.values().collect();
    held.sort_by_key(|h| (h.since, h.subject.clone()));
    held.into_iter()
        .map(|h| {
            let subject = h.subject.clone().unwrap_or_else(|| "Prometheus".to_owned());
            let text = match h.gone {
                None => format!("{}, since {}", h.summary, since_label(h.since, now, zone)),
                Some(gone) => format!(
                    "{}, from {} to {}",
                    h.summary,
                    since_label(h.since, now, zone),
                    since_label(gone, now, zone)
                ),
            };
            (subject, text)
        })
        .collect()
}

/// The bot's own findings that belong to a group of Prometheus' alerts (the evaluation's run
/// E6): a stale or missing backup joins the open message of the failed backup (`backup`), as a
/// `fault`. They read as before (no subject).
pub fn host_details(issues: &[HealthIssue]) -> Details {
    issues
        .iter()
        .filter(|i| i.code.starts_with("backup_stale:") || i.code.starts_with("backup_missing:"))
        .map(|i| {
            (
                i.code.clone(),
                Detail {
                    summary: i.message.clone(),
                    group: Some("backup".to_owned()),
                    kind: Some("fault".to_owned()),
                    ..Detail::default()
                },
            )
        })
        .collect()
}

/// [`process_alerts`] with the alerts on one message each round: the lines whose issue was
/// forgotten (`forgotten`: since when gone) are edited to resolved, the `due` alerts that are
/// on a message already are repeated in its thread (unless muted), the others are a new
/// message.
#[allow(clippy::too_many_arguments)]
async fn on_one_message(
    ctx: &BotContext,
    live: &Live<AlertMessages>,
    due: &[&HealthIssue],
    details: &Details,
    server_name: &str,
    forgotten: &HashMap<String, DateTime<Utc>>,
    acks: &Acks,
    now: DateTime<Utc>,
) {
    let notice = ctx.config.alerts.resolved_notice;
    // an admin's 🔕 on a message whose alerts are resolved now still acknowledges them: an
    // alert that comes and goes stays quiet when it comes back
    if ctx.config.alerts.mutes() {
        let resolving: Vec<AlertMessage> = ctx.state.read(|state| {
            state
                .alert_messages
                .iter()
                .filter(|m| {
                    m.lines.iter().any(|l| {
                        l.resolved.is_none()
                            && !l.is_event()
                            && !state.last_alert_sent.contains_key(&l.code)
                    })
                })
                .cloned()
                .collect()
        });
        for message in &resolving {
            // the server away: the alert is not acknowledged, at worst it is news again
            let _ = learn_acknowledgement(ctx, message, &[]).await;
        }
    }
    // resolved: the lines whose issue the state forgot (also one forgotten while this was
    // switched off), and messages long resolved let go
    let changed = ctx
        .state
        .change(|state| {
            let alerted = state.last_alert_sent.clone();
            let mut edited = Vec::new();
            for message in &mut state.alert_messages {
                // an event's line stays as it was raised: nothing to edit for it
                let mut changed = false;
                let mut noted = Vec::new();
                for line in &mut message.lines {
                    if line.resolved.is_none() && !alerted.contains_key(&line.code) {
                        line.resolved = Some(forgotten.get(&line.code).copied().unwrap_or(now));
                        changed |= !line.is_event();
                        // a critical one, or one that was repeated: a notice in the thread too
                        if !line.is_event()
                            && (line.level == IssueLevel::Critical || line.repeats > 0)
                        {
                            noted.push(line.code.clone());
                        }
                    }
                }
                if changed {
                    if let Some(event) = &message.event {
                        if !noted.is_empty() && notice {
                            message.resolved_note = noted.clone();
                        } else {
                            noted.clear();
                        }
                        edited.push((
                            message.id.clone(),
                            message.room.clone(),
                            event.clone(),
                            noted,
                        ));
                    }
                }
            }
            let mut dropped = Vec::new();
            state.alert_messages.retain(|message| {
                let last = message.lines.iter().filter_map(|line| line.resolved).max();
                let keep = !matches!(last, Some(last) if message.is_resolved() && now - last > KEEP_RESOLVED);
                if !keep {
                    dropped.extend(message.event.clone().map(|e| (message.room.clone(), e)));
                }
                keep
            });
            (edited, dropped)
        })
        .await;
    let (edited, dropped) = match changed {
        Ok(changed) => changed,
        Err(not_saved) => {
            warn!("Failed to save the alert state: {}", not_saved.error);
            not_saved.value
        }
    };
    for (room, event) in dropped {
        live.forget(&room, &event);
    }
    for (id, room, event, noted) in edited {
        info!(event_id = %event, "Alert resolved: editing its message");
        // a homeserver that is away: the edit waits in the outbox (also across a restart)
        if let Err(error) = live.update(&id, &room).await {
            warn!(event_id = %event, "Alert message not edited: {error:#}");
        }
        if noted.is_empty() {
            continue;
        }
        let key = SendKey::new(
            "health:resolved",
            Occurrence::id(format!(
                "{id}:{}:{}",
                noted.join(","),
                now.timestamp_millis()
            )),
        );
        let note = format!("{id}{RESOLVED}");
        if let Err(error) = live
            .show_as(&note, &room, Show::anew(false).keyed(key))
            .await
        {
            warn!(event_id = %event, "Notice of the resolved alerts not sent: {error:#}");
        }
    }

    // due: on a message already (repeat), or new
    let messages = ctx.state.read(|state| state.alert_messages.clone());
    let mut repeats: Vec<(&AlertMessage, Vec<&HealthIssue>)> = Vec::new();
    let mut new = Vec::new();
    for issue in due {
        match messages.iter().find(|m| m.active(&issue.code).is_some()) {
            Some(message) => match repeats.iter_mut().find(|(m, _)| m.id == message.id) {
                Some((_, issues)) => issues.push(issue),
                None => repeats.push((message, vec![issue])),
            },
            None => new.push(*issue),
        }
    }

    // a new alert whose group (or parent) has an open message of its kind joins it (plan 6.3,
    // the evaluation's run E6)
    let mut joins: Vec<(&AlertMessage, Vec<&HealthIssue>)> = Vec::new();
    let mut alone = Vec::new();
    for issue in new {
        let open = details.get(&issue.code).and_then(|detail| {
            messages.iter().find(|m| {
                m.room == ctx.alert_room_id && m.lines.len() < MAX_LINES && m.joins(detail)
            })
        });
        match open {
            Some(message) => match joins.iter_mut().find(|(m, _)| m.id == message.id) {
                Some((_, issues)) => issues.push(issue),
                None => joins.push((message, vec![issue])),
            },
            None => alone.push(issue),
        }
    }
    for (message, issues) in joins {
        join(ctx, live, message, &issues, details, server_name, now).await;
    }
    if !alone.is_empty() {
        raise(ctx, live, &alone, details, server_name, &messages, now).await;
    }
    for (message, issues) in repeats {
        repeat(ctx, live, message, &issues, details, server_name, acks, now).await;
    }
}

/// The alerts `issues` as one new message.
async fn raise(
    ctx: &BotContext,
    live: &Live<AlertMessages>,
    issues: &[&HealthIssue],
    details: &Details,
    server_name: &str,
    messages: &[AlertMessage],
    raised: DateTime<Utc>,
) {
    let now = raised;
    let mut id = format!("alert:{}", raised.timestamp_millis());
    while messages.iter().any(|m| m.id == id) {
        id.push('+');
    }
    let message = AlertMessage {
        id: id.clone(),
        room: ctx.alert_room_id.clone(),
        event: None,
        raised,
        lines: issues
            .iter()
            .map(|issue| AlertLine {
                code: issue.code.clone(),
                level: issue.level.clone(),
                server: server_name.to_owned(),
                message: issue.message.clone(),
                resolved: None,
                repeats: 0,
                raised: None,
                detail: details.get(&issue.code).cloned(),
                value: issue.value,
            })
            .collect(),
        buttons: None,
        repeated: Vec::new(),
        repeated_detail: HashMap::new(),
        joined: Vec::new(),
        resolved_note: Vec::new(),
        repeated_worse: Vec::new(),
    };
    let codes: Vec<&str> = issues.iter().map(|i| i.code.as_str()).collect();
    info!(?codes, "Sending alert");
    // kept before it goes: the outbox delivers it (a homeserver away, a restart), once
    let kept = ctx
        .state
        .change(|state| {
            for code in &codes {
                state.record_alert(code, now);
            }
            state.alert_messages.push(message);
        })
        .await;
    if let Err(not_saved) = kept {
        warn!("Failed to save the alert state: {}", not_saved.error);
    }
    if let Err(error) = live.show(&id, &ctx.alert_room_id).await {
        warn!(?codes, "Alert not sent: {error:#}");
    }
}

/// The new alerts `issues` as further lines of the open `message` of their group: the message
/// edited quietly, and a note in its thread naming them.
async fn join(
    ctx: &BotContext,
    live: &Live<AlertMessages>,
    message: &AlertMessage,
    issues: &[&HealthIssue],
    details: &Details,
    server_name: &str,
    now: DateTime<Utc>,
) {
    let codes: Vec<String> = issues.iter().map(|i| i.code.clone()).collect();
    info!(?codes, id = %message.id, "Alerts join their group's message");
    let kept = ctx
        .state
        .change(|state| {
            for code in &codes {
                state.record_alert(code, now);
            }
            if let Some(m) = state.alert_messages.iter_mut().find(|m| m.id == message.id) {
                m.lines.extend(issues.iter().map(|issue| AlertLine {
                    code: issue.code.clone(),
                    level: issue.level.clone(),
                    server: server_name.to_owned(),
                    message: issue.message.clone(),
                    resolved: None,
                    repeats: 0,
                    raised: Some(now),
                    detail: details.get(&issue.code).cloned(),
                    value: issue.value,
                }));
                m.joined = codes.clone();
            }
        })
        .await;
    if let Err(not_saved) = kept {
        warn!("Failed to save the alert state: {}", not_saved.error);
    }
    // not out yet: it goes out with them
    let Some(event) = &message.event else {
        return;
    };
    if let Err(error) = live.update(&message.id, &message.room).await {
        warn!(event_id = %event, "Alert message not edited: {error:#}");
    }
    let key = SendKey::new(
        "health:joined",
        Occurrence::id(format!(
            "{}:{}:{}",
            message.id,
            codes.join(","),
            now.timestamp_millis()
        )),
    );
    let id = format!("{}{JOINED}", message.id);
    if let Err(error) = live
        .show_as(&id, &message.room, Show::anew(false).keyed(key))
        .await
    {
        warn!(?codes, "Note of the joined alerts not sent: {error:#}");
    }
}

/// The alerts `issues`, due again, as a repeat in the thread of `message`: not while its
/// first post is still on its way, not those an admin's 🔕 acknowledged (learnt now, when they
/// are due). Those worse than when they were acknowledged (`acks`) are said to be.
#[allow(clippy::too_many_arguments)]
async fn repeat(
    ctx: &BotContext,
    live: &Live<AlertMessages>,
    message: &AlertMessage,
    issues: &[&HealthIssue],
    details: &Details,
    server_name: &str,
    acks: &Acks,
    now: DateTime<Utc>,
) {
    let Some(event) = &message.event else {
        debug!(id = %message.id, "Alert due again, its message is not out yet");
        return;
    };
    let mut issues = issues.to_vec();
    if ctx.config.alerts.mutes() {
        if learn_acknowledgement(ctx, message, &issues).await.is_err() {
            return;
        }
        let holding = |code: &str| {
            ctx.state.read(|state| {
                state
                    .acknowledged
                    .get(code)
                    .is_some_and(|ack| ack.holds(now))
            })
        };
        issues.retain(|issue| !holding(&issue.code));
        if issues.is_empty() {
            debug!(event_id = %event, "Alert due again, acknowledged");
            return;
        }
    }
    let codes: Vec<&str> = issues.iter().map(|i| i.code.as_str()).collect();
    // the key of this repeat: when it was sent last (the same after a stop before it was kept)
    let last = ctx.state.read(|state| {
        codes
            .iter()
            .filter_map(|code| state.last_alert_sent.get(*code))
            .max()
            .map(|at| at.timestamp_millis())
            .unwrap_or_default()
    });
    let key = SendKey::new(
        "health:repeat",
        Occurrence::id(format!("{}:{last}", message.id)),
    );
    // the text as the image before reads it (a rollback), and the annotations as they are now
    let repeated: Vec<(String, String)> = issues
        .iter()
        .map(|issue| {
            (
                issue.code.clone(),
                alert_line(&issue.level, server_name, &issue.message),
            )
        })
        .collect();
    let repeated_detail: HashMap<String, Detail> = issues
        .iter()
        .filter_map(|issue| Some((issue.code.clone(), details.get(&issue.code)?.clone())))
        .collect();
    let worse: Vec<String> = issues
        .iter()
        .filter(|issue| acks.worse.contains(&issue.code))
        .map(|issue| issue.code.clone())
        .collect();
    let values: HashMap<&str, Option<f64>> =
        issues.iter().map(|i| (i.code.as_str(), i.value)).collect();
    info!(?codes, event_id = %event, "Repeating alert in its thread");
    let kept = ctx
        .state
        .change(|state| {
            for code in &codes {
                state.record_alert(code, now);
            }
            if let Some(m) = state.alert_messages.iter_mut().find(|m| m.id == message.id) {
                m.repeated = repeated;
                m.repeated_detail = repeated_detail;
                m.repeated_worse = worse;
                for line in m.lines.iter_mut().filter(|l| l.resolved.is_none()) {
                    if let Some(value) = values.get(line.code.as_str()) {
                        line.repeats += 1;
                        // what the thread shows now: a 🔕 from now on holds up to it
                        line.value = *value;
                        if let Some(issue) = issues.iter().find(|i| i.code == line.code) {
                            line.level = issue.level.clone();
                        }
                    }
                }
            }
        })
        .await;
    if let Err(not_saved) = kept {
        warn!("Failed to save the alert state: {}", not_saved.error);
    }
    let id = format!("{}{REPEAT}", message.id);
    let how = Show::anew(false).keyed(key);
    if let Err(error) = live.show_as(&id, &message.room, how).await {
        warn!(?codes, "Alert repeat not sent: {error:#}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::prometheus::alerts_from;

    /// The fixture's alerts as the bot reads them, its links under Grafana.
    fn fixture() -> Vec<crate::prometheus::Alert> {
        let json: serde_json::Value =
            serde_json::from_str(include_str!("../tests/fixtures/prometheus-alerts.json")).unwrap();
        alerts_from(&json, Some("https://grafana.example.org/"))
    }

    fn line_of(alert: &crate::prometheus::Alert) -> AlertLine {
        AlertLine {
            code: alert.issue.code.clone(),
            level: alert.issue.level.clone(),
            server: "NAS".to_owned(),
            message: alert.issue.message.clone(),
            resolved: None,
            repeats: 0,
            raised: None,
            detail: Some(alert.detail.clone()),
            value: None,
        }
    }

    fn message_of(lines: Vec<AlertLine>, raised: &str) -> AlertMessage {
        AlertMessage {
            id: "alert:1".to_owned(),
            room: "!health:example.org".try_into().unwrap(),
            event: None,
            raised: raised.parse().unwrap(),
            lines,
            buttons: None,
            repeated: Vec::new(),
            repeated_detail: HashMap::new(),
            joined: Vec::new(),
            resolved_note: Vec::new(),
            repeated_worse: Vec::new(),
        }
    }

    fn named<'a>(
        alerts: &'a [crate::prometheus::Alert],
        name: &str,
    ) -> &'a crate::prometheus::Alert {
        alerts
            .iter()
            .find(|a| a.issue.code.starts_with(&format!("prometheus:{name}:")))
            .unwrap()
    }

    #[test]
    fn the_daily_report_names_the_held_warnings_and_what_is_acknowledged() {
        let at = |t: &str| -> DateTime<Utc> { t.parse().unwrap() };
        let now = at("2026-12-04T07:00:00Z");
        let held = |since: &str, gone: Option<&str>| HeldInfo {
            since: at(since),
            subject: Some("sw-b".to_owned()),
            summary: "its management answers unreliably".to_owned(),
            gone: gone.map(at),
            settle_secs: Some(7200),
        };
        let ack = |headline: &str, gone: Option<&str>| Ack {
            at: at("2026-12-01T09:00:00Z"),
            level: IssueLevel::Warning,
            value: Some(1728.0),
            headline: headline.to_owned(),
            message: None,
            gone: gone.map(at),
            ended: None,
        };
        let state = State {
            held_info: [
                ("a".to_owned(), held("2026-12-03T23:05:00Z", None)),
                (
                    "b".to_owned(),
                    held("2026-12-03T10:00:00Z", Some("2026-12-03T11:24:00Z")),
                ),
            ]
            .into(),
            acknowledged: [
                (
                    "disk_realloc:sdb".to_owned(),
                    ack("disk1 (sdb) has 1728 reallocated sectors", None),
                ),
                (
                    "gone".to_owned(),
                    ack("gone for now", Some("2026-12-03T00:00:00Z")),
                ),
                ("office".to_owned(), ack("office: does not answer", None)),
            ]
            .into(),
            ..State::default()
        };
        let zone = Zone::default();
        let lines = held_info_lines(&state, now, zone);
        assert_eq!(
            lines,
            [
                (
                    "sw-b".to_owned(),
                    "its management answers unreliably, from Thu 03 Dec 11:00 to Thu 03 Dec 12:24"
                        .to_owned()
                ),
                (
                    "sw-b".to_owned(),
                    "its management answers unreliably, since 00:05".to_owned()
                ),
            ]
        );
        assert_eq!(
            acknowledged_line(&state, now).as_deref(),
            Some("disk1 (sdb) has 1728 reallocated sectors · office: does not answer")
        );
        // 30 days after the 🔕: none
        assert_eq!(
            acknowledged_line(&state, now + chrono::Duration::days(30)),
            None
        );
    }

    #[test]
    fn a_prefix_covers_its_group_and_what_is_under_it() {
        assert!(covers("ap", "ap"));
        assert!(covers("ap", "ap/ap-example"));
        assert!(covers("ap/", "ap/ap-example"));
        assert!(covers("switch/sw-a", "switch/sw-a"));
        assert!(!covers("switch/sw-a", "switch/sw-ab"));
        assert!(!covers("ap", "apx"));
        assert!(!covers("", "ap"));
        assert!(!covers("wan", "router"));
    }

    /// Plan section 6: the owner's case, from the annotations of a fixture alert.
    #[test]
    fn the_example_message_of_the_plan_is_made_from_a_fixture_alert() {
        let alerts = fixture();
        let message = message_of(
            vec![line_of(named(&alerts, "ApUplinkDowngraded"))],
            "2026-12-01T13:50:00Z",
        );
        let sent = format::message(alert_text(&message, Zone::DEFAULT)).to_json(None);
        let url = "https://grafana.example.org/d/house-wifi/wi-fi?var-ap=ap-example&from=1796128330123&to=now";
        assert_eq!(
            sent["body"],
            format!(
                "🟡 **ap-example**: uplink at 100 Mbit/s instead of 1 Gbit/s, since 14:32\n\
                 Every client of this access point shares that link. Connected to sw-example port 7.\n\
                 Possible causes: a cable or plug with a broken wire pair; the switch port negotiated down after a re-plug.\n\
                 Next: re-seat or swap the patch cable, then check that the link is back at 1 Gbit/s.\n\
                 📈 [Wi-Fi: this access point]({url})"
            )
        );
        let html = sent["formatted_body"].as_str().unwrap();
        assert!(html.contains("<strong>ap-example</strong>"), "{html}");
        let href = url.replace('&', "&amp;");
        assert!(
            html.contains(&format!("<a href=\"{href}\">Wi-Fi: this access point</a>")),
            "{html}"
        );
        assert_eq!(sent["m.mentions"], serde_json::json!({}));
    }

    /// Text from devices (a port description with `*`, `[`) is shown as it is, and a path
    /// escaped by the rule (`%2F`) reaches Grafana as it was written.
    #[test]
    fn values_from_prometheus_are_never_markup_and_links_keep_their_escapes() {
        let alerts = fixture();
        let mut alert = named(&alerts, "SwitchPortInErrors").clone();
        alert.detail.summary = "port *uplink* [7] counts _errors_".to_owned();
        let message = message_of(vec![line_of(&alert)], "2026-12-01T13:50:00Z");
        let sent = format::message(alert_text(&message, Zone::DEFAULT)).to_json(None);
        let html = sent["formatted_body"].as_str().unwrap();
        assert!(html.contains("port *uplink* [7] counts _errors_"), "{html}");
        assert!(
            html.contains("href=\"https://grafana.example.org/d/house-switches/switches?var-switch=sw-example&amp;var-port=GigabitEthernet1%2F0%2F7&amp;from=1796122800000&amp;to=now\""),
            "{html}"
        );
        // no title annotation: "Grafana"
        assert!(html.contains(">Grafana</a>"), "{html}");
    }
}
