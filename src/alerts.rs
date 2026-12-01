//! Alerts into the alert room. With `[alerts] one_message` (the default) an alert lives on one
//! message: the alerts a round raises are one message ([`AlertMessage`], a live message of the
//! bot's), each line edited to "resolved after …" once its issue is gone, repeats after the
//! cooldown in the message's thread, and 🔕 from an admin on it mutes those repeats for a day.
//! Switched off, each alert is a message of its own, repeated as a new one, and nothing is
//! said when it is resolved.

use std::{collections::HashMap, path::Path};

use chrono::{DateTime, Utc};
use matrix_sdk::ruma::{EventId, OwnedRoomId, RoomId};
use mxbot_common::{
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
    state::{AlertLine, AlertMessage, State},
};

/// The reaction that mutes an alert message's repeats, and the bot's button for it.
pub const MUTE: &str = "🔕";
/// How long a 🔕 mutes, from when it was given.
pub const MUTED_FOR: chrono::Duration = chrono::Duration::hours(24);
/// How long a resolved alert message is kept in the state file (its edit is long out by then).
const KEEP_RESOLVED: chrono::Duration = chrono::Duration::days(7);
/// The live message of an alert message's repeat in its thread: its name and this.
const REPEAT: &str = "/repeat";
/// The alert messages' outbox in the store, and its queue in the status file.
pub const OUTBOX_FILE: &str = "alerts-outbox.json";
const OUTBOX_QUEUE: &str = "alert messages";

/// Check active issues against the dedup state and send any new/recurred alerts.
/// `unknown`: codes this round could not see (a source that did not answer): their cooldown stays.
pub async fn process_alerts(
    ctx: &BotContext,
    issues: &[HealthIssue],
    server_name: &str,
    unknown: &(dyn Fn(&str) -> bool + Sync),
) {
    let cooldown = ctx.config.alerts.cooldown_secs;
    let active_codes: Vec<String> = issues.iter().map(|i| i.code.clone()).collect();

    // Clear state entries for issues that have resolved
    // Also when nothing is sent: what is gone since when survives a restart.
    let now = chrono::Utc::now();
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
    let due: Vec<&HealthIssue> = criticals
        .into_iter()
        .chain(warnings)
        .filter(|issue| {
            ctx.state
                .read(|state| state.should_send_alert(&issue.code, cooldown))
        })
        .collect();

    if let Some(live) = &ctx.alerts {
        on_one_message(ctx, live, &due, server_name, &forgotten, now).await;
        return;
    }

    for issue in due {
        info!(code = %issue.code, "Sending alert");

        let msg = alert_line(&issue.level, server_name, &issue.message);

        let key = SendKey::fresh();
        if let Err(e) = send_to_room(ctx, &ctx.alert_room_id, &msg, &key).await {
            warn!(code = %issue.code, "Failed to send alert: {e}");
        } else {
            ctx.state
                .change(|state| state.record_alert(&issue.code))
                .await
                .ok();
        }
    }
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

// ── An alert on one message ──────────────────────────────────────────────────

/// The alert messages as live messages: posted, edited and repeated through their own outbox
/// (`alerts-outbox.json`), rendered from the state file when they go out.
pub struct AlertMessages {
    state: JsonFile<State>,
    /// The 🔕 button under a message while one of its alerts is active.
    mute: bool,
}

/// The alert messages of `state` with their outbox at `outbox` (rows a stop cut off go again);
/// the buttons the state file says are under them are known from the start.
pub async fn open(
    client: matrix_sdk::Client,
    state: JsonFile<State>,
    mute: bool,
    outbox: &Path,
) -> anyhow::Result<Live<AlertMessages>> {
    open_with(client, state, mute, outbox, Policy::default()).await
}

/// [`open`] with the outbox's `policy` (tests: no pause between tries).
pub async fn open_with(
    client: matrix_sdk::Client,
    state: JsonFile<State>,
    mute: bool,
    outbox: &Path,
    policy: Policy,
) -> anyhow::Result<Live<AlertMessages>> {
    let source = AlertMessages {
        state: state.clone(),
        mute,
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
            state
                .alert_messages
                .iter()
                .filter_map(|message| {
                    let event = message.event.as_ref()?;
                    Some(Shown::new(message.id.clone(), &message.room, event))
                })
                .collect()
        })
    }

    async fn render(&self, id: &str, room: &RoomId, purpose: Purpose) -> Option<View> {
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
        let buttons: &[&str] = match self.mute && !message.is_resolved() {
            true => &[MUTE],
            false => &[],
        };
        Some(View::new(format::markdown(&alert_text(&message))).buttons(buttons))
    }

    async fn posted(&self, id: &str, room: &RoomId, event: &EventId) {
        if id.ends_with(REPEAT) {
            return;
        }
        self.change(id, room, |message| message.event = Some(event.to_owned()))
            .await;
    }

    async fn buttons_placed(&self, id: &str, room: &RoomId, _event: &EventId, buttons: &Buttons) {
        if id.ends_with(REPEAT) {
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

/// What an alert message shows: a line per alert, the active ones as raised, the resolved
/// ones with how long they lasted.
fn alert_text(message: &AlertMessage) -> String {
    message
        .lines
        .iter()
        .map(|line| match line.resolved {
            None => alert_line(&line.level, &line.server, &line.message),
            Some(gone) => {
                let lasted = gone
                    .signed_duration_since(message.raised)
                    .num_seconds()
                    .max(0) as u64;
                format!(
                    "✅ **{}**: {} (resolved after {})",
                    line.server,
                    line.message,
                    format::duration_human(lasted)
                )
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// The newest repeat of `message` in its thread: its alerts that are still active, as they
/// read when it was due. Posted only (a repeat is never edited), and only once the message is
/// out.
fn repeat_view(message: &AlertMessage, purpose: Purpose) -> Option<View> {
    if purpose != Purpose::Post {
        return None;
    }
    let root = message.event.as_ref()?;
    let lines: Vec<&str> = message
        .repeated
        .iter()
        .filter(|(code, _)| message.active(code).is_some())
        .map(|(_, text)| text.as_str())
        .collect();
    if lines.is_empty() {
        return None;
    }
    let text = format!("🔁 **Still active**\n{}", lines.join("\n"));
    Some(View::new(
        format::markdown(&text).thread_fallback(root, root),
    ))
}

/// Whether an alert message's repeats are muted now.
#[derive(Debug, PartialEq, Eq)]
enum Mute {
    No,
    Until(DateTime<Utc>),
    /// The server could not say: no repeat now, the next poll asks again.
    Unsure,
}

/// Whether an admin's 🔕 on `event` mutes it at `now`: the newest one counts, for
/// [`MUTED_FOR`] from when it was given. Read from the server each time, so a 🔕 given while
/// the bot was away counts and one taken back does not.
async fn muted(ctx: &BotContext, room: &RoomId, event: &EventId, now: DateTime<Utc>) -> Mute {
    let Some(room) = ctx.client.get_room(room) else {
        return Mute::Unsure;
    };
    let collected = match reaction::collect(&room, event).await {
        Ok(collected) => collected,
        Err(error) => {
            warn!(event_id = %event, "Could not read an alert's reactions, no repeat now: {error}");
            return Mute::Unsure;
        }
    };
    let newest = collected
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
        .max();
    match newest.map(|at| at + MUTED_FOR) {
        Some(until) if now < until => Mute::Until(until),
        _ => Mute::No,
    }
}

/// Until when each alert (its code) is muted at `now` by an admin's 🔕 on its message: the same
/// [`muted`] as for the repeats, a question to the server per alert message with an active
/// alert. `None` when the server could not say for one of them. Nothing is asked, and nothing
/// is muted, when 🔕 is switched off.
pub async fn muted_until(
    ctx: &BotContext,
    now: DateTime<Utc>,
) -> Option<HashMap<String, DateTime<Utc>>> {
    let mut until = HashMap::new();
    if ctx.alerts.is_none() || !ctx.config.alerts.mutes() {
        return Some(until);
    }
    let messages = ctx.state.read(|state| state.alert_messages.clone());
    for message in messages.iter().filter(|m| !m.is_resolved()) {
        let Some(event) = &message.event else {
            continue;
        };
        match muted(ctx, &message.room, event, now).await {
            Mute::No => {}
            Mute::Until(at) => {
                for line in message.lines.iter().filter(|l| l.resolved.is_none()) {
                    until.insert(line.code.clone(), at);
                }
            }
            Mute::Unsure => return None,
        }
    }
    Some(until)
}

/// [`process_alerts`] with the alerts on one message each round: the lines whose issue was
/// forgotten (`forgotten`: since when gone) are edited to resolved, the `due` alerts that are
/// on a message already are repeated in its thread (unless muted), the others are a new
/// message.
async fn on_one_message(
    ctx: &BotContext,
    live: &Live<AlertMessages>,
    due: &[&HealthIssue],
    server_name: &str,
    forgotten: &HashMap<String, DateTime<Utc>>,
    now: DateTime<Utc>,
) {
    // resolved: the lines whose issue the state forgot (also one forgotten while this was
    // switched off), and messages long resolved let go
    let changed = ctx
        .state
        .change(|state| {
            let alerted = state.last_alert_sent.clone();
            let mut edited = Vec::new();
            for message in &mut state.alert_messages {
                let mut changed = false;
                for line in &mut message.lines {
                    if line.resolved.is_none() && !alerted.contains_key(&line.code) {
                        line.resolved = Some(forgotten.get(&line.code).copied().unwrap_or(now));
                        changed = true;
                    }
                }
                if changed {
                    if let Some(event) = &message.event {
                        edited.push((message.id.clone(), message.room.clone(), event.clone()));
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
    for (id, room, event) in edited {
        info!(event_id = %event, "Alert resolved: editing its message");
        // a homeserver that is away: the edit waits in the outbox (also across a restart)
        if let Err(error) = live.update(&id, &room).await {
            warn!(event_id = %event, "Alert message not edited: {error:#}");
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

    if !new.is_empty() {
        raise(ctx, live, &new, server_name, &messages).await;
    }
    for (message, issues) in repeats {
        repeat(ctx, live, message, &issues, server_name, now).await;
    }
}

/// The alerts `issues` as one new message.
async fn raise(
    ctx: &BotContext,
    live: &Live<AlertMessages>,
    issues: &[&HealthIssue],
    server_name: &str,
    messages: &[AlertMessage],
) {
    let raised = Utc::now();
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
            })
            .collect(),
        buttons: None,
        repeated: Vec::new(),
    };
    let codes: Vec<&str> = issues.iter().map(|i| i.code.as_str()).collect();
    info!(?codes, "Sending alert");
    // kept before it goes: the outbox delivers it (a homeserver away, a restart), once
    let kept = ctx
        .state
        .change(|state| {
            for code in &codes {
                state.record_alert(code);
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

/// The alerts `issues`, due again, as a repeat in the thread of `message`: not while its
/// first post is still on its way, not while an admin's 🔕 mutes it.
async fn repeat(
    ctx: &BotContext,
    live: &Live<AlertMessages>,
    message: &AlertMessage,
    issues: &[&HealthIssue],
    server_name: &str,
    now: DateTime<Utc>,
) {
    let Some(event) = &message.event else {
        debug!(id = %message.id, "Alert due again, its message is not out yet");
        return;
    };
    if ctx.config.alerts.mutes() {
        match muted(ctx, &message.room, event, now).await {
            Mute::No => {}
            Mute::Until(until) => {
                debug!(event_id = %event, %until, "Alert due again, muted");
                return;
            }
            Mute::Unsure => return,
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
    let repeated: Vec<(String, String)> = issues
        .iter()
        .map(|issue| {
            (
                issue.code.clone(),
                alert_line(&issue.level, server_name, &issue.message),
            )
        })
        .collect();
    info!(?codes, event_id = %event, "Repeating alert in its thread");
    let kept = ctx
        .state
        .change(|state| {
            for code in &codes {
                state.record_alert(code);
            }
            if let Some(m) = state.alert_messages.iter_mut().find(|m| m.id == message.id) {
                m.repeated = repeated;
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
