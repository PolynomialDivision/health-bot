//! Alerts for one resident (`audience="resident"`, `person`): a private message to that person
//! instead of a line in the alert room.
//!
//! * Who: the person's preferred Matrix account if it is one of their linked ones, else their
//!   house account, from the house directory's snapshot (mxbot-common `directory`). Without a
//!   usable snapshot nothing is sent in that poll.
//! * Where: their private chat with the bot, found or opened by the fleet's register
//!   (mxbot-common `private::Chats`).
//! * How often: one message per person and alert name in `reminder_days`, also when the alert
//!   ends and comes back; while it still fires after them, a reminder. All together at most
//!   `max_new_per_hour` in an hour: the rest wait, and the alert room is told once.
//! * Notices that wait for more than an hour because the directory cannot be read: the alert
//!   room is told once, until it can be read again.
//! * Resolved (gone for its `settle`, else the default grace): the message is edited to say
//!   so, and back if the alert returns; not for `kind: event`.
//!
//! What was sent is in the state file (`resident_notices`).

use std::{
    collections::{BTreeMap, HashSet},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::SystemTime,
};

use chrono::{DateTime, Utc};
use mxbot_common::{
    directory::{Directory, DirectoryConfig, People, Snapshot},
    format::{literal, Notify, Text},
    matrix_sdk::{
        ruma::{OwnedUserId, UserId},
        RoomState,
    },
    private::{Chats, NoBook, Opened},
    send::{self, Occurrence, SendKey},
};
use tracing::{info, warn};

use crate::{
    alerts,
    config::ResidentsConfig,
    context::BotContext,
    format,
    prometheus::{Alert, Resident},
    state::{ResidentNotice, State, Unreadable, RESOLVE_GRACE_MINUTES},
};

/// The window of `max_new_per_hour`.
const GUARD_WINDOW: chrono::Duration = chrono::Duration::hours(1);
/// A resolved alert whose message could not be edited for this long is let go.
const GIVE_UP_EDIT: chrono::Duration = chrono::Duration::days(7);
/// An event (something that happened, not a state that lasts) is told again after this long, not
/// only after the reminder time: a second deletion burst a week later is news of its own.
const EVENT_QUIET: chrono::Duration = chrono::Duration::days(1);
/// Notices that wait longer than this for a readable directory are news for the alert room.
const UNREADABLE_FOR: chrono::Duration = chrono::Duration::hours(1);

/// What a test's directory answers (`None`: it does not answer).
#[cfg(test)]
pub(crate) type Fixed = Arc<Mutex<Option<String>>>;

enum Source {
    Http(Directory),
    /// No token in the environment: nothing can be read.
    NoToken,
    #[cfg(test)]
    Fixed(Fixed),
}

/// The notices to residents: their settings and the directory they are addressed from.
pub struct Residents {
    config: ResidentsConfig,
    reader: DirectoryConfig,
    source: Source,
    /// The last good read of the directory and when it was made (used for `refresh`).
    read: tokio::sync::Mutex<Option<(DateTime<Utc>, Arc<Snapshot>)>>,
    /// What the log said already and still holds (a poll a minute would repeat it).
    logged: Mutex<HashSet<String>>,
}

impl Residents {
    /// The notices as `config` says. Without a token nothing is ever sent (logged).
    pub fn open(config: &ResidentsConfig) -> Self {
        let reader = config.reader();
        let source = match Directory::new(&reader) {
            Ok(directory) => Source::Http(directory),
            Err(error) => {
                warn!("Residents: {error:#}; no notice can be sent");
                Source::NoToken
            }
        };
        Self::with(config, source)
    }

    /// [`Residents::open`] on a directory that answers what the test sets.
    #[cfg(test)]
    pub(crate) fn fixed(config: &ResidentsConfig, answer: Fixed) -> Self {
        Self::with(config, Source::Fixed(answer))
    }

    fn with(config: &ResidentsConfig, source: Source) -> Self {
        Self {
            config: config.clone(),
            reader: config.reader(),
            source,
            read: Default::default(),
            logged: Default::default(),
        }
    }

    /// Whether `what` is news for the log.
    fn news(&self, what: String) -> bool {
        self.logged
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(what)
    }

    fn keep_logged(&self, keep: impl Fn(&str) -> bool) {
        self.logged
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|what| keep(what));
    }

    /// The directory's snapshot to address notices from at `now`: the last read while it is
    /// younger than `refresh`, else a new one. An error (logged; why, in short) when it cannot
    /// be read or is too old: the caller sends nothing and asks again at the next poll.
    async fn snapshot(&self, now: DateTime<Utc>) -> Result<Arc<Snapshot>, String> {
        let mut read = self.read.lock().await;
        let usable = read.as_ref().is_some_and(|(at, snapshot)| {
            (now - *at)
                .to_std()
                .is_ok_and(|age| age < self.reader.refresh())
                && !snapshot.is_stale(&self.reader, SystemTime::from(now))
        });
        if !usable {
            let answer = match &self.source {
                Source::Http(directory) => directory.snapshot().await,
                Source::NoToken => Err(anyhow::anyhow!(
                    "no directory token in {}",
                    self.reader.token_env
                )),
                #[cfg(test)]
                Source::Fixed(answer) => {
                    let body = answer.lock().unwrap().clone();
                    match body {
                        Some(body) => mxbot_common::directory::parse(
                            body.as_bytes(),
                            self.reader.stale_after(),
                            SystemTime::from(now),
                        ),
                        None => Err(anyhow::anyhow!("the directory does not answer")),
                    }
                }
            };
            match answer {
                Ok(snapshot) => {
                    self.keep_logged(|what| !what.starts_with("directory: "));
                    *read = Some((now, Arc::new(snapshot)));
                }
                Err(error) => {
                    // once per failure, not per poll (a stale snapshot's age changes)
                    if self.news("directory: failing".to_owned()) {
                        warn!("Residents: {error:#}; no notice is sent until it can be read");
                    }
                    return Err(mxbot_common::status::sanitize_reason(&format!("{error:#}")));
                }
            }
        }
        match read.as_ref() {
            Some((_, snapshot)) => Ok(Arc::clone(snapshot)),
            None => Err("no snapshot".to_owned()),
        }
    }
}

/// Where a notice for `person` (their id in the directory) goes: their preferred account if it
/// is one of their linked (verified) ones, else their house account. Nowhere (why) for someone
/// the directory does not know, who is not active, or whose account another person claims too.
pub(crate) fn recipient(people: &People, person: &str) -> Result<OwnedUserId, &'static str> {
    let Some(person) = people.by_id(person) else {
        return Err("not in the directory");
    };
    if !person.active {
        return Err("not active");
    }
    let account = match &person.matrix.preferred {
        Some(preferred) if person.matrix.linked.contains(preferred) => preferred,
        _ => &person.matrix.house,
    };
    if people.is_conflict(account) {
        return Err("their account is claimed by two people");
    }
    Ok(account.clone())
}

/// What a notice reads: its text as the rule wrote it (never markup), its link; a reminder and
/// a resolved one say so first.
fn notice_text(text: &str, link: Option<&str>, reminder: bool, resolved: bool) -> Text {
    let mut out = Text::new();
    if resolved {
        out = out.markup("✅ **Erledigt · Resolved**\n\n");
    } else if reminder {
        out = out.markup("🔁 **Erinnerung · Reminder**\n\n");
    }
    out = out.push(text);
    // not Text::link: it would escape a `%` of the address again (see alerts::into_text); the
    // address is checked where it is read (prometheus::is_plain_link)
    match link.filter(|_| !resolved) {
        Some(url) => out
            .markup("\n\n🔗 ")
            .trusted_markup(format!("[{}]({url})", literal(url))),
        None => out,
    }
}

/// The key of the one message a person gets per alert name.
fn key_of(resident: &Resident) -> String {
    format!("{}/{}", resident.person, resident.name)
}

/// The notices kept up to date with this round's `firing` codes: one whose alert is gone
/// (`seen`: Prometheus could say so) is resolved after its grace, unless it is an event; one
/// whose alert is back is not. A notice is forgotten once its `reminder` time is over, its
/// alert is gone and its message says so (or never will).
fn follow(
    state: &mut State,
    firing: &HashSet<&str>,
    seen: bool,
    reminder: chrono::Duration,
    now: DateTime<Utc>,
) {
    for notice in state.resident_notices.values_mut() {
        if firing.contains(notice.code.as_str()) {
            notice.gone = None;
            notice.resolved = false;
        } else if seen {
            let gone = *notice.gone.get_or_insert(now);
            let grace = chrono::Duration::seconds(
                notice
                    .settle_secs
                    .unwrap_or(RESOLVE_GRACE_MINUTES * 60)
                    .max(0),
            );
            notice.resolved = !notice.once && now - gone >= grace;
        }
    }
    state.resident_notices.retain(|_, notice| {
        let said = notice.once
            || notice.shown_resolved
            || notice.gone.is_some_and(|gone| now - gone >= GIVE_UP_EDIT);
        !(now - notice.sent >= reminder && notice.gone.is_some() && said)
    });
    state.resident_sent.retain(|at| now - *at < GUARD_WINDOW);
}

/// A message that is due: the first one for its key, or its reminder.
struct Due<'a> {
    key: String,
    alert: &'a Alert,
    resident: &'a Resident,
    reminder: bool,
    /// When the message before it was sent.
    previous: Option<DateTime<Utc>>,
}

/// The messages due at `now`: per person and alert name one, when none was sent in the last
/// `reminder` (an event: in the last day, and never called a reminder). Of several alerts of one name, the one the last message was about, else the
/// first. A message whose alert is gone gets its resolved edit before another one follows.
fn due<'a>(
    state: &State,
    alerts: &'a [Alert],
    reminder: chrono::Duration,
    now: DateTime<Utc>,
) -> Vec<Due<'a>> {
    let mut by_key: BTreeMap<String, Vec<(&Alert, &Resident)>> = BTreeMap::new();
    for alert in alerts {
        if let Some(resident) = &alert.resident {
            by_key
                .entry(key_of(resident))
                .or_default()
                .push((alert, resident));
        }
    }
    by_key
        .into_iter()
        .filter_map(|(key, instances)| {
            let notice = state.resident_notices.get(&key);
            if let Some(notice) = notice {
                let edit_waits = !notice.once && notice.gone.is_some() && !notice.shown_resolved;
                let quiet = if notice.once {
                    reminder.min(EVENT_QUIET)
                } else {
                    reminder
                };
                if now - notice.sent < quiet || edit_waits {
                    return None;
                }
            }
            let same = notice.and_then(|notice| {
                instances
                    .iter()
                    .find(|(alert, _)| alert.issue.code == notice.code)
            });
            let (alert, resident) = *same.unwrap_or(&instances[0]);
            Some(Due {
                key,
                alert,
                resident,
                reminder: same.is_some() && notice.is_some_and(|notice| !notice.once),
                previous: notice.map(|notice| notice.sent),
            })
        })
        .collect()
}

/// One round of the notices to residents. `alerts`: the firing alerts for residents; `seen`:
/// whether Prometheus could say which alerts are over (not: the missing ones keep their state).
pub async fn process(ctx: &BotContext, alerts: &[Alert], seen: bool) {
    let Some(residents) = &ctx.residents else {
        static TOLD: AtomicBool = AtomicBool::new(false);
        if !alerts.is_empty() && !TOLD.swap(true, Ordering::Relaxed) {
            warn!(
                alerts = alerts.len(),
                "Alerts for residents are dropped: no [residents] section"
            );
        }
        return;
    };
    let now = ctx.clock.now();
    let reminder = residents.config.reminder();
    let firing: HashSet<&str> = alerts.iter().map(|a| a.issue.code.as_str()).collect();
    let kept = ctx
        .state
        .change(|state| follow(state, &firing, seen, reminder, now))
        .await;
    if let Err(not_saved) = kept {
        warn!("Failed to save the resident notices: {}", not_saved.error);
    }

    let to_edit: Vec<(String, ResidentNotice)> = ctx.state.read(|state| {
        state
            .resident_notices
            .iter()
            .filter(|(_, notice)| !notice.once && notice.resolved != notice.shown_resolved)
            .map(|(key, notice)| (key.clone(), notice.clone()))
            .collect()
    });
    for (key, notice) in to_edit {
        edit(ctx, &key, &notice).await;
    }

    let due = ctx.state.read(|state| due(state, alerts, reminder, now));
    if due.is_empty() {
        if seen {
            tell_held(ctx, residents, &[]).await;
            // nothing waits any more: an hour not yet told of starts anew
            directory_unreadable(ctx, |unreadable| unreadable.filter(|u| u.told)).await;
        }
        return;
    }
    let snapshot = match residents.snapshot(now).await {
        Ok(snapshot) => {
            directory_unreadable(ctx, |_| None).await;
            snapshot
        }
        Err(reason) => {
            tell_unreadable(ctx, due.len(), &reason, now).await;
            return;
        }
    };
    let mut to_send = Vec::new();
    let mut nobody = HashSet::new();
    for item in due {
        match recipient(&snapshot.people, &item.resident.person) {
            Ok(user) => to_send.push((item, user)),
            Err(why) => {
                let what = format!("nobody: {}", item.key);
                if residents.news(what.clone()) {
                    info!(person = %item.resident.person, alert = %item.resident.name, "No notice: {why}");
                }
                nobody.insert(what);
            }
        }
    }
    residents.keep_logged(|what| !what.starts_with("nobody: ") || nobody.contains(what));

    // the mass guard: what is over this hour's count waits for a later poll
    let sent = ctx.state.read(|state| state.resident_sent.len());
    let free = (residents.config.max_new_per_hour as usize).saturating_sub(sent);
    let held = to_send.split_off(free.min(to_send.len()));
    tell_held(ctx, residents, &held).await;

    let chats = Chats::new(ctx.client.clone(), ctx.bot.privacy(), NoBook).finding_direct_chats();
    for (item, user) in &to_send {
        send(ctx, residents, &chats, item, user, now).await;
    }
}

/// What the state keeps about an unreadable directory, changed by `f` (written if it differs).
async fn directory_unreadable(
    ctx: &BotContext,
    f: impl FnOnce(Option<Unreadable>) -> Option<Unreadable>,
) {
    let before = ctx
        .state
        .read(|state| state.resident_directory_unreadable.clone());
    let after = f(before.clone());
    if after == before {
        return;
    }
    let kept = ctx
        .state
        .change(|state| state.resident_directory_unreadable = after)
        .await;
    if let Err(not_saved) = kept {
        warn!("Failed to save the resident notices: {}", not_saved.error);
    }
}

/// `waiting` notices could not be sent at `now` because the directory is not readable
/// (`reason`): one line in the alert room once that lasts longer than [`UNREADABLE_FOR`], and
/// no other until it was readable again.
async fn tell_unreadable(ctx: &BotContext, waiting: usize, reason: &str, now: DateTime<Utc>) {
    let unreadable = ctx
        .state
        .read(|state| state.resident_directory_unreadable.clone())
        .unwrap_or(Unreadable {
            since: now,
            told: false,
        });
    let tell = !unreadable.told && now - unreadable.since > UNREADABLE_FOR;
    if tell {
        let notices = match waiting {
            1 => "1 resident notice waits".to_owned(),
            n => format!("{n} resident notices wait"),
        };
        let text = Text::new()
            .markup("⏳ ")
            .bold(notices)
            .push(format!(": the house directory is not readable ({reason})"));
        let key = SendKey::fresh();
        let line = format::message(text);
        if let Err(error) = alerts::post_to_room(ctx, &ctx.alert_room_id, &line, &key).await {
            warn!("Failed to tell the alert room about the directory: {error:#}");
            return;
        }
    }
    let told = unreadable.told || tell;
    directory_unreadable(ctx, |_| Some(Unreadable { told, ..unreadable })).await;
}

/// One line in the alert room when the guard holds notices back, once until it holds none.
async fn tell_held(ctx: &BotContext, residents: &Residents, held: &[(Due<'_>, OwnedUserId)]) {
    let told = ctx.state.read(|state| state.resident_held_told);
    // told already, or nothing to tell and nothing told
    if told != held.is_empty() {
        return;
    }
    if !held.is_empty() {
        let mut names: Vec<&str> = held
            .iter()
            .map(|(item, _)| item.resident.name.as_str())
            .collect();
        names.sort_unstable();
        names.dedup();
        let notices = match held.len() {
            1 => "1 resident notice".to_owned(),
            n => format!("{n} resident notices"),
        };
        let text = Text::new()
            .markup("✋ ")
            .bold(format!("{notices} held back"))
            .push(format!(
                ": more than {} in an hour, check the service ({})",
                residents.config.max_new_per_hour,
                names.join(", ")
            ));
        warn!(held = held.len(), "Resident notices held back by the guard");
        let key = SendKey::fresh();
        let line = format::message(text);
        if let Err(error) = alerts::post_to_room(ctx, &ctx.alert_room_id, &line, &key).await {
            warn!("Failed to tell the alert room about held notices: {error:#}");
            return;
        }
    }
    let kept = ctx
        .state
        .change(|state| state.resident_held_told = !held.is_empty())
        .await;
    if let Err(not_saved) = kept {
        warn!("Failed to save the resident notices: {}", not_saved.error);
    }
}

/// The message `due` into `user`'s private chat, and kept. Not sent (the server cannot say
/// whether their chat is private, or is away): it stays due for the next poll.
async fn send(
    ctx: &BotContext,
    residents: &Residents,
    chats: &Chats<NoBook>,
    due: &Due<'_>,
    user: &UserId,
    now: DateTime<Utc>,
) {
    let (person, name) = (&due.resident.person, &due.resident.name);
    let room = match chats.open(user).await {
        Ok(
            Opened::Existing(room)
            | Opened::Reinvited(room)
            | Opened::Waiting(room)
            | Opened::Created(room),
        ) => room,
        Ok(Opened::Unsure) => {
            info!(%person, alert = %name, "Notice waits: the server cannot say whether the chat is private");
            return;
        }
        Err(error) => {
            warn!(%person, alert = %name, "No private chat for a notice: {error:#}");
            return;
        }
    };
    // the same send after a stop before it was kept: named by the message before it, else by
    // when the alert began (never the same for two messages)
    let key = match (due.previous, due.alert.detail.since) {
        (Some(sent), _) => Some(format!("{}:after:{}", due.key, sent.timestamp_millis())),
        (None, Some(since)) => Some(format!("{}:since:{}", due.key, since.timestamp_millis())),
        (None, None) => None,
    };
    let key = match key {
        Some(id) => SendKey::new("health:resident", Occurrence::id(id)),
        None => SendKey::fresh(),
    };
    // the rule's own link, else the one configured for its group
    let group = due.alert.detail.group.as_deref();
    let link = due.resident.link.as_deref();
    let link = link.or_else(|| residents.config.link_for(group));
    let text = notice_text(&due.resident.text, link, due.reminder, false);
    let event = match send::post(&room, &format::message(text), &key).await {
        Ok(event) => event,
        Err(error) => {
            warn!(%person, alert = %name, "Notice not sent: {error:#}");
            return;
        }
    };
    info!(%person, alert = %name, reminder = due.reminder, "Resident notified");
    let notice = ResidentNotice {
        code: due.alert.issue.code.clone(),
        sent: now,
        room: room.room_id().to_owned(),
        event,
        text: due.resident.text.clone(),
        link: link.map(str::to_owned),
        reminder: due.reminder,
        once: due.alert.detail.event,
        settle_secs: due.alert.detail.settle_secs,
        gone: None,
        resolved: false,
        shown_resolved: false,
    };
    let kept = ctx
        .state
        .change(|state| {
            state.resident_notices.insert(due.key.clone(), notice);
            state.resident_sent.push(now);
        })
        .await;
    if let Err(not_saved) = kept {
        warn!("Failed to save the resident notices: {}", not_saved.error);
    }
}

/// `notice`'s message edited to what it is now (resolved, or active again), notifying nobody.
/// A failed edit is tried again at the next poll; in a chat the bot has left there is none.
async fn edit(ctx: &BotContext, key: &str, notice: &ResidentNotice) {
    let room = ctx
        .client
        .get_room(&notice.room)
        .filter(|room| room.state() == RoomState::Joined);
    match room {
        Some(room) => {
            let text = notice_text(
                &notice.text,
                notice.link.as_deref(),
                notice.reminder,
                notice.resolved,
            );
            let message = format::message(text).edit(&notice.event, Notify::Nobody);
            if let Err(error) = send::post(&room, &message, &SendKey::fresh()).await {
                warn!(event_id = %notice.event, "Resident notice not edited: {error:#}");
                return;
            }
            info!(event_id = %notice.event, resolved = notice.resolved, "Resident notice edited");
        }
        None => info!(event_id = %notice.event, "Resident notice not edited: the chat is gone"),
    }
    let kept = ctx
        .state
        .change(|state| {
            if let Some(kept) = state
                .resident_notices
                .get_mut(key)
                .filter(|kept| kept.event == notice.event)
            {
                kept.shown_resolved = notice.resolved;
            }
        })
        .await;
    if let Err(not_saved) = kept {
        warn!("Failed to save the resident notices: {}", not_saved.error);
    }
}
