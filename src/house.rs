//! Alerts for the whole house (`audience="house"`, `[house]`): one message per incident in the
//! house room, acknowledged by anyone there with ✋.
//!
//! * Its own loop ([`run`]), every `poll_secs`, independent of the admin round and its SSH
//!   snapshot: it reads Prometheus' alerts itself ([`prometheus::firing`], which keeps no state)
//!   and has its own hold after a restart of Prometheus ([`prometheus::RESTART_HOLD_SECS`]):
//!   meanwhile, and while Prometheus cannot be read or evaluates no rules, an alert that is
//!   missing is not taken as gone.
//! * An incident: an alert without `parent`, and the alerts naming it as their `parent` whose
//!   other labels (all but `alertname` and `severity`) are the same: its later stages (rules of
//!   their own, with a long `for:`; this bot has no escalation clock). A stage alert whose parent
//!   neither fires nor has an open incident is an incident of its own.
//! * Its message ([`Incident`], a live message of its own outbox `house-outbox.json`): the
//!   kind's icon, subject and text (`resident_de`, `resident_en`), since when, its stage, who
//!   acknowledged it until when; edited to "✅ resolved after …" once none of its alerts fired
//!   for its `settle` (not `kind: event`: posted once, never edited to resolved). A new stage,
//!   a reminder, an acknowledgement, an expired one and the resolution go into its thread.
//! * Policy by severity (`[house]`): a critical incident's post, stages and reminders say
//!   @room; reminders while nobody acknowledged it (critical every hour, warning every 12 h);
//!   a ✋ (any member, on its message or a message of the bot's in its thread, read from the
//!   server each round) holds for 2 h (critical) or 12 h (warning), cannot be extended while it
//!   holds, and is void with the next stage. It ran out while the incident fires: a reminder
//!   naming the person.
//! * At most `max_new_warnings_per_hour` new warning incidents an hour (the rest wait for a
//!   later round); critical ones always.
//! * A critical incident is also one line in the admin room, edited once it is resolved.
//! * Blind (Prometheus not readable, or not evaluating, for 2 h): one notice in the house room,
//!   edited once it is back.
//! * The dead-man switch (`deadman_url_env`): a GET every minute while this loop reads
//!   Prometheus with a fresh Watchdog, Matrix syncs, the house messages go out and no blocking
//!   alert fires ([`decide`]).
//!
//! What it keeps is in the state file (`house`); the admins' 🔕 and `!health quiet` do not
//! touch it.

use std::{
    collections::HashSet,
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use chrono::{DateTime, Utc};
use mxbot_common::{
    clock::Zone,
    format::{literal, Message, Text},
    live::{self, Live, Purpose, Shown, View},
    matrix_sdk::{
        reqwest,
        ruma::{EventId, OwnedEventId, OwnedRoomId, RoomId},
        Client, RoomState,
    },
    outbox::{json::JsonStore, Outbox, Policy, Row, State as RowState},
    persist::JsonFile,
    reaction::{self, Buttons},
    supervise::Alive,
};
use tracing::{debug, info, warn};

use crate::{
    config::{Config, HouseConfig},
    context::Clock,
    format,
    prometheus::{self, Alert},
    state::{
        BlindNotice, HouseAck, HouseMirror, HouseNote, HouseState, Incident, NoteKind, Stage,
        State, RESOLVE_GRACE_MINUTES,
    },
};

/// The reaction that acknowledges an incident, and the bot's button for it.
pub const HAND: &str = "✋";
/// The house messages' outbox in the store, and its queue in the status file.
pub const OUTBOX_FILE: &str = "house-outbox.json";
const OUTBOX_QUEUE: &str = "house alerts";
/// Blind this long: the house room is told.
pub const BLIND_AFTER: chrono::Duration = chrono::Duration::hours(2);
/// How long a resolved incident (and an ended blind notice) is kept: its edits are out by then.
const KEEP_RESOLVED: chrono::Duration = chrono::Duration::days(7);
/// The window of `max_new_warnings_per_hour`.
const WARNING_WINDOW: chrono::Duration = chrono::Duration::hours(1);
/// The newest notes in an incident's thread that ask for someone (a stage, a reminder) whose ✋
/// count, besides its message (and the message of the ✋ that holds it).
const THREAD_READ: usize = 5;
/// The notes kept per incident (older ones are out long since).
const NOTES_KEPT: usize = 20;
/// How long one read of a message's reactions may take.
const TAPS_TIMEOUT: Duration = Duration::from_secs(20);
/// The dead-man switch: how often, and how long its GET may take.
const PING_EVERY: chrono::Duration = chrono::Duration::seconds(60);
const PING_TIMEOUT: Duration = Duration::from_secs(10);
/// A Matrix sync older than this holds the ping.
pub const SYNC_FRESH: Duration = Duration::from_secs(120);
/// A house message waiting longer than this holds the ping, and so does one that failed within
/// [`OUTBOX_FAILED_WINDOW`].
const OUTBOX_STUCK_SECS: u64 = 5 * 60;
const OUTBOX_FAILED_WINDOW_SECS: u64 = 3600;

// ── The loop ─────────────────────────────────────────────────────────────────

/// The house alerts as `[house]` says (`None` without it): their messages through their own
/// outbox at `outbox` (rows a stop cut off go again), the admin room `admin_room` for the
/// critical ones' lines.
#[allow(clippy::too_many_arguments)]
pub async fn open(
    client: Client,
    state: JsonFile<State>,
    config: Arc<Config>,
    zone: Zone,
    clock: Clock,
    admin_room: OwnedRoomId,
    outbox: &Path,
    policy: Policy,
) -> anyhow::Result<Option<Arc<House>>> {
    let Some(house) = config.house.clone() else {
        return Ok(None);
    };
    let room = mxbot_common::rooms::parse_room_id("[house] room_id", &house.room_id)?;
    let source = HouseMessages {
        state: state.clone(),
        zone,
        clock: clock.clone(),
        room: room.clone(),
        admin_room: admin_room.clone(),
    };
    let outbox = Outbox::new(OUTBOX_QUEUE, JsonStore::open(outbox)?).with_policy(policy);
    outbox.reconcile().await?;
    let live = Live::new(client.clone(), source, outbox);
    for incident in state.read(|s| s.house.incidents.clone()) {
        if let (Some(event), Some(buttons)) = (&incident.event_id, incident.buttons) {
            live.know_buttons(&room, event, buttons);
        }
    }
    let deadman = Deadman::from_env(&house);
    // a Watchdog the admin round saw before: its absence counts from the start
    let watchdog_seen = state.read(|s| s.watchdog_seen.is_some());
    Ok(Some(Arc::new(House {
        config,
        house,
        state,
        clock,
        client,
        room,
        admin_room,
        live,
        deadman,
        memory: Mutex::new(Memory {
            watchdog_seen,
            started: false,
            ..Memory::default()
        }),
    })))
}

/// The house loop: a round every `poll_secs` for the rest of the bot's life. A hung round
/// makes the bot unhealthy (`within` of [`mxbot_common::supervise::supervise_ticking`]).
pub async fn run(house: Arc<House>, alive: Alive) {
    let every = Duration::from_secs(house.house.poll_secs);
    info!(room_id = %house.room, "House alerts started");
    alive.expect_every(every);
    loop {
        alive.tick();
        match house.round(house.clock.now()).await {
            Outcome::Ok => alive.ok(),
            Outcome::Unavailable(why) => alive.unavailable(why),
            Outcome::Failed(why) => alive.failed(why),
        }
        tokio::time::sleep(every).await;
    }
}

/// How long the loop may go without a round before the bot counts as unhealthy.
pub fn within(config: &HouseConfig) -> Duration {
    Duration::from_secs(3 * config.poll_secs + 600)
}

/// How a round went, for the status file.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    Ok,
    /// Prometheus could not be read.
    Unavailable(String),
    Failed(String),
}

/// The house alerts (see the module docs).
pub struct House {
    config: Arc<Config>,
    house: HouseConfig,
    state: JsonFile<State>,
    clock: Clock,
    client: Client,
    room: OwnedRoomId,
    admin_room: OwnedRoomId,
    live: Live<HouseMessages>,
    deadman: Option<Deadman>,
    memory: Mutex<Memory>,
}

/// What the loop keeps in memory only.
#[derive(Default)]
struct Memory {
    /// A fresh Watchdog was seen: from then on its absence means "not evaluating".
    watchdog_seen: bool,
    /// The first round is over (it posts what a stop kept from going out).
    started: bool,
    /// Prometheus could not be read in the last round (logged once).
    read_failing: bool,
    /// The warnings the guard holds back (logged once each).
    held: HashSet<String>,
    /// When the dead-man switch was last looked at, what it decided (logged when it changes)
    /// and whether its GET failed (logged once).
    ping_at: Option<DateTime<Utc>>,
    ping_verdict: Option<Result<(), String>>,
    ping_failing: bool,
}

/// What a round read from Prometheus.
pub(crate) struct Read {
    /// Its firing alerts, the Watchdog taken out; why it could not be read.
    alerts: Result<Vec<Alert>, String>,
    /// Its Watchdog is fresh.
    fresh: bool,
    /// It evaluates its rules (a fresh Watchdog, or none ever seen).
    evaluating: bool,
    /// An alert that is missing is gone (read, evaluating, not just restarted).
    trusted: bool,
}

impl House {
    pub fn live(&self) -> &Live<HouseMessages> {
        &self.live
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Memory> {
        self.memory.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// One round at `now`: read, follow the incidents, learn the acknowledgements, remind,
    /// and the dead-man switch.
    pub(crate) async fn round(&self, now: DateTime<Utc>) -> Outcome {
        let mut problems = Vec::new();
        let read = self.read(now).await;
        let first = !std::mem::replace(&mut self.lock().started, true);
        if first {
            self.post_what_waited().await;
        }
        let blind = read.alerts.is_err() || !read.evaluating;
        let changes = self
            .change(&mut problems, |house| blind_notice(house, blind, now))
            .await;
        self.act(changes).await;
        if let Ok(alerts) = &read.alerts {
            let house_alerts: Vec<&Alert> = alerts.iter().filter(|a| a.house.is_some()).collect();
            let config = &self.house;
            let (changes, held) = self
                .change(&mut problems, |house| {
                    follow(house, &house_alerts, read.trusted, config, now)
                })
                .await;
            self.log_held(held);
            self.act(changes).await;
        }
        // also while Prometheus is away: what fired last still fires as far as anyone knows
        self.acknowledgements(&mut problems, now).await;
        let config = &self.house;
        let changes = self
            .change(&mut problems, |house| remind(house, config, now))
            .await;
        self.act(changes).await;
        self.ping(&read, now).await;
        match (&read.alerts, problems.is_empty()) {
            (_, false) => Outcome::Failed(problems.join("; ")),
            (Err(why), true) => Outcome::Unavailable(format!("Prometheus not read: {why}")),
            (Ok(_), true) => Outcome::Ok,
        }
    }

    /// `f` on the house's state, saved; a save that failed is a problem of the round (the
    /// change stays in memory and goes with the next save).
    async fn change<R>(
        &self,
        problems: &mut Vec<String>,
        f: impl FnOnce(&mut HouseState) -> R,
    ) -> R {
        match self.state.change(|state| f(&mut state.house)).await {
            Ok(value) => value,
            Err(not_saved) => {
                warn!("House alerts: state not saved: {:#}", not_saved.error);
                problems.push("state not saved".to_owned());
                not_saved.value
            }
        }
    }

    /// Prometheus' firing alerts, and how far they can be trusted at `now`.
    async fn read(&self, now: DateTime<Utc>) -> Read {
        let prom = self
            .config
            .prometheus
            .as_ref()
            .expect("[house] is validated to come with [prometheus]");
        let timeout = Duration::from_secs(prom.timeout_secs);
        match prometheus::firing(&prom.url, timeout, None).await {
            Ok(mut alerts) => {
                let (watchdog, started) = prometheus::take_watchdog(&mut alerts, now);
                let fresh = watchdog == prometheus::Watchdog::Fresh;
                let mut memory = self.lock();
                if std::mem::take(&mut memory.read_failing) {
                    info!("House alerts: Prometheus is read again");
                }
                memory.watchdog_seen |= fresh;
                let evaluating = fresh || !memory.watchdog_seen;
                // just (re)started: an alert with a `for:` is pending again for a while
                let restarted = started.filter(|_| fresh).is_some_and(|started| {
                    (now - started).num_seconds() < prometheus::RESTART_HOLD_SECS
                });
                if !evaluating {
                    debug!(?watchdog, "House alerts: Prometheus evaluates no rules");
                }
                Read {
                    alerts: Ok(alerts),
                    fresh,
                    evaluating,
                    trusted: evaluating && !restarted,
                }
            }
            Err(error) => {
                let why = mxbot_common::status::sanitize_reason(&format!("{error:#}"));
                if !std::mem::replace(&mut self.lock().read_failing, true) {
                    warn!("House alerts: Prometheus not read: {why}");
                }
                Read {
                    alerts: Err(why),
                    fresh: false,
                    evaluating: false,
                    trusted: false,
                }
            }
        }
    }

    fn log_held(&self, held: Vec<String>) {
        let mut memory = self.lock();
        for code in &held {
            if !memory.held.contains(code) {
                warn!(%code, "House alerts: a warning waits, more than {} new ones in an hour", self.house.max_new_warnings_per_hour);
            }
        }
        memory.held = held.into_iter().collect();
    }

    /// The room a live message of `id` is in.
    fn room_of(&self, id: &str) -> &RoomId {
        match parse_id(id) {
            Some(Id::Mirror(_)) => &self.admin_room,
            _ => &self.room,
        }
    }

    /// The live messages `changes` asks for: posted, edited, forgotten.
    async fn act(&self, changes: Vec<Change>) {
        for change in changes {
            match change {
                Change::Post(id) => {
                    if let Err(error) = self.live.show(&id, self.room_of(&id)).await {
                        warn!(%id, "House message not sent: {error:#}");
                    }
                }
                Change::Edit(id) => {
                    if let Err(error) = self.live.update(&id, self.room_of(&id)).await {
                        warn!(%id, "House message not edited: {error:#}");
                    }
                }
                Change::Forget(id, event) => self.live.forget(self.room_of(&id), &event),
            }
        }
    }

    /// After a start: what the state says is to be out and is not (a stop between the
    /// decision and its row in the outbox). A row still there is not queued twice.
    async fn post_what_waited(&self) {
        let changes = self.state.read(|state| {
            let mut changes = Vec::new();
            let house = &state.house;
            for incident in &house.incidents {
                if incident.event_id.is_none() && (incident.resolved.is_none() || incident.event) {
                    changes.push(Change::Post(incident.id.clone()));
                }
                if incident.resolved.is_some() {
                    continue;
                }
                for note in incident.notes.iter().filter(|n| n.event.is_none()) {
                    changes.push(Change::Post(note_id(&incident.id, note.n)));
                }
                if incident.mirror.as_ref().is_some_and(|m| m.event.is_none()) {
                    changes.push(Change::Post(mirror_id(&incident.id)));
                }
            }
            if let Some(notice) = &house.blind_notice {
                if notice.event.is_none() && notice.ended.is_none() {
                    changes.push(Change::Post(notice.id.clone()));
                }
            }
            changes
        });
        self.act(changes).await;
    }

    /// The ✋ on the open incidents' messages, read from the server: a new acknowledgement, or
    /// one taken back. An incident whose reactions could not be read is left as it is.
    async fn acknowledgements(&self, problems: &mut Vec<String>, now: DateTime<Utc>) {
        let open: Vec<Incident> = self.state.read(|state| {
            state
                .house
                .incidents
                .iter()
                .filter(|i| i.resolved.is_none() && !i.event && i.event_id.is_some())
                .cloned()
                .collect()
        });
        let Some(room) = self
            .client
            .get_room(&self.room)
            .filter(|room| room.state() == RoomState::Joined)
        else {
            return;
        };
        for incident in open {
            let Ok(taps) = self.taps(&room, &incident).await else {
                continue;
            };
            let hold = self.house.acknowledged_for(incident.critical);
            let learned = learn(&incident, &taps, hold, now);
            let learned = match learned {
                Learned::Nothing => continue,
                Learned::Acked(mut ack) => {
                    let names = mxbot_common::format::fetch_names(&room, &[ack.by.as_str()]).await;
                    ack.name = names
                        .get(ack.by.as_str())
                        .cloned()
                        .unwrap_or_else(|| ack.by.localpart().to_owned());
                    Learned::Acked(ack)
                }
                taken_back => taken_back,
            };
            let changes = self
                .change(problems, |house| {
                    apply_learned(house, &incident.id, &incident.ack_floor, learned)
                })
                .await;
            self.act(changes).await;
        }
    }

    /// The ✋ (by anyone but the bot) on `incident`'s message and its newest notes.
    async fn taps(
        &self,
        room: &mxbot_common::matrix_sdk::Room,
        incident: &Incident,
    ) -> Result<Vec<Hand>, ()> {
        // its message, the newest notes that ask for someone (not the bot's notices), and the
        // message whose ✋ holds it now (it may be older)
        let mut events: Vec<&OwnedEventId> = incident.event_id.iter().collect();
        let asking: Vec<&OwnedEventId> = incident
            .notes
            .iter()
            .filter(|n| {
                matches!(
                    n.what,
                    NoteKind::Stage { .. } | NoteKind::Reminder { .. } | NoteKind::Expired { .. }
                )
            })
            .filter_map(|n| n.event.as_ref())
            .collect();
        events.extend(asking.iter().rev().take(THREAD_READ));
        if let Some(ack) = &incident.ack {
            if !events.contains(&&ack.on) {
                events.push(&ack.on);
            }
        }
        let mut hands = Vec::new();
        for event in events {
            let collected =
                match tokio::time::timeout(TAPS_TIMEOUT, reaction::collect(room, event)).await {
                    Ok(Ok(collected)) => collected,
                    Ok(Err(error)) => {
                        debug!(event_id = %event, "House alerts: reactions not read: {error}");
                        return Err(());
                    }
                    Err(_) => {
                        debug!(event_id = %event, "House alerts: reactions not read in time");
                        return Err(());
                    }
                };
            hands.extend(
                collected
                    .taps
                    .iter()
                    .filter(|tap| Some(&tap.sender) != collected.own.as_ref())
                    .filter(|tap| is_hand(&tap.key))
                    .filter_map(|tap| {
                        Some(Hand {
                            by: tap.sender.clone(),
                            event: tap.event.clone(),
                            on: event.clone(),
                            at: DateTime::from_timestamp_millis(i64::from(tap.at.0))?,
                        })
                    }),
            );
        }
        Ok(hands)
    }

    /// The dead-man switch, at most every [`PING_EVERY`]: pinged when [`decide`] says so; what
    /// it decided is logged when it changes.
    async fn ping(&self, read: &Read, now: DateTime<Utc>) {
        let Some(deadman) = &self.deadman else {
            return;
        };
        {
            let mut memory = self.lock();
            if memory.ping_at.is_some_and(|at| now - at < PING_EVERY) {
                return;
            }
            memory.ping_at = Some(now);
        }
        let outbox = match self.live.outbox().rows().await {
            Ok(rows) => outbox_blocks(&rows, &self.room, SystemTime::now()),
            Err(_) => Some("the house outbox cannot be read".to_owned()),
        };
        let firing: Vec<String> = match &read.alerts {
            Ok(alerts) => alerts.iter().map(alert_name).collect(),
            Err(_) => Vec::new(),
        };
        let verdict = decide(&Conditions {
            read: read.alerts.is_ok(),
            watchdog_fresh: read.fresh,
            last_sync: mxbot_common::status::matrix().0,
            now: SystemTime::now(),
            outbox,
            firing: &firing,
            block: &self.house.deadman_block_alerts,
        });
        {
            let mut memory = self.lock();
            if memory.ping_verdict.as_ref() != Some(&verdict) {
                match &verdict {
                    Ok(()) => info!("Dead-man switch: pinged every minute"),
                    Err(why) => warn!("Dead-man switch: no ping while {why}"),
                }
                memory.ping_verdict = Some(verdict.clone());
            }
        }
        if verdict.is_err() {
            return;
        }
        let pinged = deadman.ping().await;
        let mut memory = self.lock();
        match pinged {
            Ok(()) => {
                if std::mem::take(&mut memory.ping_failing) {
                    info!("Dead-man switch: answers again");
                }
            }
            Err(why) => {
                if !std::mem::replace(&mut memory.ping_failing, true) {
                    warn!("Dead-man switch: the ping failed: {why}");
                }
            }
        }
    }
}

/// An alert's `alertname`.
fn alert_name(alert: &Alert) -> String {
    alert
        .issue
        .code
        .strip_prefix("prometheus:")
        .and_then(|rest| rest.split(':').next())
        .unwrap_or_default()
        .to_owned()
}

// ── The incidents ────────────────────────────────────────────────────────────

/// A live message a decision asks for.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Change {
    /// Shown: posted if it is not out yet.
    Post(String),
    /// Edited to what it shows now.
    Edit(String),
    /// Let go (its incident is dropped).
    Forget(String, OwnedEventId),
}

fn note_id(incident: &str, n: u32) -> String {
    format!("{incident}/note:{n}")
}

fn mirror_id(incident: &str) -> String {
    format!("{incident}/mirror")
}

/// A live message's name, read.
#[derive(Debug, PartialEq)]
enum Id<'a> {
    Root(&'a str),
    Note(&'a str, u32),
    Mirror(&'a str),
    Blind(&'a str),
}

fn parse_id(id: &str) -> Option<Id<'_>> {
    if id.starts_with("house-blind:") {
        return Some(Id::Blind(id));
    }
    if !id.starts_with("house:") {
        return None;
    }
    match id.split_once('/') {
        None => Some(Id::Root(id)),
        Some((root, "mirror")) => Some(Id::Mirror(root)),
        Some((root, rest)) => {
            let n = rest.strip_prefix("note:")?.parse().ok()?;
            Some(Id::Note(root, n))
        }
    }
}

impl Incident {
    /// The stage it is at: the newest one that fires, else the newest.
    pub(crate) fn current_stage(&self) -> usize {
        self.stages
            .iter()
            .rposition(|s| s.firing)
            .unwrap_or(self.stages.len().saturating_sub(1))
    }

    fn firing(&self) -> bool {
        self.stages.iter().any(|s| s.firing)
    }

    /// A note `what` in its thread; its live message's name.
    fn note(&mut self, what: NoteKind) -> String {
        let n = self.next_note;
        self.next_note += 1;
        self.notes.push(HouseNote {
            n,
            what,
            event: None,
        });
        if self.notes.len() > NOTES_KEPT {
            self.notes.remove(0);
        }
        note_id(&self.id, n)
    }

    /// Its line in the admin room: posted once it is critical, edited after.
    fn mirror_change(&mut self, changes: &mut Vec<Change>) {
        match &self.mirror {
            None if self.critical => {
                self.mirror = Some(HouseMirror { event: None });
                changes.push(Change::Post(mirror_id(&self.id)));
            }
            Some(mirror) if mirror.event.is_some() => {
                changes.push(Change::Edit(mirror_id(&self.id)));
            }
            _ => {}
        }
    }

    /// Its message, edited (once it is out; a post on its way shows the newest state).
    fn edit(&self, changes: &mut Vec<Change>) {
        if self.event_id.is_some() {
            changes.push(Change::Edit(self.id.clone()));
        }
    }

    fn settle(&self) -> chrono::Duration {
        let secs = self
            .stages
            .iter()
            .filter_map(|s| s.settle_secs)
            .max()
            .unwrap_or(RESOLVE_GRACE_MINUTES * 60);
        chrono::Duration::seconds(secs.max(0))
    }
}

/// An alert as a stage of an incident.
fn stage_of(alert: &Alert) -> Stage {
    let house = alert.house.as_ref().expect("a house alert");
    Stage {
        code: alert.issue.code.clone(),
        critical: house.critical,
        subject: alert
            .detail
            .subject
            .clone()
            .unwrap_or_else(|| alert.detail.summary.clone()),
        summary: alert.detail.summary.clone(),
        text: house.text.clone(),
        link: house.link.clone(),
        settle_secs: alert.detail.settle_secs,
        firing: true,
    }
}

/// The incidents brought up to date with the house `alerts` firing now (`trusted`: one that is
/// missing is gone): new ones opened (warnings as the guard lets them), later stages joined,
/// the resolved ones closed, old ones let go. The live messages to show, and the codes of the
/// warnings that wait for the guard.
pub(crate) fn follow(
    house: &mut HouseState,
    alerts: &[&Alert],
    trusted: bool,
    config: &HouseConfig,
    now: DateTime<Utc>,
) -> (Vec<Change>, Vec<String>) {
    let mut changes = Vec::new();
    let firing: HashSet<&str> = alerts.iter().map(|a| a.issue.code.as_str()).collect();
    let mut claimed: HashSet<String> = HashSet::new();
    for incident in house.incidents.iter_mut().filter(|i| i.resolved.is_none()) {
        for stage in &mut incident.stages {
            // not trusted (just restarted, not evaluating): a missing alert is not gone either
            stage.firing = firing.contains(stage.code.as_str()) || (!trusted && stage.firing);
            if stage.firing {
                claimed.insert(stage.code.clone());
            }
        }
    }

    // a first stage before the stages naming it
    let mut ordered: Vec<&Alert> = alerts.to_vec();
    ordered.sort_by_key(|a| a.detail.parent.is_some());
    let mut joins: Vec<(String, &Alert)> = Vec::new();
    let mut fresh: Vec<Vec<&Alert>> = Vec::new();
    for alert in ordered {
        if claimed.contains(&alert.issue.code) {
            continue;
        }
        let house_alert = alert.house.as_ref().expect("a house alert");
        if let Some(parent) = &alert.detail.parent {
            let parent = house_alert.parent_code(parent);
            let open = house
                .incidents
                .iter()
                .find(|i| i.resolved.is_none() && i.stages[0].code == parent);
            if let Some(incident) = open {
                joins.push((incident.id.clone(), alert));
                continue;
            }
            if let Some(new) = fresh.iter_mut().find(|new| new[0].issue.code == parent) {
                new.push(alert);
                continue;
            }
        }
        fresh.push(vec![alert]);
    }

    for (id, alert) in joins {
        let Some(incident) = house.incidents.iter_mut().find(|i| i.id == id) else {
            continue;
        };
        let stage = stage_of(alert);
        let critical = stage.critical;
        info!(code = %stage.code, incident = %id, "House incident: next stage");
        incident.stages.push(stage);
        if incident.ack.take().is_some() {
            info!(incident = %id, "House incident: its ✋ is void with the next stage");
        }
        incident.ack_floor = now;
        incident.last_notified = now;
        incident.critical = critical || incident.critical;
        incident.was_critical |= incident.critical;
        incident.gone = None;
        let stage = incident.stages.len() - 1;
        let note = incident.note(NoteKind::Stage {
            stage,
            room: critical,
        });
        incident.edit(&mut changes);
        changes.push(Change::Post(note));
        incident.mirror_change(&mut changes);
    }

    house
        .warnings_opened
        .retain(|at| now - *at < WARNING_WINDOW);
    let mut held = Vec::new();
    for new in fresh {
        let critical = new
            .iter()
            .any(|a| a.house.as_ref().is_some_and(|h| h.critical));
        if !critical && house.warnings_opened.len() >= config.max_new_warnings_per_hour as usize {
            held.push(new[0].issue.code.clone());
            continue;
        }
        let root = new[0];
        let mut id = format!("house:{}", now.timestamp_millis());
        while house.incidents.iter().any(|i| i.id == id) {
            id.push('+');
        }
        info!(code = %root.issue.code, incident = %id, critical, "House incident opened");
        let mut incident = Incident {
            id: id.clone(),
            opened: now,
            since: root.detail.since.unwrap_or(now).min(now),
            kind: root.detail.kind.clone(),
            event: root.detail.event,
            stages: new.iter().map(|a| stage_of(a)).collect(),
            critical,
            was_critical: critical,
            event_id: None,
            buttons: None,
            notes: Vec::new(),
            next_note: 0,
            ack: None,
            ack_floor: now,
            last_notified: now,
            reminders: 0,
            mirror: None,
            gone: None,
            resolved: None,
        };
        changes.push(Change::Post(id));
        incident.mirror_change(&mut changes);
        if !critical {
            house.warnings_opened.push(now);
        }
        house.incidents.push(incident);
    }

    // severity, gone, resolved
    for incident in house.incidents.iter_mut().filter(|i| i.resolved.is_none()) {
        if incident.firing() {
            incident.gone = None;
            let before = (incident.critical, incident.current_stage());
            incident.critical = incident.stages.iter().any(|s| s.firing && s.critical);
            incident.was_critical |= incident.critical;
            if (incident.critical, incident.current_stage()) != before {
                incident.edit(&mut changes);
                incident.mirror_change(&mut changes);
            }
            continue;
        }
        if !trusted {
            continue;
        }
        let gone = *incident.gone.get_or_insert(now);
        if now - gone < incident.settle() {
            continue;
        }
        incident.resolved = Some(gone);
        info!(incident = %incident.id, "House incident resolved");
        if incident.event {
            continue;
        }
        incident.edit(&mut changes);
        if incident.was_critical || incident.reminders > 0 {
            let after_secs = (gone - incident.since).num_seconds().max(0);
            let note = incident.note(NoteKind::Resolved { after_secs });
            changes.push(Change::Post(note));
        }
        if incident.mirror.is_some() {
            changes.push(Change::Edit(mirror_id(&incident.id)));
        }
    }

    // long resolved: let go
    house.incidents.retain(|incident| {
        let keep = incident
            .resolved
            .is_none_or(|resolved| now - resolved < KEEP_RESOLVED);
        if !keep {
            let events = incident
                .event_id
                .iter()
                .map(|e| (incident.id.clone(), e.clone()))
                .chain(
                    incident
                        .notes
                        .iter()
                        .filter_map(|n| Some((note_id(&incident.id, n.n), n.event.clone()?))),
                )
                .chain(
                    incident
                        .mirror
                        .iter()
                        .filter_map(|m| Some((mirror_id(&incident.id), m.event.clone()?))),
                );
            changes.extend(events.map(|(id, event)| Change::Forget(id, event)));
        }
        keep
    });
    (changes, held)
}

/// The reminders due at `now`: an acknowledgement that ran out (the person named, if it still
/// fires), and an incident that fires with nobody's ✋ for its reminder time. Not for events.
pub(crate) fn remind(
    house: &mut HouseState,
    config: &HouseConfig,
    now: DateTime<Utc>,
) -> Vec<Change> {
    let mut changes = Vec::new();
    for incident in house
        .incidents
        .iter_mut()
        .filter(|i| i.resolved.is_none() && !i.event)
    {
        let firing = incident.firing();
        if let Some(ack) = incident.ack.clone().filter(|ack| !ack.holds(now)) {
            incident.ack = None;
            incident.ack_floor = ack.until;
            incident.edit(&mut changes);
            if firing {
                info!(incident = %incident.id, by = %ack.by, "House incident: the ✋ ran out, still active");
                let note = incident.note(NoteKind::Expired {
                    by: ack.by,
                    name: ack.name,
                    room: incident.critical,
                });
                incident.last_notified = now;
                incident.reminders += 1;
                changes.push(Change::Post(note));
            }
            continue;
        }
        if !firing || incident.ack.is_some() {
            continue;
        }
        if now - incident.last_notified >= config.reminder(incident.critical) {
            info!(incident = %incident.id, critical = incident.critical, "House incident: reminder");
            let note = incident.note(NoteKind::Reminder {
                room: incident.critical,
            });
            incident.last_notified = now;
            incident.reminders += 1;
            changes.push(Change::Post(note));
        }
    }
    changes
}

/// A ✋ on an incident's message or in its thread, as the server has it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Hand {
    pub by: mxbot_common::matrix_sdk::ruma::OwnedUserId,
    /// The reaction, and the message it is on.
    pub event: OwnedEventId,
    pub on: OwnedEventId,
    pub at: DateTime<Utc>,
}

/// Whether a reaction's key is ✋ (any skin tone).
fn is_hand(key: &str) -> bool {
    reaction::key(key).starts_with(HAND)
}

/// What the ✋ on an incident say.
#[derive(Debug, PartialEq)]
pub(crate) enum Learned {
    Nothing,
    /// Someone acknowledged it (their name still to fill in).
    Acked(HouseAck),
    /// The ✋ that acknowledged it was taken back.
    TakenBack(OwnedEventId),
}

/// What `hands` (all ✋ on the incident now) say about `incident` at `now`, a new ✋ holding
/// `hold`: while one holds, nothing new counts (it cannot be extended) unless it was taken back;
/// else the first one given since its floor that has not run out yet.
pub(crate) fn learn(
    incident: &Incident,
    hands: &[Hand],
    hold: chrono::Duration,
    now: DateTime<Utc>,
) -> Learned {
    if let Some(ack) = &incident.ack {
        if ack.holds(now) && !hands.iter().any(|h| h.event == ack.tap) {
            return Learned::TakenBack(ack.tap.clone());
        }
        return Learned::Nothing;
    }
    hands
        .iter()
        .filter(|h| h.at >= incident.ack_floor && h.at + hold > now)
        .min_by_key(|h| h.at)
        .map_or(Learned::Nothing, |h| {
            Learned::Acked(HouseAck {
                by: h.by.clone(),
                name: String::new(),
                tap: h.event.clone(),
                on: h.on.clone(),
                at: h.at,
                until: h.at + hold,
            })
        })
}

/// `learned` about the incident `id` kept, if the incident is still as it was read (`floor`:
/// its floor then; a new stage meanwhile makes it moot).
fn apply_learned(
    house: &mut HouseState,
    id: &str,
    floor: &DateTime<Utc>,
    learned: Learned,
) -> Vec<Change> {
    let mut changes = Vec::new();
    let Some(incident) = house
        .incidents
        .iter_mut()
        .find(|i| i.id == id && i.resolved.is_none() && &i.ack_floor == floor)
    else {
        return changes;
    };
    match learned {
        Learned::Nothing => {}
        Learned::Acked(ack) => {
            if incident.ack.is_some() {
                return changes;
            }
            info!(incident = %id, by = %ack.by, until = %ack.until, "House incident acknowledged");
            let note = incident.note(NoteKind::Acknowledged {
                name: ack.name.clone(),
                until: ack.until,
            });
            incident.ack = Some(ack);
            incident.edit(&mut changes);
            changes.push(Change::Post(note));
        }
        Learned::TakenBack(tap) => {
            if incident.ack.as_ref().is_some_and(|ack| ack.tap == tap) {
                info!(incident = %id, "House incident: the ✋ was taken back");
                incident.ack = None;
                incident.edit(&mut changes);
            }
        }
    }
    changes
}

/// The blind notice kept up to date: blind (Prometheus not read, or not evaluating) for
/// [`BLIND_AFTER`], one is posted; once it is back, edited. An ended one is let go after a day.
pub(crate) fn blind_notice(house: &mut HouseState, blind: bool, now: DateTime<Utc>) -> Vec<Change> {
    let mut changes = Vec::new();
    if blind {
        let since = *house.blind_since.get_or_insert(now);
        let told = house
            .blind_notice
            .as_ref()
            .is_some_and(|n| n.ended.is_none());
        if now - since >= BLIND_AFTER && !told {
            if let Some(old) = house.blind_notice.take() {
                if let Some(event) = old.event {
                    changes.push(Change::Forget(old.id, event));
                }
            }
            let id = format!("house-blind:{}", since.timestamp_millis());
            warn!("House alerts: the monitoring has been blind since {since}, the house is told");
            house.blind_notice = Some(BlindNotice {
                id: id.clone(),
                since,
                event: None,
                ended: None,
            });
            changes.push(Change::Post(id));
        }
        return changes;
    }
    house.blind_since = None;
    if let Some(notice) = &mut house.blind_notice {
        match notice.ended {
            None => {
                notice.ended = Some(now);
                info!("House alerts: the monitoring is back, the notice is edited");
                if notice.event.is_some() {
                    changes.push(Change::Edit(notice.id.clone()));
                }
            }
            Some(ended) if now - ended >= chrono::Duration::days(1) => {
                if let Some(event) = notice.event.clone() {
                    changes.push(Change::Forget(notice.id.clone(), event));
                }
                house.blind_notice = None;
            }
            Some(_) => {}
        }
    }
    changes
}

// ── The dead-man switch ──────────────────────────────────────────────────────

/// The external dead-man switch: its check URL from the environment.
struct Deadman {
    /// Never logged.
    url: String,
    http: reqwest::Client,
}

impl Deadman {
    /// The switch `deadman_url_env` names, if that variable holds an http(s) address.
    fn from_env(config: &HouseConfig) -> Option<Self> {
        let name = config.deadman_url_env.as_deref()?;
        let url = std::env::var(name).unwrap_or_default();
        let url = url.trim();
        if url.is_empty() {
            info!(variable = %name, "Dead-man switch: no URL in the environment, no ping");
            return None;
        }
        if !prometheus::is_plain_link(url) {
            warn!(variable = %name, "Dead-man switch: the variable holds no http(s) address, no ping");
            return None;
        }
        let http = match reqwest::Client::builder()
            .timeout(PING_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .user_agent("health-bot")
            .build()
        {
            Ok(http) => http,
            Err(error) => {
                warn!("Dead-man switch: no HTTP client ({error}), no ping");
                return None;
            }
        };
        info!(variable = %name, "Dead-man switch: on");
        Some(Self {
            url: url.to_owned(),
            http,
        })
    }

    /// One GET; why it failed (without the URL).
    async fn ping(&self) -> Result<(), String> {
        match self.http.get(&self.url).send().await {
            Ok(answer) if answer.status().is_success() => Ok(()),
            Ok(answer) => Err(format!("HTTP {}", answer.status().as_u16())),
            Err(error) => Err(match () {
                _ if error.is_timeout() => "no answer in time".to_owned(),
                _ if error.is_connect() => "no connection".to_owned(),
                _ => "the request failed".to_owned(),
            }),
        }
    }
}

/// What the dead-man switch's ping depends on.
pub(crate) struct Conditions<'a> {
    /// This loop's last read of Prometheus worked.
    pub read: bool,
    /// Its Watchdog was fresh.
    pub watchdog_fresh: bool,
    /// The last successful Matrix sync (mxbot-common's status, not the bot's health verdict).
    pub last_sync: Option<SystemTime>,
    pub now: SystemTime,
    /// Why the house messages hold it ([`outbox_blocks`]), if they do.
    pub outbox: Option<String>,
    /// The names of the alerts firing now.
    pub firing: &'a [String],
    /// `deadman_block_alerts`.
    pub block: &'a [String],
}

/// Whether the dead-man switch gets its ping: all of (a) Prometheus read with a fresh
/// Watchdog, (b) a Matrix sync within [`SYNC_FRESH`], (c) no house message stuck or failed,
/// (d) none of the blocking alerts fires. Else why not.
pub(crate) fn decide(c: &Conditions) -> Result<(), String> {
    if !c.read {
        return Err("Prometheus cannot be read".to_owned());
    }
    if !c.watchdog_fresh {
        return Err("Prometheus' Watchdog is not fresh".to_owned());
    }
    match c.last_sync {
        None => return Err("there was no Matrix sync yet".to_owned()),
        Some(at) => {
            let quiet = c.now.duration_since(at).unwrap_or_default();
            if quiet >= SYNC_FRESH {
                return Err(format!(
                    "there was no Matrix sync for {} s",
                    quiet.as_secs()
                ));
            }
        }
    }
    if let Some(why) = &c.outbox {
        return Err(why.clone());
    }
    if let Some(name) = c.firing.iter().find(|name| c.block.contains(name)) {
        return Err(format!("{name} fires"));
    }
    Ok(())
}

/// Why the house messages in `rows` (those into `room`) hold the dead-man switch at `now`: one
/// waits for more than five minutes, or one failed for good within the hour. (`Outbox::backlog`
/// counts only the waiting ones.)
pub(crate) fn outbox_blocks(rows: &[Row], room: &RoomId, now: SystemTime) -> Option<String> {
    let now = now.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs());
    let ours = || rows.iter().filter(|row| row.room == room);
    if ours()
        .any(|row| row.state.is_open() && now.saturating_sub(row.created_at) > OUTBOX_STUCK_SECS)
    {
        return Some("a house message has waited for more than 5 minutes".to_owned());
    }
    let failed = ours().any(|row| {
        row.state == RowState::Failed
            && row
                .done_at
                .is_some_and(|done| now.saturating_sub(done) < OUTBOX_FAILED_WINDOW_SECS)
    });
    failed.then(|| "a house message failed within the hour".to_owned())
}

// ── The messages ─────────────────────────────────────────────────────────────

/// The house messages as live messages, rendered from the state file when they go out.
pub struct HouseMessages {
    state: JsonFile<State>,
    zone: Zone,
    clock: Clock,
    room: OwnedRoomId,
    admin_room: OwnedRoomId,
}

impl HouseMessages {
    fn incident(&self, id: &str) -> Option<Incident> {
        self.state
            .read(|state| state.house.incidents.iter().find(|i| i.id == id).cloned())
    }

    async fn change(&self, f: impl FnOnce(&mut HouseState)) {
        if let Err(not_saved) = self.state.change(|state| f(&mut state.house)).await {
            warn!("House alerts: state not saved: {:#}", not_saved.error);
        }
    }
}

impl live::Source for HouseMessages {
    async fn shown(&self) -> Vec<Shown> {
        self.state.read(|state| {
            let house = &state.house;
            let mut shown = Vec::new();
            for incident in &house.incidents {
                if let Some(event) = &incident.event_id {
                    shown.push(Shown::new(incident.id.clone(), &self.room, event));
                }
                for note in &incident.notes {
                    if let Some(event) = &note.event {
                        shown.push(Shown::new(note_id(&incident.id, note.n), &self.room, event));
                    }
                }
                if let Some(event) = incident.mirror.as_ref().and_then(|m| m.event.as_ref()) {
                    shown.push(Shown::new(mirror_id(&incident.id), &self.admin_room, event));
                }
            }
            if let Some(notice) = &house.blind_notice {
                if let Some(event) = &notice.event {
                    shown.push(Shown::new(notice.id.clone(), &self.room, event));
                }
            }
            shown
        })
    }

    async fn render(&self, id: &str, room: &RoomId, purpose: Purpose) -> Option<View> {
        let now = self.clock.now();
        match parse_id(id)? {
            Id::Root(id) => {
                let incident = self.incident(id).filter(|_| room == self.room)?;
                // resolved before it went out: nothing to say any more
                if purpose == Purpose::Post && incident.resolved.is_some() && !incident.event {
                    return None;
                }
                let mut message = format::message(root_text(&incident, now, self.zone));
                if purpose == Purpose::Post && incident.critical {
                    message = message.mention_room();
                }
                let open = incident.resolved.is_none() && !incident.event;
                let buttons: &[&str] = if open { &[HAND] } else { &[] };
                Some(View::new(message).buttons(buttons))
            }
            Id::Note(of, n) => {
                if purpose != Purpose::Post || room != self.room {
                    return None;
                }
                let incident = self.incident(of)?;
                let root = incident.event_id.as_ref()?;
                let note = incident.notes.iter().find(|note| note.n == n)?;
                let message = note_message(&incident, &note.what, now, self.zone)?;
                Some(View::new(message.thread_fallback(root, root)))
            }
            Id::Mirror(of) => {
                let incident = self.incident(of).filter(|_| room == self.admin_room)?;
                if purpose == Purpose::Post && incident.resolved.is_some() {
                    return None;
                }
                Some(View::new(format::message(mirror_text(
                    &incident, now, self.zone,
                ))))
            }
            Id::Blind(id) => {
                let notice = self.state.read(|s| s.house.blind_notice.clone())?;
                if notice.id != id || room != self.room {
                    return None;
                }
                if purpose == Purpose::Post && notice.ended.is_some() {
                    return None;
                }
                Some(View::new(
                    format::message(blind_text(&notice, now, self.zone)).notice(),
                ))
            }
        }
    }

    async fn posted(&self, id: &str, _room: &RoomId, event: &EventId) {
        let Some(parsed) = parse_id(id) else {
            return;
        };
        let event = event.to_owned();
        self.change(|house| match parsed {
            Id::Root(id) => {
                if let Some(i) = house.incidents.iter_mut().find(|i| i.id == id) {
                    i.event_id = Some(event);
                }
            }
            Id::Note(of, n) => {
                let incident = house.incidents.iter_mut().find(|i| i.id == of);
                if let Some(note) = incident.and_then(|i| i.notes.iter_mut().find(|x| x.n == n)) {
                    note.event = Some(event);
                }
            }
            Id::Mirror(of) => {
                let incident = house.incidents.iter_mut().find(|i| i.id == of);
                if let Some(mirror) = incident.and_then(|i| i.mirror.as_mut()) {
                    mirror.event = Some(event);
                }
            }
            Id::Blind(id) => {
                if let Some(notice) = house.blind_notice.as_mut().filter(|n| n.id == id) {
                    notice.event = Some(event);
                }
            }
        })
        .await;
    }

    async fn buttons_placed(&self, id: &str, _room: &RoomId, _event: &EventId, buttons: &Buttons) {
        let Some(Id::Root(id)) = parse_id(id) else {
            return;
        };
        let buttons = buttons.clone();
        self.change(|house| {
            if let Some(i) = house.incidents.iter_mut().find(|i| i.id == id) {
                i.buttons = Some(buttons);
            }
        })
        .await;
    }
}

/// The icon of an incident's `kind`.
fn icon(kind: Option<&str>) -> &'static str {
    match kind {
        Some("outage") => "📡",
        Some("data") => "🛠",
        Some("event") => "⚡",
        _ => "⚠️",
    }
}

/// A time in `zone`: the time on `now`'s day, the date too on another.
fn clock_label(at: DateTime<Utc>, now: DateTime<Utc>, zone: Zone) -> String {
    let (at, now) = (zone.local(at), zone.local(now));
    match at.date() == now.date() {
        true => at.format("%H:%M").to_string(),
        false => at.format("%d.%m. %H:%M").to_string(),
    }
}

fn lasted(secs: i64) -> String {
    format::duration_human(secs.max(0) as u64)
}

/// What an incident's message shows at `now`.
pub(crate) fn root_text(incident: &Incident, now: DateTime<Utc>, zone: Zone) -> Text {
    let n = incident.current_stage();
    let stage = &incident.stages[n];
    if let Some(gone) = incident.resolved.filter(|_| !incident.event) {
        let after = lasted((gone - incident.since).num_seconds());
        return Text::new()
            .markup("✅ ")
            .bold(stage.subject.clone())
            .trusted_markup(format!(
                ": Entwarnung nach {after} · Resolved after {after}\n"
            ))
            .push(stage.text.clone());
    }
    let mut text = Text::new()
        .trusted_markup(format!("{} ", icon(incident.kind.as_deref())))
        .bold(stage.subject.clone());
    if n > 0 {
        let n = n + 1;
        text = text.trusted_markup(format!(" · Stufe {n} · Stage {n}"));
    }
    text = text.markup("\n").push(stage.text.clone());
    if !incident.event {
        let since = clock_label(incident.since, now, zone);
        text = text.trusted_markup(format!("\nSeit {since} · Since {since}"));
        text = match incident.ack.as_ref().filter(|ack| ack.holds(now)) {
            Some(ack) => {
                let until = clock_label(ack.until, now, zone);
                text.markup("\n✋ ").push(format!(
                    "{} kümmert sich bis {until} · is on it until {until}",
                    ack.name
                ))
            }
            None => text.markup("\n✋ = Ich kümmere mich · I'm on it"),
        };
    }
    if let Some(url) = &stage.link {
        text = text
            .markup("\n🔗 ")
            .trusted_markup(format!("[{}]({url})", literal(url)));
    }
    text
}

/// A note in an incident's thread (without its relation); `None` for one that cannot be said.
fn note_message(
    incident: &Incident,
    what: &NoteKind,
    now: DateTime<Utc>,
    zone: Zone,
) -> Option<Message> {
    let subject = incident.stages[incident.current_stage()].subject.clone();
    let message = match what {
        NoteKind::Stage { stage, room } => {
            let stage_n = *stage + 1;
            let of = incident.stages.get(*stage)?;
            let text = Text::new()
                .trusted_markup(format!("⏫ **Stufe {stage_n} · Stage {stage_n}** · "))
                .bold(of.subject.clone())
                .markup("\n")
                .push(of.text.clone());
            with_room(format::message(text), *room)
        }
        NoteKind::Reminder { room } => {
            let text = Text::new()
                .markup("🔁 **Erinnerung · Reminder** · ")
                .bold(subject)
                .markup(
                    "\nNoch aktiv, niemand hat ✋ gegeben · Still active, nobody has tapped ✋",
                );
            with_room(format::message(text), *room)
        }
        NoteKind::Expired { by, name, room } => {
            let text = Text::new()
                .markup("⌛ ")
                .mention(by, name.clone())
                .markup(" · ")
                .bold(subject)
                .markup("\nDein ✋ ist abgelaufen, es ist noch aktiv · Your ✋ has run out, it is still active");
            with_room(format::message(text), *room)
        }
        NoteKind::Acknowledged { name, until } => {
            let until = clock_label(*until, now, zone);
            let text = Text::new().markup("✋ ").push(format!(
                "{name} kümmert sich bis {until} · is on it until {until}"
            ));
            format::message(text).notice()
        }
        NoteKind::Resolved { after_secs } => {
            let after = lasted(*after_secs);
            let text = Text::new()
                .markup("✅ ")
                .bold(subject)
                .trusted_markup(format!(
                    ": Entwarnung nach {after} · Resolved after {after}"
                ));
            format::message(text)
        }
    };
    Some(message)
}

fn with_room(message: Message, room: bool) -> Message {
    match room {
        true => message.mention_room(),
        false => message,
    }
}

/// An incident's line in the admin room.
pub(crate) fn mirror_text(incident: &Incident, now: DateTime<Utc>, zone: Zone) -> Text {
    let n = incident.current_stage();
    let stage = &incident.stages[n];
    let head = match incident.resolved {
        Some(_) => "🏠 ✅ **House alert** · ",
        None => "🏠 🔴 **House alert** · ",
    };
    let text = Text::new()
        .markup(head)
        .trusted_markup(format!("{} ", icon(incident.kind.as_deref())))
        .bold(stage.subject.clone())
        .push(format!(": {}", stage.summary));
    let tail = match incident.resolved {
        Some(gone) => format!(
            " (resolved after {})",
            lasted((gone - incident.since).num_seconds())
        ),
        None => {
            let since = clock_label(incident.since, now, zone);
            match n {
                0 => format!(" (since {since})"),
                n => format!(" (stage {}, since {since})", n + 1),
            }
        }
    };
    text.push(tail)
}

/// The blind notice.
fn blind_text(notice: &BlindNotice, now: DateTime<Utc>, zone: Zone) -> Text {
    let since = clock_label(notice.since, now, zone);
    match notice.ended {
        None => Text::new()
            .markup("🛠 **Hausüberwachung gestört · House monitoring impaired**\n")
            .push(format!(
                "Seit {since} kann der Bot die Überwachung nicht lesen: Hausalarme kommen erst, wenn sie wieder da ist. \
                 · Since {since} the bot cannot read the monitoring: house alerts arrive only once it is back."
            )),
        Some(ended) => {
            let ended = clock_label(ended, now, zone);
            Text::new()
                .markup("✅ **Hausüberwachung wieder da · House monitoring back**\n")
                .push(format!(
                    "Gestört von {since} bis {ended} · Impaired from {since} to {ended}"
                ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn live_message_names_are_read_back() {
        assert_eq!(parse_id("house:17"), Some(Id::Root("house:17")));
        assert_eq!(parse_id("house:17+"), Some(Id::Root("house:17+")));
        assert_eq!(parse_id("house:17/note:3"), Some(Id::Note("house:17", 3)));
        assert_eq!(parse_id("house:17/mirror"), Some(Id::Mirror("house:17")));
        assert_eq!(parse_id("house-blind:9"), Some(Id::Blind("house-blind:9")));
        assert_eq!(parse_id("house:17/other"), None);
        assert_eq!(parse_id("alert:17"), None);
    }

    #[test]
    fn any_skin_tone_of_the_hand_counts() {
        assert!(is_hand("✋"));
        assert!(is_hand("✋\u{fe0f}"));
        assert!(is_hand("✋🏽"));
        assert!(!is_hand("🔕"));
        assert!(!is_hand("👍"));
    }
}
