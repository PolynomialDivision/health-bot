//! Alerts for the whole house: one message per incident in the house room, acknowledged with ✋
//! by anyone there, reminded, staged, mirrored to the admin room, resolved. Against the mock
//! homeserver, with a Prometheus that answers what the test sets and a clock the test moves.

use std::{sync::Arc, time::SystemTime};

use chrono::{DateTime, Duration, Utc};
use mxbot_common::{
    matrix_sdk::ruma::RoomId,
    outbox::{Policy, Row},
    persist::JsonFile,
};
use serde_json::{json, Value};

use crate::{
    alert_tests::{alert_bench, what, FakePrometheus, Issues, Taps, What, ADMIN},
    context::Clock,
    house::{self, decide, outbox_blocks, Conditions, House, Outcome},
    prometheus::alerts_from,
    providers::{Provider, ProviderSnapshot},
    scheduler::Polls,
    scheduler_tests::{utc, Bench, HOUSE as ADMIN_ROOM},
    state::State,
};

/// Tuesday 1 December 2026, 11:00 in Berlin.
const START: &str = "2026-12-01T10:00:00Z";
const HOUSE_ROOM: &str = "!house-alerts:example.org";
const ALICE: &str = "@alice:example.org";
const BOB: &str = "@bob:example.org";

const DE: &str = "Der Boiler antwortet nicht.";
const EN: &str = "The boiler does not answer.";
const LATER_DE: &str = "Der Boiler ist seit 2 Stunden aus.";
const LATER_EN: &str = "The boiler has been off for 2 hours.";

/// A firing house alert of the rule `name` about the device `device`.
fn alert(name: &str, severity: &str, device: &str) -> Value {
    json!({
        "state": "firing", "activeAt": "2026-12-01T09:50:00Z", "value": "1e+00",
        "labels": {"alertname": name, "severity": severity, "audience": "house",
                   "device": device},
        "annotations": {
            "summary": format!("{device} does not answer"), "subject": "Boiler",
            "kind": "outage", "resident_de": DE, "resident_en": EN, "settle": "5m",
        },
    })
}

/// A later stage of `parent`, about `device`.
fn stage(name: &str, severity: &str, parent: &str, device: &str) -> Value {
    let mut stage = alert(name, severity, device);
    stage["annotations"]["parent"] = json!(parent);
    stage["annotations"]["resident_de"] = json!(LATER_DE);
    stage["annotations"]["resident_en"] = json!(LATER_EN);
    stage["annotations"]["summary"] = json!(format!("{device} off for 2 hours"));
    stage
}

/// Prometheus' Watchdog, evaluating since `active_at` (the start of its evaluation).
fn watchdog(active_at: &str) -> Value {
    json!({
        "state": "firing", "activeAt": active_at, "value": "1e+00",
        "labels": {"alertname": "Watchdog", "severity": "info"},
        "annotations": {"summary": "Prometheus evaluates its rules"},
    })
}

/// The Watchdog of a Prometheus that has run for hours.
fn running() -> Value {
    watchdog("2026-12-01T06:00:00Z")
}

/// The example config with the test's Prometheus and `[house]` (and `more` in it).
fn with_house(prometheus: &FakePrometheus, more: &str) -> impl FnOnce(String) -> String {
    let configure = prometheus.config();
    let more = more.to_owned();
    move |config: String| {
        format!(
            "{}\n[house]\nroom_id = \"{HOUSE_ROOM}\"\n{more}\n",
            configure(config)
        )
    }
}

/// The bot with `[house]`: its admin round (not polled unless a test does) and its house loop
/// on the same state file, both at the test's clock.
struct HouseBench {
    bench: Bench,
    taps: Taps,
    prometheus: FakePrometheus,
    clock: Clock,
    /// The admin round, until a test takes it.
    polls: std::sync::Mutex<Option<Polls>>,
    state: JsonFile<State>,
    house: Arc<House>,
}

impl HouseBench {
    async fn new() -> Self {
        Self::with(Issues::default(), "").await
    }

    async fn with(provider: impl Provider + 'static, more: &str) -> Self {
        let (bench, _, taps) = alert_bench().await;
        bench
            .server
            .join(&bench.bot, <&RoomId>::try_from(HOUSE_ROOM).unwrap())
            .await;
        let prometheus = FakePrometheus::start().await;
        prometheus.firing_raw(vec![running()]);
        let clock = Clock::manual(utc(START));
        let polls = bench
            .start_clocked(provider, with_house(&prometheus, more), clock.clone())
            .await;
        let ctx = polls.context();
        ctx.config.validate().unwrap();
        let state = ctx.state.clone();
        let house = house::open(
            bench.bot.client.clone(),
            ctx.state.clone(),
            Arc::clone(&ctx.config),
            ctx.zone,
            clock.clone(),
            ctx.alert_room_id.clone(),
            &bench.store.join(house::OUTBOX_FILE),
            Policy {
                backoff: std::time::Duration::ZERO,
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .unwrap();
        Self {
            bench,
            taps,
            prometheus,
            clock,
            polls: std::sync::Mutex::new(Some(polls)),
            state,
            house,
        }
    }

    /// The admin round (once).
    fn polls(&self) -> Polls {
        self.polls.lock().unwrap().take().unwrap()
    }

    fn at(minutes: i64) -> DateTime<Utc> {
        utc(START) + Duration::minutes(minutes)
    }

    /// One round of the house loop `minutes` after [`START`].
    async fn round(&self, minutes: i64) -> Outcome {
        let at = Self::at(minutes);
        self.clock.set(at);
        self.house.round(at).await
    }

    fn state(&self) -> &JsonFile<State> {
        &self.state
    }

    /// The event of the `n`-th incident's message.
    fn root(&self, n: usize) -> String {
        self.state()
            .read(|s| s.house.incidents[n].event_id.clone())
            .unwrap()
            .to_string()
    }

    /// `who` reacted with `key` on `target` `minutes` after [`START`].
    fn tap(&self, target: &str, who: &str, key: &str, minutes: i64) {
        self.taps.give_at(target, who, key, Self::at(minutes));
    }

    /// Everything sent so far, as (room, what).
    async fn all(&self) -> Vec<(String, What, Value)> {
        self.bench
            .server
            .sent()
            .await
            .iter()
            .map(|s| (s.room.to_string(), what(s), s.content.clone()))
            .collect()
    }

    /// What was sent into `room` after the first `from` sends (all rooms counted).
    async fn sent_to(&self, room: &str, from: usize) -> Vec<What> {
        self.all()
            .await
            .into_iter()
            .skip(from)
            .filter(|(r, ..)| r == room)
            .map(|(_, what, _)| what)
            .collect()
    }

    async fn count(&self) -> usize {
        self.bench.server.sent().await.len()
    }

    /// The `m.mentions` of the last send.
    async fn last_mentions(&self) -> Value {
        let all = self.all().await;
        all.last().unwrap().2["m.mentions"].clone()
    }
}

fn post(body: &str) -> What {
    ("m.room.message".to_owned(), None, None, body.to_owned())
}

fn button(on: &str) -> What {
    (
        "m.reaction".to_owned(),
        Some("m.annotation".to_owned()),
        Some(on.to_owned()),
        String::new(),
    )
}

fn edit(of: &str, body: &str) -> What {
    (
        "m.room.message".to_owned(),
        Some("m.replace".to_owned()),
        Some(of.to_owned()),
        body.to_owned(),
    )
}

fn in_thread(of: &str, body: &str) -> What {
    (
        "m.room.message".to_owned(),
        Some("m.thread".to_owned()),
        Some(of.to_owned()),
        body.to_owned(),
    )
}

fn taken_back(event: &str) -> What {
    (
        "m.room.redaction".to_owned(),
        None,
        Some(event.to_owned()),
        String::new(),
    )
}

/// The open message of the boiler's first stage, since 10:50, nobody on it.
fn open_body() -> String {
    format!("📡 **Boiler**\n{EN}\nSince 10:50\n✋ = I'm on it")
}

fn acked_body(name: &str, until: &str) -> String {
    format!("📡 **Boiler**\n{EN}\nSince 10:50\n✋ {name} is on it until {until}")
}

const REMINDER: &str = "🔁 **Reminder** · **Boiler**\nStill active, nobody has tapped ✋";

fn ack_note(name: &str, until: &str) -> String {
    format!("✋ {name} is on it until {until}")
}

// ── Acknowledgement ──────────────────────────────────────────────────────────

/// A warning: posted quietly with the ✋ button; anyone's ✋ (no admin) holds it 12 hours,
/// shown on the message and said in its thread; nothing more until it ran out; then the person
/// is reminded, not the room. A running `!health quiet` changes nothing.
#[tokio::test]
async fn anyones_hand_acknowledges_a_warning_until_it_runs_out() {
    let hb = HouseBench::new().await;
    hb.state()
        .change(|s| {
            s.quiets.push(crate::state::Quiet {
                id: "quiet:1".to_owned(),
                room: ADMIN_ROOM.try_into().unwrap(),
                event: None,
                scope: "all".to_owned(),
                reason: None,
                started: HouseBench::at(-10),
                until: HouseBench::at(7 * 24 * 60),
                ended: None,
                held: Vec::new(),
            })
        })
        .await
        .unwrap();
    hb.prometheus
        .firing_raw(vec![running(), alert("BoilerDown", "warning", "boiler")]);
    assert_eq!(hb.round(0).await, Outcome::Ok);
    let root = hb.root(0);
    assert_eq!(
        hb.sent_to(HOUSE_ROOM, 0).await,
        [post(&open_body()), button(&root)]
    );
    let sent = hb.all().await;
    assert_eq!(sent[0].2["m.mentions"], json!({}), "a warning names nobody");
    assert_eq!(sent[1].2["m.relates_to"]["key"], "✋");
    // nothing in the admin room for a warning
    assert!(hb.sent_to(ADMIN_ROOM, 0).await.is_empty());

    // Alice (no admin) on it, a minute later; an admin's 🔕 means nothing here
    hb.tap(&root, ADMIN, "🔕", 1);
    hb.tap(&root, ALICE, "✋", 1);
    let from = hb.count().await;
    hb.round(2).await;
    // until 22:01 UTC, 23:01 in Berlin
    assert_eq!(
        hb.sent_to(HOUSE_ROOM, from).await,
        [
            edit(&root, &acked_body("alice", "23:01")),
            in_thread(&root, &ack_note("alice", "23:01")),
        ]
    );
    let note = hb.all().await.last().unwrap().2.clone();
    assert_eq!(note["msgtype"], "m.notice");
    assert_eq!(note["m.mentions"], json!({}));

    // the 12 hours of a warning's reminder pass: it holds
    let from = hb.count().await;
    hb.round(12 * 60).await;
    assert_eq!(hb.sent_to(HOUSE_ROOM, from).await, []);
    // run out, still active: the message back to nobody, and Alice reminded (not the room)
    hb.round(12 * 60 + 2).await;
    let expired = "⌛ alice · **Boiler**\nYour ✋ has run out, it is still active";
    assert_eq!(
        hb.sent_to(HOUSE_ROOM, from).await,
        [edit(&root, &open_body()), in_thread(&root, expired)]
    );
    assert_eq!(hb.last_mentions().await, json!({"user_ids": [ALICE]}));
    // her old ✋ does not hold it again
    let from = hb.count().await;
    hb.round(12 * 60 + 3).await;
    assert_eq!(hb.sent_to(HOUSE_ROOM, from).await, []);
}

/// A critical incident: posted with @room and a line in the admin room; reminded every hour
/// with @room while nobody is on it; a ✋ in its thread holds it two hours and cannot be
/// extended meanwhile; run out, the person and the room are reminded; a new ✋ after that
/// counts again.
#[tokio::test]
async fn a_critical_incident_reminds_every_hour_until_someone_is_on_it() {
    let hb = HouseBench::new().await;
    hb.prometheus
        .firing_raw(vec![running(), alert("BoilerDown", "critical", "boiler")]);
    hb.round(0).await;
    let root = hb.root(0);
    let all = hb.all().await;
    assert_eq!(all[0].0, HOUSE_ROOM);
    assert_eq!(all[0].2["m.mentions"], json!({"room": true}));
    assert_eq!(
        hb.sent_to(ADMIN_ROOM, 0).await,
        [post(
            "🏠 🔴 **House alert** · 📡 **Boiler**: boiler does not answer (since 10:50)"
        )]
    );

    let from = hb.count().await;
    hb.round(59).await;
    assert_eq!(hb.sent_to(HOUSE_ROOM, from).await, []);
    hb.round(60).await;
    assert_eq!(
        hb.sent_to(HOUSE_ROOM, from).await,
        [in_thread(&root, REMINDER)]
    );
    assert_eq!(hb.last_mentions().await, json!({"room": true}));
    let reminder = hb
        .state()
        .read(|s| s.house.incidents[0].notes[0].event.clone())
        .unwrap()
        .to_string();

    // Bob on it with a ✋ on the reminder: two hours, until 13:01 UTC (14:01 in Berlin)
    hb.tap(&reminder, BOB, "✋", 61);
    let from = hb.count().await;
    hb.round(62).await;
    assert_eq!(
        hb.sent_to(HOUSE_ROOM, from).await,
        [
            edit(&root, &acked_body("bob", "14:01")),
            in_thread(&root, &ack_note("bob", "14:01")),
        ]
    );
    // Alice's ✋ while it holds extends nothing
    hb.tap(&root, ALICE, "✋", 100);
    let from = hb.count().await;
    hb.round(120).await;
    hb.round(180).await;
    assert_eq!(hb.sent_to(HOUSE_ROOM, from).await, []);
    // run out: Bob and the room
    hb.round(182).await;
    let expired = "⌛ bob · **Boiler**\nYour ✋ has run out, it is still active";
    assert_eq!(
        hb.sent_to(HOUSE_ROOM, from).await,
        [edit(&root, &open_body()), in_thread(&root, expired)]
    );
    assert_eq!(
        hb.last_mentions().await,
        json!({"user_ids": [BOB], "room": true})
    );
    // an hour later the next reminder, then a ✋ given after it ran out counts
    let from = hb.count().await;
    hb.round(241).await;
    assert_eq!(hb.sent_to(HOUSE_ROOM, from).await, []);
    hb.round(242).await;
    assert_eq!(
        hb.sent_to(HOUSE_ROOM, from).await,
        [in_thread(&root, REMINDER)]
    );
    hb.tap(&root, ALICE, "✋", 243);
    let from = hb.count().await;
    hb.round(244).await;
    assert_eq!(
        hb.sent_to(HOUSE_ROOM, from).await,
        [
            edit(&root, &acked_body("alice", "17:03")),
            in_thread(&root, &ack_note("alice", "17:03")),
        ]
    );
}

/// The next stage of an incident (a rule naming the first as `parent`, same labels): a note in
/// its thread (@room: it is critical), its message at that stage, the ✋ before it void, and the
/// admin room told. A ✋ given before the stage does not count again.
#[tokio::test]
async fn a_new_stage_voids_the_acknowledgement_and_tells_the_house() {
    let hb = HouseBench::new().await;
    hb.prometheus
        .firing_raw(vec![running(), alert("BoilerDown", "warning", "boiler")]);
    hb.round(0).await;
    let root = hb.root(0);
    hb.tap(&root, ALICE, "✋", 1);
    hb.round(2).await;
    assert!(hb.state().read(|s| s.house.incidents[0].ack.is_some()));

    hb.prometheus.firing_raw(vec![
        running(),
        alert("BoilerDown", "warning", "boiler"),
        stage("BoilerDownLong", "critical", "BoilerDown", "boiler"),
    ]);
    let from = hb.count().await;
    hb.round(120).await;
    let staged = format!("📡 **Boiler** · Stage 2\n{LATER_EN}\nSince 10:50\n✋ = I'm on it");
    let note = format!("⏫ **Stage 2** · **Boiler**\n{LATER_EN}");
    assert_eq!(
        hb.sent_to(HOUSE_ROOM, from).await,
        [edit(&root, &staged), in_thread(&root, &note)]
    );
    let all = hb.all().await;
    let note_sent = all.iter().rev().find(|(r, ..)| r == HOUSE_ROOM).unwrap();
    assert_eq!(note_sent.2["m.mentions"], json!({"room": true}));
    assert_eq!(
        hb.sent_to(ADMIN_ROOM, from).await,
        [post(
            "🏠 🔴 **House alert** · 📡 **Boiler**: boiler off for 2 hours (stage 2, since 10:50)"
        )]
    );
    assert_eq!(hb.state().read(|s| s.house.incidents.len()), 1);
    // Alice's ✋ was before the stage: nothing; an hour on, a critical reminder
    let from = hb.count().await;
    hb.round(121).await;
    assert_eq!(hb.sent_to(HOUSE_ROOM, from).await, []);
    hb.round(180).await;
    assert_eq!(
        hb.sent_to(HOUSE_ROOM, from).await,
        [in_thread(&root, REMINDER)]
    );
    assert_eq!(hb.last_mentions().await, json!({"room": true}));
}

/// A ✋ taken back (its reaction redacted) while it holds: the incident is nobody's again.
#[tokio::test]
async fn a_hand_taken_back_ends_the_acknowledgement() {
    let hb = HouseBench::new().await;
    hb.prometheus
        .firing_raw(vec![running(), alert("BoilerDown", "critical", "boiler")]);
    hb.round(0).await;
    let root = hb.root(0);
    hb.tap(&root, ALICE, "✋🏽", 1);
    hb.round(2).await;
    assert!(hb.state().read(|s| s.house.incidents[0].ack.is_some()));
    hb.taps.take_back();
    let from = hb.count().await;
    hb.round(3).await;
    assert_eq!(
        hb.sent_to(HOUSE_ROOM, from).await,
        [edit(&root, &open_body())]
    );
    // the reminder is due an hour after the post, as if nobody had been on it
    hb.round(60).await;
    assert_eq!(
        hb.sent_to(HOUSE_ROOM, from).await,
        [edit(&root, &open_body()), in_thread(&root, REMINDER)]
    );
}

/// `kind: event` (a confirmed outage of the whole house): one post, no ✋, no reminder, no
/// resolved edit.
#[tokio::test]
async fn an_event_is_posted_once_and_left_as_it_is() {
    let hb = HouseBench::new().await;
    let mut outage = alert("PowerOutage", "critical", "house");
    outage["annotations"]["kind"] = json!("event");
    outage["annotations"]["subject"] = json!("Power");
    hb.prometheus.firing_raw(vec![running(), outage]);
    hb.round(0).await;
    assert_eq!(
        hb.sent_to(HOUSE_ROOM, 0).await,
        [post(&format!("⚡ **Power**\n{EN}"))]
    );
    assert_eq!(hb.all().await[0].2["m.mentions"], json!({"room": true}));
    let from = hb.count().await;
    hb.round(61).await;
    hb.prometheus.firing_raw(vec![running()]);
    hb.round(70).await;
    hb.round(80).await;
    assert!(hb.state().read(|s| s.house.incidents[0].resolved.is_some()));
    assert_eq!(hb.sent_to(HOUSE_ROOM, from).await, []);
}

// ── The guard ────────────────────────────────────────────────────────────────

/// Four new warnings and a critical incident in one round: three warnings and the critical
/// one go out, the fourth warning waits for the hour to pass.
#[tokio::test]
async fn warnings_are_held_beyond_the_hourly_count_critical_incidents_never() {
    let hb = HouseBench::new().await;
    hb.prometheus.firing_raw(vec![
        running(),
        alert("ApplianceDown", "warning", "a1"),
        alert("ApplianceDown", "warning", "a2"),
        alert("ApplianceDown", "warning", "a3"),
        alert("ApplianceDown", "warning", "a4"),
        alert("PumpDown", "critical", "pump"),
    ]);
    hb.round(0).await;
    let opened: Vec<(String, bool)> = hb.state().read(|s| {
        s.house
            .incidents
            .iter()
            .map(|i| (i.stages[0].code.clone(), i.critical))
            .collect()
    });
    assert_eq!(
        opened,
        [
            (
                "prometheus:ApplianceDown:audience=house,device=a1".to_owned(),
                false
            ),
            (
                "prometheus:ApplianceDown:audience=house,device=a2".to_owned(),
                false
            ),
            (
                "prometheus:ApplianceDown:audience=house,device=a3".to_owned(),
                false
            ),
            (
                "prometheus:PumpDown:audience=house,device=pump".to_owned(),
                true
            ),
        ]
    );
    let posts = hb
        .sent_to(HOUSE_ROOM, 0)
        .await
        .into_iter()
        .filter(|w| w.0 == "m.room.message")
        .count();
    assert_eq!(posts, 4);
    // still within the hour: it waits; after it, it goes
    hb.round(59).await;
    assert_eq!(hb.state().read(|s| s.house.incidents.len()), 4);
    hb.round(60).await;
    assert_eq!(hb.state().read(|s| s.house.incidents.len()), 5);
}

// ── Resolved ─────────────────────────────────────────────────────────────────

/// A critical incident whose alert is gone for its `settle`: its message edited to resolved
/// (the button taken back), a note in its thread, and its line in the admin room edited.
#[tokio::test]
async fn a_resolved_incident_is_edited_here_and_in_the_admin_room() {
    let hb = HouseBench::new().await;
    hb.prometheus
        .firing_raw(vec![running(), alert("BoilerDown", "critical", "boiler")]);
    hb.round(0).await;
    let root = hb.root(0);
    let button_event = hb
        .all()
        .await
        .iter()
        .position(|(_, w, _)| w.0 == "m.reaction")
        .map(|n| format!("$sent-{}", n + 1))
        .unwrap();
    let mirror = hb
        .state()
        .read(|s| s.house.incidents[0].mirror.clone().unwrap().event)
        .unwrap()
        .to_string();

    hb.prometheus.firing_raw(vec![running()]);
    let from = hb.count().await;
    hb.round(10).await;
    hb.round(14).await;
    assert_eq!(hb.all().await.len(), from, "gone, not for its settle yet");
    hb.round(15).await;
    // gone at 10:10 UTC, since 09:50: 20 minutes
    let resolved = format!("✅ **Boiler**: Resolved after 20m\n{EN}");
    assert_eq!(
        hb.sent_to(HOUSE_ROOM, from).await,
        [
            edit(&root, &resolved),
            taken_back(&button_event),
            in_thread(&root, "✅ **Boiler**: Resolved after 20m"),
        ]
    );
    assert_eq!(
        hb.sent_to(ADMIN_ROOM, from).await,
        [edit(
            &mirror,
            "🏠 ✅ **House alert** · 📡 **Boiler**: boiler does not answer (resolved after 20m)"
        )]
    );
    // the same alert later is a new incident
    hb.prometheus
        .firing_raw(vec![running(), alert("BoilerDown", "critical", "boiler")]);
    hb.round(30).await;
    assert_eq!(hb.state().read(|s| s.house.incidents.len()), 2);
}

/// Prometheus just restarted: an alert with a `for:` is pending again, so its absence is not
/// its end. After the hold, absent for its `settle`, it is.
#[tokio::test]
async fn the_restart_hold_keeps_an_incident_from_a_false_resolve() {
    let hb = HouseBench::new().await;
    hb.prometheus
        .firing_raw(vec![running(), alert("BoilerDown", "warning", "boiler")]);
    hb.round(0).await;
    let from = hb.count().await;
    // restarted at 10:30 UTC: the alert is gone from its answer for 14 minutes
    hb.prometheus
        .firing_raw(vec![watchdog("2026-12-01T10:30:00Z")]);
    for minute in [31, 35, 40, 44] {
        hb.round(minute).await;
    }
    assert_eq!(
        hb.all().await.len(),
        from,
        "nothing resolved during the hold"
    );
    assert!(hb.state().read(|s| s.house.incidents[0].gone.is_none()));
    // back before the hold ends: as if nothing happened
    hb.prometheus.firing_raw(vec![
        watchdog("2026-12-01T10:30:00Z"),
        alert("BoilerDown", "warning", "boiler"),
    ]);
    hb.round(44).await;
    // gone again, after the hold: resolved after its 5 minutes
    hb.prometheus
        .firing_raw(vec![watchdog("2026-12-01T10:30:00Z")]);
    hb.round(46).await;
    hb.round(50).await;
    assert_eq!(hb.all().await.len(), from);
    hb.round(51).await;
    assert!(hb.state().read(|s| s.house.incidents[0].resolved.is_some()));
}

// ── Where house alerts go ────────────────────────────────────────────────────

/// Without `[house]` an alert for the house is the admins', as any other: never dropped. With
/// it, the admin round leaves it to the house loop.
#[tokio::test]
async fn without_a_house_section_house_alerts_go_to_the_admins() {
    let (bench, issues, _) = alert_bench().await;
    let prometheus = FakePrometheus::start().await;
    let mut polls = bench
        .start_configured(issues.clone(), prometheus.config())
        .await;
    assert!(polls.context().config.house.is_none());
    prometheus.firing_raw(vec![running(), alert("BoilerDown", "critical", "boiler")]);
    bench.poll(&mut polls, START).await;
    let sent: Vec<What> = bench.server.sent().await.iter().map(what).collect();
    assert!(
        sent[0]
            .3
            .starts_with("🔴 **Boiler**: boiler does not answer, since "),
        "{sent:?}"
    );

    let hb = HouseBench::new().await;
    hb.prometheus
        .firing_raw(vec![running(), alert("BoilerDown", "critical", "boiler")]);
    let mut polls = hb.polls();
    hb.bench.poll(&mut polls, START).await;
    assert!(
        hb.bench.server.sent().await.is_empty(),
        "the admin round sends nothing for it"
    );
}

/// A provider whose snapshot never comes (an SSH connection that hangs).
struct Hanging;

#[async_trait::async_trait]
impl Provider for Hanging {
    fn name(&self) -> &str {
        "NAS"
    }

    async fn snapshot(&self) -> anyhow::Result<ProviderSnapshot> {
        std::future::pending().await
    }
}

/// The admin round hangs in its SSH snapshot: the house loop goes on.
#[tokio::test]
async fn the_house_loop_goes_on_while_the_ssh_snapshot_hangs() {
    let hb = HouseBench::with(Hanging, "").await;
    hb.prometheus
        .firing_raw(vec![running(), alert("BoilerDown", "warning", "boiler")]);
    let mut polls = hb.polls();
    let alive = hb.bench.alive.clone();
    let admin = tokio::spawn(async move {
        polls.round(utc(START), &alive).await;
    });
    // the admin round is under way, and stays in its snapshot
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(!admin.is_finished());
    let at = utc(START);
    hb.clock.set(at);
    assert_eq!(hb.house.round(at).await, Outcome::Ok);
    let posts: Vec<(String, What, Value)> = hb.all().await;
    assert_eq!(posts[0].0, HOUSE_ROOM);
    assert_eq!(posts[0].1, post(&open_body()));
    assert!(!admin.is_finished());
    admin.abort();
}

// ── Blind ────────────────────────────────────────────────────────────────────

/// Prometheus cannot be read: after two hours one notice in the house room (once), edited when
/// it is back. The round counts as unavailable, not as broken.
#[tokio::test]
async fn two_hours_blind_are_told_to_the_house_once() {
    let hb = HouseBench::new().await;
    hb.prometheus.down();
    assert!(matches!(hb.round(0).await, Outcome::Unavailable(_)));
    hb.round(60).await;
    hb.round(119).await;
    assert_eq!(hb.count().await, 0);
    hb.round(120).await;
    let notice = "🛠 **House monitoring impaired**\n\
        Since 11:00 the bot cannot read the monitoring: house alerts arrive only once it is back.";
    assert_eq!(hb.sent_to(HOUSE_ROOM, 0).await, [post(notice)]);
    assert_eq!(hb.all().await[0].2["msgtype"], "m.notice");
    hb.round(180).await;
    assert_eq!(hb.count().await, 1);
    hb.prometheus.firing_raw(vec![running()]);
    assert_eq!(hb.round(200).await, Outcome::Ok);
    assert_eq!(
        hb.sent_to(HOUSE_ROOM, 1).await,
        [edit(
            "$sent-1",
            "✅ **House monitoring back**\nImpaired from 11:00 to 14:20"
        )]
    );
}

// ── Incidents and their stages ───────────────────────────────────────────────

fn read(alerts: Vec<Value>) -> Vec<crate::prometheus::Alert> {
    alerts_from(
        &json!({"status": "success", "data": {"alerts": alerts}}),
        None,
    )
}

fn config() -> crate::config::HouseConfig {
    toml::from_str(&format!("room_id = \"{HOUSE_ROOM}\"")).unwrap()
}

/// A stage alert joins its parent's incident only with the same labels (but its name and
/// severity); with other labels, or without its parent firing, it is an incident of its own.
#[test]
fn a_stage_joins_its_parents_incident_only_with_the_same_labels() {
    let now = utc(START);
    let mut house = crate::state::HouseState::default();
    let alerts = read(vec![
        alert("ApplianceDown", "warning", "boiler"),
        stage("ApplianceDownLong", "critical", "ApplianceDown", "boiler"),
        stage("ApplianceDownLong", "critical", "ApplianceDown", "pump"),
        stage("ApplianceDownLong", "critical", "NotFiring", "boiler"),
    ]);
    let refs: Vec<&crate::prometheus::Alert> = alerts.iter().collect();
    let (_, held) = house::follow(&mut house, &refs, true, &config(), now);
    assert!(held.is_empty());
    let incidents: Vec<Vec<String>> = house
        .incidents
        .iter()
        .map(|i| i.stages.iter().map(|s| s.code.clone()).collect())
        .collect();
    assert_eq!(
        incidents,
        [
            vec![
                "prometheus:ApplianceDown:audience=house,device=boiler".to_owned(),
                "prometheus:ApplianceDownLong:audience=house,device=boiler".to_owned(),
            ],
            vec!["prometheus:ApplianceDownLong:audience=house,device=pump".to_owned()],
        ],
        "the stage naming a rule that does not fire is the boiler's stage of its own name: one code"
    );
    // the first stage's incident is critical (its second stage is), and starts at stage 2
    assert!(house.incidents[0].critical);
    assert_eq!(house.incidents[0].current_stage(), 1);

    // later: a stage of the pump's first alert joins the open incident of it
    let alerts = read(vec![
        alert("ApplianceDown", "warning", "boiler"),
        stage("ApplianceDownLong", "critical", "ApplianceDown", "boiler"),
        stage("ApplianceDownLong", "critical", "ApplianceDown", "pump"),
        alert("PumpDown", "warning", "pump"),
        stage("PumpDownLong", "warning", "PumpDown", "pump"),
    ]);
    let refs: Vec<&crate::prometheus::Alert> = alerts.iter().collect();
    house::follow(&mut house, &refs, true, &config(), now);
    assert_eq!(house.incidents.len(), 3);
    assert_eq!(house.incidents[2].stages.len(), 2);
}

/// The incident a stage alert joins, found by its parent's code: name and the same labels.
#[test]
fn a_stage_alert_reads_its_parent_and_labels() {
    let alerts = read(vec![stage("B", "critical", "A", "boiler")]);
    let house = alerts[0].house.as_ref().unwrap();
    assert!(house.critical);
    assert_eq!(house.text, LATER_EN);
    assert_eq!(
        house.parent_code(alerts[0].detail.parent.as_deref().unwrap()),
        "prometheus:A:audience=house,device=boiler"
    );
    // a resident's alert is none of the house's
    let mut resident = alert("C", "warning", "x");
    resident["labels"]["audience"] = json!("resident");
    assert!(read(vec![resident])[0].house.is_none());
}

// ── The dead-man switch ──────────────────────────────────────────────────────

/// Each of the four conditions alone holds the ping.
#[test]
fn the_ping_needs_prometheus_a_sync_the_outbox_and_no_blocking_alert() {
    let now = SystemTime::now();
    let block = vec!["MatrixPublicProbeFailing".to_owned()];
    let quiet = vec!["SomethingElse".to_owned()];
    let probe = vec!["MatrixPublicProbeFailing".to_owned()];
    let good = || Conditions {
        read: true,
        watchdog_fresh: true,
        last_sync: Some(now - std::time::Duration::from_secs(30)),
        now,
        outbox: None,
        firing: &quiet,
        block: &block,
    };
    assert_eq!(decide(&good()), Ok(()));
    // (a) this loop's read of Prometheus, with a fresh Watchdog
    assert!(decide(&Conditions {
        read: false,
        ..good()
    })
    .is_err());
    assert!(decide(&Conditions {
        watchdog_fresh: false,
        ..good()
    })
    .is_err());
    // (b) a Matrix sync within two minutes
    assert!(decide(&Conditions {
        last_sync: None,
        ..good()
    })
    .is_err());
    assert_eq!(
        decide(&Conditions {
            last_sync: Some(now - std::time::Duration::from_secs(150)),
            ..good()
        }),
        Err("there was no Matrix sync for 150 s".to_owned())
    );
    // (c) the house messages
    assert!(decide(&Conditions {
        outbox: Some("a house message failed within the hour".to_owned()),
        ..good()
    })
    .is_err());
    // (d) a blocking alert
    assert_eq!(
        decide(&Conditions {
            firing: &probe,
            ..good()
        }),
        Err("MatrixPublicProbeFailing fires".to_owned())
    );
    assert_eq!(
        decide(&Conditions {
            firing: &probe,
            block: &[],
            ..good()
        }),
        Ok(()),
        "no blocking alerts by default"
    );
}

/// A check URL on this machine: how many GETs it had.
async fn check_url() -> (String, Arc<std::sync::atomic::AtomicUsize>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let pings = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&pings);
    tokio::spawn(async move {
        loop {
            let Ok((mut s, _)) = listener.accept().await else {
                return;
            };
            let mut buf = [0u8; 2048];
            let n = s.read(&mut buf).await.unwrap_or(0);
            if buf[..n].starts_with(b"GET /ping/house-test ") {
                counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            let _ = s
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK")
                .await;
        }
    });
    (format!("http://127.0.0.1:{port}/ping/house-test"), pings)
}

/// The loop pings the check URL from the environment once a minute while all is well, and not
/// while a blocking alert fires or Prometheus cannot be read.
#[tokio::test]
async fn the_dead_man_switch_is_pinged_while_all_is_well() {
    let (url, pings) = check_url().await;
    std::env::set_var("HOUSE_TEST_DEADMAN_URL", url);
    let hb = HouseBench::with(
        Issues::default(),
        "deadman_url_env = \"HOUSE_TEST_DEADMAN_URL\"\ndeadman_block_alerts = [\"MatrixProbeFailing\"]",
    )
    .await;
    let pinged = || pings.load(std::sync::atomic::Ordering::SeqCst);
    mxbot_common::status::sync_ok();
    hb.round(0).await;
    assert_eq!(pinged(), 1);
    // once a minute, not every round
    hb.round(0).await;
    assert_eq!(pinged(), 1);
    mxbot_common::status::sync_ok();
    hb.round(1).await;
    assert_eq!(pinged(), 2);
    hb.prometheus.firing_raw(vec![
        running(),
        json!({"state": "firing", "activeAt": START, "value": "1e+00",
               "labels": {"alertname": "MatrixProbeFailing", "severity": "critical"},
               "annotations": {"summary": "the homeserver is not reachable from outside"}}),
    ]);
    mxbot_common::status::sync_ok();
    hb.round(2).await;
    assert_eq!(pinged(), 2);
    hb.prometheus.down();
    mxbot_common::status::sync_ok();
    hb.round(3).await;
    assert_eq!(pinged(), 2);
    hb.prometheus.firing_raw(vec![running()]);
    mxbot_common::status::sync_ok();
    hb.round(4).await;
    assert_eq!(pinged(), 3);
}

fn row(room: &str, state: &str, created_ago: u64, done_ago: Option<u64>) -> Row {
    let now = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    serde_json::from_value(json!({
        "id": 1, "key": "live:x", "room": room, "event_type": "m.room.message",
        "content": null, "txn": "txn1", "state": state, "attempts": 0,
        "created_at": now - created_ago, "next_try_at": now,
        "done_at": done_ago.map(|ago| now - ago),
    }))
    .unwrap()
}

/// A house message waiting for more than five minutes, or failed within the hour, holds the
/// ping; one in the admin room, an old failure, a cancelled one do not.
#[test]
fn the_ping_waits_for_stuck_or_failed_house_messages() {
    let house: &RoomId = HOUSE_ROOM.try_into().unwrap();
    let now = SystemTime::now();
    let check = |rows: &[Row]| outbox_blocks(rows, house, now);
    assert_eq!(check(&[]), None);
    assert_eq!(check(&[row(HOUSE_ROOM, "pending", 60, None)]), None);
    assert!(check(&[row(HOUSE_ROOM, "pending", 400, None)]).is_some());
    assert!(check(&[row(HOUSE_ROOM, "sending", 400, None)]).is_some());
    assert_eq!(check(&[row(ADMIN_ROOM, "pending", 400, None)]), None);
    assert!(check(&[row(HOUSE_ROOM, "failed", 4000, Some(600))]).is_some());
    assert_eq!(check(&[row(HOUSE_ROOM, "failed", 8000, Some(4000))]), None);
    assert_eq!(check(&[row(HOUSE_ROOM, "cancelled", 400, Some(60))]), None);
    assert_eq!(check(&[row(HOUSE_ROOM, "sent", 400, Some(60))]), None);
}

#[test]
fn a_house_message_is_english_and_falls_back_to_german_then_the_summary() {
    let text = |alert: Value| {
        let json = json!({"status": "success", "data": {"alerts": [alert]}});
        let alerts = crate::prometheus::alerts_from(&json, None);
        alerts[0]
            .house
            .as_ref()
            .expect("a house alert")
            .text
            .clone()
    };
    assert_eq!(text(alert("BoilerDown", "warning", "boiler")), EN);
    let mut german = alert("BoilerDown", "warning", "boiler");
    german["annotations"]
        .as_object_mut()
        .unwrap()
        .remove("resident_en");
    assert_eq!(text(german.clone()), DE);
    german["annotations"]
        .as_object_mut()
        .unwrap()
        .remove("resident_de");
    assert_eq!(text(german), "boiler does not answer");
}
