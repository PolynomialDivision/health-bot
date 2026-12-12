//! An alert's life in the alert room: raised, repeated after the cooldown, resolved. Against
//! the mock homeserver, with a provider whose issues the test sets, the state file as the bot
//! keeps it and the scheduler's polls.

use std::sync::{Arc, Mutex};

use chrono::{Duration, Utc};
use mxbot_common::testing::{
    wiremock::{self, matchers::path_regex, Mock, ResponseTemplate},
    Sent, BOT_USER,
};
use serde_json::{json, Value};

use crate::{
    providers::{
        unraid::types::{HealthIssue, IssueLevel},
        Provider, ProviderSnapshot,
    },
    scheduler::Polls,
    scheduler_tests::{state_file, Bench, Healthy},
    state::RESOLVE_GRACE_MINUTES,
};

/// Tuesday 1 December 2026, 11:00 in Berlin: the day's reports are made, nothing else is due.
const LATER: &str = "2026-12-01T10:00:00Z";

/// [`Healthy`], with the issues the test sets.
#[derive(Clone, Default)]
pub(crate) struct Issues(Arc<Mutex<Vec<HealthIssue>>>);

impl Issues {
    pub(crate) fn set(&self, issues: &[HealthIssue]) {
        *self.0.lock().unwrap() = issues.to_vec();
    }
}

#[async_trait::async_trait]
impl Provider for Issues {
    fn name(&self) -> &str {
        "NAS"
    }

    async fn snapshot(&self) -> anyhow::Result<ProviderSnapshot> {
        let mut snapshot = Healthy.snapshot().await?;
        snapshot.issues = self.0.lock().unwrap().clone();
        Ok(snapshot)
    }
}

fn degraded() -> HealthIssue {
    HealthIssue {
        level: IssueLevel::Critical,
        code: "array_degraded".to_owned(),
        message: "Array degraded".to_owned(),
        deduction: 30,
        value: None,
    }
}

fn memory(pct: u8) -> HealthIssue {
    HealthIssue {
        level: IssueLevel::Warning,
        code: "high_memory".to_owned(),
        message: format!("Memory usage high: {pct}%"),
        deduction: 5,
        value: None,
    }
}

const DEGRADED: &str = "🔴 **NAS**: Array degraded";
const MEMORY: &str = "🟡 **NAS**: Memory usage high: 91%";

/// What the bot sent into the room since `from` (an index into [`Bench::server`]'s sends).
async fn sent_since(bench: &Bench, from: usize) -> Vec<Sent> {
    bench.server.sent().await.into_iter().skip(from).collect()
}

/// The sends as (event type, body, relation, the event it relates to).
fn shape(sent: &[Sent]) -> Vec<(String, String, Option<String>, Option<String>)> {
    sent.iter()
        .map(|s| {
            (
                s.event_type.clone(),
                s.body().to_owned(),
                s.rel_type().map(str::to_owned),
                s.relates_to().map(str::to_owned),
            )
        })
        .collect()
}

/// The alerts were last sent `hours` ago: their cooldown (a day in the example config) is over
/// for more than a day.
async fn sent_ago(polls: &Polls, hours: i64) {
    let at = Utc::now() - Duration::hours(hours);
    polls
        .context()
        .state
        .change(|state| {
            for sent in state.last_alert_sent.values_mut() {
                *sent = at;
            }
        })
        .await
        .unwrap();
}

/// The issues that are gone have been gone for longer than the grace.
async fn gone_past_grace(polls: &Polls) {
    let at = Utc::now() - Duration::minutes(RESOLVE_GRACE_MINUTES + 1);
    polls
        .context()
        .state
        .change(|state| {
            for since in state.resolved_since.values_mut() {
                *since = at;
            }
        })
        .await
        .unwrap();
}

/// The example config with the alert message switched off.
fn switched_off(config: String) -> String {
    let off = config.replace("one_message = true", "one_message = false");
    assert_ne!(off, config);
    off
}

fn message(body: &str) -> (String, String, Option<String>, Option<String>) {
    ("m.room.message".to_owned(), body.to_owned(), None, None)
}

/// Before the alert message (and as it stays switched off): every alert its own message,
/// critical ones first, `m.text` that names nobody; after the cooldown the same message again;
/// nothing when it is resolved.
#[tokio::test]
async fn switched_off_each_alert_is_a_message_of_its_own_repeated_anew_and_resolved_in_silence() {
    let bench = Bench::new(&state_file("2026-12-01", 49)).await;
    let issues = Issues::default();
    let mut polls = bench.start_configured(issues.clone(), switched_off).await;
    issues.set(&[memory(91), degraded()]);
    bench.poll(&mut polls, LATER).await;
    let sent = sent_since(&bench, 0).await;
    assert_eq!(shape(&sent), [message(DEGRADED), message(MEMORY)]);
    for alert in &sent {
        assert_eq!(alert.content["msgtype"], "m.text");
        assert_eq!(alert.content["m.mentions"], serde_json::json!({}));
    }
    // within the cooldown: nothing
    bench.poll(&mut polls, LATER).await;
    assert_eq!(sent_since(&bench, 2).await.len(), 0);
    // past it: the same messages again, new ones
    sent_ago(&polls, 25).await;
    issues.set(&[memory(93), degraded()]);
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        shape(&sent_since(&bench, 2).await),
        [
            message(DEGRADED),
            message("🟡 **NAS**: Memory usage high: 93%")
        ]
    );
    // resolved: nothing, also once it is forgotten
    issues.set(&[memory(93)]);
    bench.poll(&mut polls, LATER).await;
    gone_past_grace(&polls).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(sent_since(&bench, 4).await.len(), 0);
    assert!(!bench.saved()["last_alert_sent"]
        .as_object()
        .unwrap()
        .contains_key("array_degraded"));
}

// ── The alert on one message ────────────────────────────────────────────────

pub(crate) const ADMIN: &str = "@admin:example.org";
const ALICE: &str = "@alice:example.org";

/// Others' reactions on the bot's messages as `/relations` answers them (the newest first):
/// what the test puts there, as (target, sender, key, given that long ago).
#[derive(Clone, Default)]
pub(crate) struct Taps(Arc<Mutex<Vec<Tap>>>);

/// (target, sender, key, when it was given)
type Tap = (String, String, String, chrono::DateTime<Utc>);

impl Taps {
    fn give(&self, target: &str, sender: &str, key: &str, ago: Duration) {
        self.give_at(target, sender, key, Utc::now() - ago);
    }

    /// A reaction given at `at`.
    pub(crate) fn give_at(&self, target: &str, sender: &str, key: &str, at: chrono::DateTime<Utc>) {
        self.0
            .lock()
            .unwrap()
            .push((target.to_owned(), sender.to_owned(), key.to_owned(), at));
    }

    /// Every reaction taken back.
    pub(crate) fn take_back(&self) {
        self.0.lock().unwrap().clear();
    }
}

impl wiremock::Respond for Taps {
    fn respond(&self, request: &wiremock::Request) -> ResponseTemplate {
        let path = request.url.path().replace("%24", "$");
        let mut chunk: Vec<(i64, Value)> = self
            .0
            .lock()
            .unwrap()
            .iter()
            .enumerate()
            .filter(|(_, (target, ..))| path.contains(&format!("/relations/{target}/")))
            .map(|(n, (target, sender, key, at))| {
                let at = at.timestamp_millis();
                let event = json!({
                    "type": "m.reaction", "event_id": format!("$tap-{n}"),
                    "room_id": crate::scheduler_tests::HOUSE, "sender": sender,
                    "origin_server_ts": at,
                    "content": {"m.relates_to": {"rel_type": "m.annotation", "event_id": target, "key": key}},
                });
                (at, event)
            })
            .collect();
        chunk.sort_by_key(|(at, _)| std::cmp::Reverse(*at));
        ResponseTemplate::new(200)
            .set_body_json(json!({"chunk": chunk.into_iter().map(|(_, e)| e).collect::<Vec<_>>()}))
    }
}

/// The bot with its alerts on one message (the example config), the issues the test sets and
/// the reactions others gave.
pub(crate) async fn alert_bench() -> (Bench, Issues, Taps) {
    let bench = Bench::new(&state_file("2026-12-01", 49)).await;
    let taps = Taps::default();
    Mock::given(path_regex(r"/relations/[^/]+/m\.annotation"))
        .respond_with(taps.clone())
        .mount(bench.server.server().server())
        .await;
    (bench, Issues::default(), taps)
}

/// The alert message was raised `raised` ago, and its issues that are gone have been gone
/// since `gone` ago (past the grace).
async fn lasted(polls: &Polls, raised: Duration, gone: Duration) {
    let now = Utc::now();
    polls
        .context()
        .state
        .change(|state| {
            for message in &mut state.alert_messages {
                message.raised = now - raised;
            }
            for since in state.resolved_since.values_mut() {
                *since = now - gone;
            }
        })
        .await
        .unwrap();
}

/// The issues that are gone have been gone since `after` after the alert message was raised
/// (past the grace).
async fn gone(polls: &Polls, after: Duration) {
    polls
        .context()
        .state
        .change(|state| {
            let raised = state.alert_messages[0].raised;
            for since in state.resolved_since.values_mut() {
                *since = raised + after;
            }
        })
        .await
        .unwrap();
}

/// (event type, relation, target, body) of a send.
pub(crate) type What = (String, Option<String>, Option<String>, String);

/// [`What`] of a send; the body of an edit is its new content's.
pub(crate) fn what(sent: &Sent) -> What {
    let body = match sent.rel_type() {
        Some("m.replace") => sent.content["m.new_content"]["body"]
            .as_str()
            .unwrap_or_default()
            .to_owned(),
        _ => sent.body().to_owned(),
    };
    let event_type = sent.event_type.clone();
    let target = match event_type.as_str() {
        "m.room.redaction" => sent.redacts().map(str::to_owned),
        _ => sent.relates_to().map(str::to_owned),
    };
    let rel = sent.rel_type().map(str::to_owned);
    (event_type, rel, target, body)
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

async fn sends(bench: &Bench, from: usize) -> Vec<What> {
    sent_since(bench, from).await.iter().map(what).collect()
}

const DEGRADED_RESOLVED: &str = "✅ **NAS**: Array degraded (resolved after 1h 29m)";

#[tokio::test]
async fn an_alert_is_one_message_and_resolved_it_is_edited_quietly() {
    let (bench, issues, _) = alert_bench().await;
    let mut polls = bench.start_with(issues.clone()).await;
    issues.set(&[degraded()]);
    bench.poll(&mut polls, LATER).await;
    // as before, and the 🔕 button under it
    assert_eq!(sends(&bench, 0).await, [post(DEGRADED), button("$sent-1")]);
    let sent = sent_since(&bench, 0).await;
    assert_eq!(sent[0].content["msgtype"], "m.text");
    assert_eq!(sent[0].content["m.mentions"], json!({}));
    assert_eq!(sent[1].key(), Some("🔕"));
    // gone, not yet for the grace: nothing; then the same message edited, quietly, the button
    // taken back
    issues.set(&[]);
    bench.poll(&mut polls, LATER).await;
    assert_eq!(sends(&bench, 2).await, []);
    lasted(&polls, Duration::minutes(180), Duration::minutes(91)).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 2).await,
        [edit("$sent-1", DEGRADED_RESOLVED), taken_back("$sent-2")]
    );
    let edited = &sent_since(&bench, 2).await[0];
    assert_eq!(edited.content["msgtype"], "m.text");
    assert_eq!(edited.content["m.mentions"], json!({}));
    assert_eq!(edited.content["m.new_content"]["m.mentions"], json!({}));
    // nothing more, and the same issue later is a new alert
    bench.poll(&mut polls, LATER).await;
    assert_eq!(sends(&bench, 4).await, []);
    issues.set(&[degraded()]);
    bench.poll(&mut polls, LATER).await;
    assert_eq!(sends(&bench, 4).await, [post(DEGRADED), button("$sent-5")]);
}

#[tokio::test]
async fn a_repeat_is_in_the_alerts_thread_as_it_reads_now() {
    let (bench, issues, _) = alert_bench().await;
    let mut polls = bench.start_with(issues.clone()).await;
    issues.set(&[memory(91)]);
    bench.poll(&mut polls, LATER).await;
    sent_ago(&polls, 23).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(sends(&bench, 2).await, []);
    sent_ago(&polls, 25).await;
    issues.set(&[memory(93)]);
    bench.poll(&mut polls, LATER).await;
    let repeat = "🔁 **Still active**\n🟡 **NAS**: Memory usage high: 93%";
    assert_eq!(sends(&bench, 2).await, [in_thread("$sent-1", repeat)]);
    let sent = &sent_since(&bench, 2).await[0];
    // as loud as the repeat was before: m.text that names nobody
    assert_eq!(sent.content["msgtype"], "m.text");
    assert_eq!(sent.content["m.mentions"], json!({}));
    assert_eq!(sent.in_reply_to(), Some("$sent-1"));
    // once per cooldown
    bench.poll(&mut polls, LATER).await;
    assert_eq!(sent_since(&bench, 3).await.len(), 0);
}

#[tokio::test]
async fn two_alerts_of_a_round_are_one_message_resolved_line_by_line() {
    let (bench, issues, _) = alert_bench().await;
    let mut polls = bench.start_with(issues.clone()).await;
    issues.set(&[memory(91), degraded()]);
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 0).await,
        [post(&format!("{DEGRADED}\n{MEMORY}")), button("$sent-1")]
    );
    issues.set(&[memory(91)]);
    bench.poll(&mut polls, LATER).await;
    lasted(&polls, Duration::minutes(180), Duration::minutes(91)).await;
    bench.poll(&mut polls, LATER).await;
    // one line resolved, the other still active: the button stays
    assert_eq!(
        sends(&bench, 2).await,
        [edit("$sent-1", &format!("{DEGRADED_RESOLVED}\n{MEMORY}"))]
    );
    // the active one repeats alone, in the thread
    sent_ago(&polls, 25).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 3).await,
        [in_thread(
            "$sent-1",
            &format!("🔁 **Still active**\n{MEMORY}")
        )]
    );
    // the second one resolved: the button goes
    issues.set(&[]);
    bench.poll(&mut polls, LATER).await;
    gone(&polls, Duration::minutes(180) - Duration::minutes(60)).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 4).await,
        [
            edit(
                "$sent-1",
                &format!(
                    "{DEGRADED_RESOLVED}\n✅ **NAS**: Memory usage high: 91% (resolved after 2h 0m)"
                )
            ),
            taken_back("$sent-2")
        ]
    );
}

/// The alerts' acknowledgements have been gone since `ago`.
async fn acknowledged_gone(polls: &Polls, ago: Duration) {
    polls
        .context()
        .state
        .change(|state| {
            for ack in state.acknowledged.values_mut() {
                ack.gone = Some(Utc::now() - ago);
            }
        })
        .await
        .unwrap();
}

/// The evaluation's run E6: an admin's 🔕 acknowledges the alert: no repeats for 30 days from
/// the 🔕 (before: 24 hours, or 7 days with `mute_until_resolved`), none past them; resolved
/// is still shown, and when it comes back within a week of being gone it stays quiet (a lasting
/// condition that comes and goes; before: a new message); gone longer, it is news again.
#[tokio::test]
async fn an_admins_mute_acknowledges_the_alert_for_30_days_and_no_longer() {
    let (bench, issues, taps) = alert_bench().await;
    let mut polls = bench.start_with(issues.clone()).await;
    issues.set(&[degraded()]);
    bench.poll(&mut polls, LATER).await;
    taps.give("$sent-1", ADMIN, "🔕\u{fe0f}", Duration::days(29));
    sent_ago(&polls, 25).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(sends(&bench, 2).await, []);
    // the 30 days since the 🔕 are over
    taps.take_back();
    taps.give(
        "$sent-1",
        ADMIN,
        "🔕",
        Duration::days(30) + Duration::minutes(1),
    );
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 2).await,
        [in_thread(
            "$sent-1",
            &format!("🔁 **Still active**\n{DEGRADED}")
        )]
    );
    // acknowledged again: resolved is still shown
    taps.give("$sent-1", ADMIN, "🔕", Duration::minutes(5));
    sent_ago(&polls, 25).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(sent_since(&bench, 3).await.len(), 0);
    issues.set(&[]);
    bench.poll(&mut polls, LATER).await;
    lasted(&polls, Duration::minutes(180), Duration::minutes(91)).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 3).await,
        [edit("$sent-1", DEGRADED_RESOLVED), taken_back("$sent-2")]
    );
    // back within the week: quiet, also past its cooldown
    issues.set(&[degraded()]);
    bench.poll(&mut polls, LATER).await;
    sent_ago(&polls, 25).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(sends(&bench, 5).await, []);
    // gone for more than a week, then back: a new message
    issues.set(&[]);
    bench.poll(&mut polls, LATER).await;
    acknowledged_gone(&polls, Duration::days(7) + Duration::minutes(1)).await;
    bench.poll(&mut polls, LATER).await;
    assert!(bench.saved().get("acknowledged").is_none());
    issues.set(&[degraded()]);
    bench.poll(&mut polls, LATER).await;
    assert_eq!(sends(&bench, 5).await, [post(DEGRADED), button("$sent-6")]);
}

#[tokio::test]
async fn a_mute_taken_back_holds_nothing() {
    let (bench, issues, taps) = alert_bench().await;
    let mut polls = bench.start_with(issues.clone()).await;
    issues.set(&[degraded()]);
    bench.poll(&mut polls, LATER).await;
    taps.give("$sent-1", ADMIN, "🔕", Duration::hours(1));
    sent_ago(&polls, 25).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(sends(&bench, 2).await, []);
    taps.take_back();
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 2).await,
        [in_thread(
            "$sent-1",
            &format!("🔁 **Still active**\n{DEGRADED}")
        )]
    );
}

#[tokio::test]
async fn a_mute_from_someone_who_is_no_admin_or_the_bots_own_button_holds_nothing() {
    let (bench, issues, taps) = alert_bench().await;
    let mut polls = bench.start_with(issues.clone()).await;
    issues.set(&[degraded()]);
    bench.poll(&mut polls, LATER).await;
    taps.give("$sent-1", ALICE, "🔕", Duration::hours(1));
    taps.give("$sent-1", BOT_USER, "🔕", Duration::hours(1));
    taps.give("$sent-1", ADMIN, "👍", Duration::hours(1));
    sent_ago(&polls, 25).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 2).await,
        [in_thread(
            "$sent-1",
            &format!("🔁 **Still active**\n{DEGRADED}")
        )]
    );
}

/// A 🔕 given while the bot was away (stopped, or its sync behind): read from the server when
/// the repeat is due, so it counts.
#[tokio::test]
async fn a_mute_given_while_the_bot_was_away_counts() {
    let (bench, issues, taps) = alert_bench().await;
    let mut polls = bench.start_with(issues.clone()).await;
    issues.set(&[degraded()]);
    bench.poll(&mut polls, LATER).await;
    drop(polls);
    taps.give("$sent-1", ADMIN, "🔕", Duration::hours(2));
    sent_ago_in_file(&bench, 25);
    let mut polls = bench.start_with(issues.clone()).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(sends(&bench, 0).await, [post(DEGRADED), button("$sent-1")]);
    // and without it the repeat would have come
    taps.take_back();
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 2).await,
        [in_thread(
            "$sent-1",
            &format!("🔁 **Still active**\n{DEGRADED}")
        )]
    );
}

/// [`sent_ago`] in the state file of a bot that is not running.
fn sent_ago_in_file(bench: &Bench, hours: i64) {
    let path = bench.store.join("state.json");
    let mut state: Value = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    let at = (Utc::now() - Duration::hours(hours)).to_rfc3339();
    for sent in state["last_alert_sent"]
        .as_object_mut()
        .unwrap()
        .values_mut()
    {
        *sent = Value::from(at.clone());
    }
    std::fs::write(&path, serde_json::to_string(&state).unwrap()).unwrap();
}

#[tokio::test]
async fn a_restart_between_the_alert_and_resolved_edits_the_same_message() {
    let (bench, issues, _) = alert_bench().await;
    let mut polls = bench.start_with(issues.clone()).await;
    issues.set(&[degraded()]);
    bench.poll(&mut polls, LATER).await;
    issues.set(&[]);
    bench.poll(&mut polls, LATER).await;
    drop(polls);
    let mut polls = bench.start_with(issues.clone()).await;
    lasted(&polls, Duration::minutes(180), Duration::minutes(91)).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 2).await,
        [edit("$sent-1", DEGRADED_RESOLVED), taken_back("$sent-2")]
    );
}

#[tokio::test]
async fn resolved_while_the_homeserver_is_away_the_edit_comes_once_it_is_back_also_after_a_restart()
{
    mxbot_common::testing::quick_retries();
    let (bench, issues, _) = alert_bench().await;
    let away = bench.server.away().await;
    let mut polls = bench.start_with(issues.clone()).await;
    issues.set(&[degraded()]);
    bench.poll(&mut polls, LATER).await;
    issues.set(&[]);
    bench.poll(&mut polls, LATER).await;
    away.set(true);
    lasted(&polls, Duration::minutes(180), Duration::minutes(91)).await;
    bench.poll(&mut polls, LATER).await;
    let tried = sent_since(&bench, 2).await.len();
    assert!(tried > 0, "the edit was tried");
    // stopped while it waits, started again: still waiting
    drop(polls);
    let polls = bench.start_with(issues.clone()).await;
    let live = polls.context().alerts.clone().unwrap();
    live.deliver().await.unwrap();
    // back: the edit goes, once, under one transaction
    away.set(false);
    live.deliver().await.unwrap();
    let sent = sent_since(&bench, 2).await;
    let edits: Vec<_> = sent
        .iter()
        .filter(|s| s.rel_type() == Some("m.replace"))
        .collect();
    assert!(edits
        .iter()
        .all(|s| what(s) == edit("$sent-1", DEGRADED_RESOLVED)));
    let mut paths: Vec<String> = bench
        .server
        .requests_to("/send/m.room.message/")
        .await
        .into_iter()
        .skip(1)
        .map(|request| request.url.path().to_owned())
        .collect();
    paths.dedup();
    assert_eq!(paths.len(), 1, "{paths:?}");
    let last = sent.last().unwrap();
    assert_eq!(what(last), taken_back("$sent-2"));
    live.deliver().await.unwrap();
    assert_eq!(sent_since(&bench, 2).await.len(), sent.len());
}

#[tokio::test]
async fn switched_off_the_mute_has_no_button_and_holds_nothing() {
    let (bench, issues, taps) = alert_bench().await;
    let no_mute = |config: String| {
        let off = config.replace("mute_reaction = true", "mute_reaction = false");
        assert_ne!(off, config);
        off
    };
    let mut polls = bench.start_configured(issues.clone(), no_mute).await;
    issues.set(&[degraded()]);
    bench.poll(&mut polls, LATER).await;
    assert_eq!(sends(&bench, 0).await, [post(DEGRADED)]);
    taps.give("$sent-1", ADMIN, "🔕", Duration::hours(1));
    sent_ago(&polls, 25).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 1).await,
        [in_thread(
            "$sent-1",
            &format!("🔁 **Still active**\n{DEGRADED}")
        )]
    );
    // the server was not asked
    assert!(bench.server.requests_to("/relations/").await.is_empty());
}

/// The state file with alert messages, as the image before this one reads it (its `State`,
/// copied): it loads, and what it knows is as it was.
#[tokio::test]
async fn the_image_before_reads_the_state_file_with_alert_messages() {
    #[derive(serde::Deserialize)]
    #[allow(dead_code)]
    struct StateBefore {
        #[serde(default)]
        last_alert_sent: std::collections::HashMap<String, chrono::DateTime<Utc>>,
        #[serde(default)]
        resolved_since: std::collections::HashMap<String, chrono::DateTime<Utc>>,
        #[serde(default)]
        parity_action: Option<String>,
        #[serde(default)]
        last_daily_report: Option<chrono::NaiveDate>,
        #[serde(default)]
        last_weekly_report: Option<u32>,
        #[serde(default)]
        prometheus_failures: u32,
        #[serde(default)]
        parity_syncing: bool,
        #[serde(default)]
        backups_ok: std::collections::HashSet<String>,
        #[serde(default)]
        backups_initialized: bool,
    }
    let (bench, issues, _) = alert_bench().await;
    let mut polls = bench.start_with(issues.clone()).await;
    issues.set(&[memory(91), degraded()]);
    bench.poll(&mut polls, LATER).await;
    issues.set(&[memory(91)]);
    bench.poll(&mut polls, LATER).await;
    let raw = std::fs::read_to_string(bench.store.join("state.json")).unwrap();
    let saved: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(saved["alert_messages"][0]["event"], "$sent-1");
    let before: StateBefore = serde_json::from_str(&raw).unwrap();
    assert_eq!(before.last_alert_sent.len(), 2);
    assert!(before.resolved_since.contains_key("array_degraded"));
    assert_eq!(
        before.last_daily_report,
        chrono::NaiveDate::from_ymd_opt(2026, 12, 1)
    );
    assert!(before.backups_initialized);
}

/// A state file as the image of `tracked-messages` (808b7fd) writes it: an alert message out,
/// with its 🔕 button, a repeat in its thread, a host issue and a Prometheus alert on it.
const STATE_BEFORE: &str = include_str!("../tests/fixtures/state-tracked-messages.json");

/// The fixture is that image's format: read and written again, nothing changes.
#[test]
fn the_state_fixture_is_the_format_of_the_image_before() {
    let state: crate::state::State = serde_json::from_str(STATE_BEFORE).unwrap();
    let written = serde_json::to_value(&state).unwrap();
    let fixture: Value = serde_json::from_str(STATE_BEFORE).unwrap();
    assert_eq!(written, fixture);
}

/// A message the image before posted is repeated, edited and resolved by this one, its lines
/// reading as they did.
#[tokio::test]
async fn a_message_of_the_image_before_is_repeated_and_resolved_as_it_reads() {
    let (bench, issues, _) = alert_bench().await;
    std::fs::write(bench.store.join("state.json"), STATE_BEFORE).unwrap();
    let mut polls = bench.start_with(issues.clone()).await;
    // the host issue still there, its cooldown over: a repeat in the old message's thread;
    // the Prometheus alert is gone (no Prometheus configured): nothing yet
    issues.set(&[degraded()]);
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 0).await,
        [in_thread(
            "$old-1",
            &format!("🔁 **Still active**\n{DEGRADED}")
        )]
    );
    // gone for the grace: the old message edited as the image before edited it
    lasted(&polls, Duration::minutes(180), Duration::minutes(91)).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 1).await,
        [edit(
            "$old-1",
            &format!(
                "{DEGRADED}\n✅ **NAS**: sw-example does not answer: sw-example (192.0.2.10) has not answered a ping for 3 minutes. (resolved after 1h 29m)"
            )
        )]
    );
    // the host issue gone too: the last line resolved, the old button taken back
    issues.set(&[]);
    bench.poll(&mut polls, LATER).await;
    gone(&polls, Duration::minutes(120)).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 2).await,
        [
            edit(
                "$old-1",
                "✅ **NAS**: Array degraded (resolved after 2h 0m)\n✅ **NAS**: sw-example does not answer: sw-example (192.0.2.10) has not answered a ping for 3 minutes. (resolved after 1h 29m)"
            ),
            taken_back("$old-2")
        ]
    );
}

// ── What `!health alerts` answers ───────────────────────────────────────────────

/// The answer to `!health alerts` now.
async fn alerts_answer(polls: &Polls) -> String {
    crate::commands::handle(polls.context(), crate::commands::Sub::Alerts)
        .await
        .unwrap()
        .unwrap()
}

/// The alerts were last sent two hours and half a minute ago: 1319 minutes of their cooldown
/// (a day in the example config) are left.
async fn sent_two_hours_ago(polls: &Polls) {
    let at = Utc::now() - Duration::hours(2) - Duration::seconds(30);
    polls
        .context()
        .state
        .change(|state| {
            for sent in state.last_alert_sent.values_mut() {
                *sent = at;
            }
        })
        .await
        .unwrap();
}

/// The entries of an answer (a `•` line and the lines under it), in any order: the alerts come
/// in the order of a map.
fn entries(answer: &str) -> (String, std::collections::BTreeSet<String>) {
    let mut lines = answer.lines();
    let head = lines.next().unwrap_or_default().to_owned();
    let mut entries = Vec::new();
    for line in lines {
        if line.starts_with('•') || entries.is_empty() {
            entries.push(line.to_owned());
        } else {
            let last: &mut String = entries.last_mut().unwrap();
            last.push('\n');
            last.push_str(line);
        }
    }
    (head, entries.into_iter().collect())
}

#[tokio::test]
async fn the_alerts_command_without_an_alert_says_so() {
    let (bench, issues, _) = alert_bench().await;
    let mut polls = bench.start_with(issues.clone()).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(alerts_answer(&polls).await, "✅ No active alerts.");
}

#[tokio::test]
async fn the_alerts_command_lists_an_alert_with_the_rest_of_its_cooldown() {
    let (bench, issues, _) = alert_bench().await;
    let mut polls = bench.start_with(issues.clone()).await;
    issues.set(&[degraded()]);
    bench.poll(&mut polls, LATER).await;
    sent_two_hours_ago(&polls).await;
    assert_eq!(
        alerts_answer(&polls).await,
        "🔕 **Muted alerts**\n• Array degraded\n  ⏳ again in 1319 min"
    );
    // its cooldown over: none
    sent_ago(&polls, 25).await;
    assert_eq!(alerts_answer(&polls).await, "✅ No muted alerts.");
}

#[tokio::test]
async fn the_alerts_command_lists_each_alert_of_a_bundled_message() {
    let (bench, issues, _) = alert_bench().await;
    let mut polls = bench.start_with(issues.clone()).await;
    issues.set(&[memory(91), degraded()]);
    bench.poll(&mut polls, LATER).await;
    sent_two_hours_ago(&polls).await;
    assert_eq!(
        entries(&alerts_answer(&polls).await),
        (
            "🔕 **Muted alerts**".to_owned(),
            [
                "• Array degraded\n  ⏳ again in 1319 min".to_owned(),
                "• High memory usage\n  ⏳ again in 1319 min".to_owned(),
            ]
            .into()
        )
    );
}

/// The line of an alert acknowledged by a 🔕 given at `given` (in the bot's zone, Berlin here).
fn muted_line(polls: &Polls, given: chrono::DateTime<Utc>) -> String {
    let until = given + crate::alerts::ACKNOWLEDGED_FOR;
    format!(
        "  🔕 acknowledged until {}, sooner if it gets worse",
        polls.context().zone.local(until).format("%a %d %b %H:%M")
    )
}

/// The answer to `!health alerts` with a 🔕 that was given `ago` when it was asked: `expect`
/// made from that time (either side of the question, should a minute turn meanwhile).
async fn alerts_answer_muted(
    polls: &Polls,
    ago: Duration,
    expect: impl Fn(String) -> String,
) -> (String, [String; 2]) {
    let before = Utc::now() - ago;
    let answer = alerts_answer(polls).await;
    let after = Utc::now() - ago;
    (
        answer,
        [
            expect(muted_line(polls, before)),
            expect(muted_line(polls, after)),
        ],
    )
}

#[tokio::test]
async fn the_alerts_command_shows_until_when_an_admins_mute_holds_in_the_bots_zone() {
    let (bench, issues, taps) = alert_bench().await;
    let mut polls = bench.start_with(issues.clone()).await;
    issues.set(&[degraded()]);
    bench.poll(&mut polls, LATER).await;
    sent_two_hours_ago(&polls).await;
    taps.give("$sent-1", ADMIN, "🔕\u{fe0f}", Duration::hours(1));
    // someone who is no admin, and the bot's own button: not counted, as for the repeats
    taps.give("$sent-1", ALICE, "🔕", Duration::minutes(5));
    taps.give("$sent-1", BOT_USER, "🔕", Duration::minutes(1));
    // acknowledged: when it comes again is no longer the question
    let (answer, expected) = alerts_answer_muted(&polls, Duration::hours(1), |muted| {
        format!("🔕 **Muted alerts**\n• Array degraded\n{muted}")
    })
    .await;
    assert!(
        expected.contains(&answer),
        "{answer:?} is none of {expected:?}"
    );
    // its cooldown over, still acknowledged: listed
    sent_ago(&polls, 25).await;
    let (answer, expected) = alerts_answer_muted(&polls, Duration::hours(1), |muted| {
        format!("🔕 **Muted alerts**\n• Array degraded\n{muted}")
    })
    .await;
    assert!(
        expected.contains(&answer),
        "{answer:?} is none of {expected:?}"
    );
    // the 🔕 taken back: as before
    taps.take_back();
    assert_eq!(alerts_answer(&polls).await, "✅ No muted alerts.");
    // a 🔕 older than 30 days: over
    taps.give(
        "$sent-1",
        ADMIN,
        "🔕",
        Duration::days(30) + Duration::minutes(1),
    );
    assert_eq!(alerts_answer(&polls).await, "✅ No muted alerts.");
}

#[tokio::test]
async fn the_alerts_command_shows_the_mute_of_each_message_on_its_alerts_only() {
    let (bench, issues, taps) = alert_bench().await;
    let mut polls = bench.start_with(issues.clone()).await;
    issues.set(&[degraded()]);
    bench.poll(&mut polls, LATER).await;
    issues.set(&[degraded(), memory(91)]);
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 2).await,
        [post(MEMORY), button("$sent-3")],
        "a message of its own"
    );
    sent_two_hours_ago(&polls).await;
    taps.give("$sent-1", ADMIN, "🔕", Duration::hours(1));
    let before = Utc::now() - Duration::hours(1);
    let answer = alerts_answer(&polls).await;
    let after = Utc::now() - Duration::hours(1);
    let (head, got) = entries(&answer);
    assert_eq!(head, "🔕 **Muted alerts**");
    let expected = |muted: String| -> std::collections::BTreeSet<String> {
        [
            format!("• Array degraded\n{muted}"),
            "• High memory usage\n  ⏳ again in 1319 min".to_owned(),
        ]
        .into()
    };
    assert!(
        got == expected(muted_line(&polls, before)) || got == expected(muted_line(&polls, after)),
        "{answer}"
    );
}

#[tokio::test]
async fn the_alerts_command_says_when_the_server_cannot_tell_about_the_mutes() {
    mxbot_common::testing::quick_retries();
    let (bench, issues, taps) = alert_bench().await;
    let away = bench.server.away().await;
    let mut polls = bench.start_with(issues.clone()).await;
    issues.set(&[degraded()]);
    bench.poll(&mut polls, LATER).await;
    sent_two_hours_ago(&polls).await;
    taps.give("$sent-1", ADMIN, "🔕", Duration::hours(1));
    away.set(true);
    assert_eq!(
        alerts_answer(&polls).await,
        "🔕 **Muted alerts**\n• Array degraded\n  ⏳ again in 1319 min\n\
         ⚠️ Could not read the 🔕 acknowledgements just now."
    );
    // nothing it could guess from: as before, and the line
    sent_ago(&polls, 25).await;
    assert_eq!(
        alerts_answer(&polls).await,
        "✅ No muted alerts.\n⚠️ Could not read the 🔕 acknowledgements just now."
    );
}

#[tokio::test]
async fn the_alerts_command_does_not_wait_long_for_a_server_that_does_not_answer() {
    let (bench, issues, _) = alert_bench().await;
    let mut polls = bench.start_with(issues.clone()).await;
    issues.set(&[degraded()]);
    bench.poll(&mut polls, LATER).await;
    sent_two_hours_ago(&polls).await;
    Mock::given(path_regex(r"/relations/"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"chunk": []}))
                .set_delay(std::time::Duration::from_secs(120)),
        )
        .with_priority(1)
        .mount(bench.server.server().server())
        .await;
    let started = std::time::Instant::now();
    let answer = tokio::time::timeout(std::time::Duration::from_secs(30), alerts_answer(&polls))
        .await
        .expect("the command hangs");
    assert!(started.elapsed() < std::time::Duration::from_secs(10));
    assert_eq!(
        answer,
        "🔕 **Muted alerts**\n• Array degraded\n  ⏳ again in 1319 min\n\
         ⚠️ Could not read the 🔕 acknowledgements just now."
    );
}

#[tokio::test]
async fn switched_off_the_alerts_command_asks_nothing_about_mutes() {
    let (bench, issues, taps) = alert_bench().await;
    let no_mute = |config: String| {
        let off = config.replace("mute_reaction = true", "mute_reaction = false");
        assert_ne!(off, config);
        off
    };
    let mut polls = bench.start_configured(issues.clone(), no_mute).await;
    issues.set(&[degraded()]);
    bench.poll(&mut polls, LATER).await;
    sent_two_hours_ago(&polls).await;
    taps.give("$sent-1", ADMIN, "🔕", Duration::hours(1));
    assert_eq!(
        alerts_answer(&polls).await,
        "🔕 **Muted alerts**\n• Array degraded\n  ⏳ again in 1319 min"
    );
    assert!(bench.server.requests_to("/relations/").await.is_empty());
}

// ── Prometheus' alerts with their annotations ───────────────────────────────────

/// A Prometheus on 127.0.0.1 that answers `/api/v1/alerts` with what the test sets (`None`:
/// it answers HTTP 503).
#[derive(Clone)]
pub(crate) struct FakePrometheus {
    answer: Arc<Mutex<Option<String>>>,
    pub(crate) port: u16,
}

impl FakePrometheus {
    pub(crate) async fn start() -> Self {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let answer: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(Some(alerts_json(&[]))));
        let serving = answer.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut s, _)) = listener.accept().await else {
                    return;
                };
                let mut buf = [0u8; 2048];
                let _ = s.read(&mut buf).await;
                let reply = match serving.lock().unwrap().clone() {
                    Some(body) => {
                        format!("HTTP/1.0 200 OK\r\nContent-Type: application/json\r\n\r\n{body}")
                    }
                    None => "HTTP/1.0 503 Service Unavailable\r\n\r\n".to_owned(),
                };
                let _ = s.write_all(reply.as_bytes()).await;
            }
        });
        Self { answer, port }
    }

    /// From now on it answers with the fixture's alerts named `names`.
    pub(crate) fn firing(&self, names: &[&str]) {
        *self.answer.lock().unwrap() = Some(alerts_json(names));
    }

    /// From now on it answers with these alerts (JSON objects as the API has them).
    pub(crate) fn firing_raw(&self, alerts: Vec<Value>) {
        let body = json!({"status": "success", "data": {"alerts": alerts}});
        *self.answer.lock().unwrap() = Some(body.to_string());
    }

    /// From now on it fails.
    pub(crate) fn down(&self) {
        *self.answer.lock().unwrap() = None;
    }

    /// The example config pointed at it, with Grafana links.
    pub(crate) fn config(&self) -> impl FnOnce(String) -> String {
        let port = self.port;
        move |config: String| {
            format!(
                "{config}\n[prometheus]\nurl = \"http://127.0.0.1:{port}\"\n\n\
                 [links]\ngrafana_url = \"https://grafana.example.org\"\n"
            )
        }
    }
}

/// The fixture's alert named `name` (tests/fixtures/prometheus-alerts.json).
pub(crate) fn fixture_alert(name: &str) -> Value {
    let json: Value =
        serde_json::from_str(include_str!("../tests/fixtures/prometheus-alerts.json")).unwrap();
    json["data"]["alerts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["labels"]["alertname"] == name)
        .cloned()
        .unwrap_or_else(|| panic!("no {name} in the fixture"))
}

fn alerts_json(names: &[&str]) -> String {
    let alerts: Vec<Value> = names.iter().map(|name| fixture_alert(name)).collect();
    json!({"status": "success", "data": {"alerts": alerts}}).to_string()
}

const WIKI: &str = "🔴 **NAS**: wiki does not answer: for 5 minutes";

/// "since …" of an alert active since `active_at`, on the first alert message as raised now.
fn since(polls: &Polls, active_at: &str) -> String {
    let raised = polls.context().state.read(|s| s.alert_messages[0].raised);
    let label =
        crate::alerts::since_label(active_at.parse().unwrap(), raised, polls.context().zone);
    format!("since {label}")
}

const AP_SINCE: &str = "2026-12-01T13:32:10.123456789Z";
const AP_HEAD: &str = "🟡 **ap-example**: uplink at 100 Mbit/s instead of 1 Gbit/s";
const AP_LINES: &str = "Every client of this access point shares that link. Connected to sw-example port 7.\n\
    Possible causes: a cable or plug with a broken wire pair; the switch port negotiated down after a re-plug.\n\
    Next: re-seat or swap the patch cable, then check that the link is back at 1 Gbit/s.\n\
    📈 [Wi-Fi: this access point](https://grafana.example.org/d/house-wifi/wi-fi?var-ap=ap-example&from=1796128330123&to=now)";

/// An alert with a subject reads as plan section 6 shows it; one without reads as before; an
/// `info` alert is no message; resolved, the subject's line is one line again; a repeat is
/// its headline.
#[tokio::test]
async fn prometheus_alerts_read_with_their_subject_and_info_is_no_message() {
    let (bench, issues, _) = alert_bench().await;
    let prometheus = FakePrometheus::start().await;
    let mut polls = bench
        .start_configured(issues.clone(), prometheus.config())
        .await;
    prometheus.firing(&["ApUplinkDowngraded", "ServiceDown", "Watchdog"]);
    bench.poll(&mut polls, LATER).await;
    // activeAt is 1 December, the message today: the day is named
    assert_eq!(
        sends(&bench, 0).await,
        [
            post(&format!(
                "{WIKI}\n\n{AP_HEAD}, {}\n{AP_LINES}",
                since(&polls, AP_SINCE)
            )),
            button("$sent-1")
        ]
    );
    // the access point's alert gone for the grace: its line resolved, one line
    prometheus.firing(&["ServiceDown", "Watchdog"]);
    bench.poll(&mut polls, LATER).await;
    lasted(&polls, Duration::minutes(180), Duration::minutes(91)).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 2).await,
        [edit(
            "$sent-1",
            &format!("{WIKI}\n✅ **ap-example**: uplink at 100 Mbit/s instead of 1 Gbit/s (resolved after 1h 29m)")
        )]
    );
    // the info alert was never recorded, so it is in no list either
    assert!(!bench.saved()["last_alert_sent"]
        .as_object()
        .unwrap()
        .keys()
        .any(|code| code.starts_with("prometheus:Watchdog")));
}

/// A repeat of an alert with a subject: its headline as it reads now.
#[tokio::test]
async fn a_repeat_of_an_alert_with_a_subject_is_its_headline_now() {
    let (bench, issues, _) = alert_bench().await;
    let prometheus = FakePrometheus::start().await;
    let mut polls = bench
        .start_configured(issues.clone(), prometheus.config())
        .await;
    prometheus.firing(&["ApUplinkDowngraded"]);
    bench.poll(&mut polls, LATER).await;
    let mut now = fixture_alert("ApUplinkDowngraded");
    now["annotations"]["summary"] = json!("uplink at 10 Mbit/s instead of 1 Gbit/s");
    prometheus.firing_raw(vec![now]);
    sent_ago(&polls, 25).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 2).await,
        [in_thread(
            "$sent-1",
            "🔁 **Still active**\n🟡 **ap-example**: uplink at 10 Mbit/s instead of 1 Gbit/s"
        )]
    );
}

// ── The Watchdog ────────────────────────────────────────────────────────────────

/// The last fresh Watchdog was seen `minutes` ago.
async fn watchdog_seen_ago(polls: &Polls, minutes: i64) {
    let at = Utc::now() - Duration::minutes(minutes);
    polls
        .context()
        .state
        .change(|state| state.watchdog_seen = Some(at))
        .await
        .unwrap();
}

/// The fixture's Watchdog as `vector(time())` writes it, evaluated `ago`.
fn watchdog_evaluated(ago: Duration) -> Value {
    let mut watchdog = fixture_alert("Watchdog");
    let at = (Utc::now() - ago).timestamp() as f64;
    watchdog["value"] = json!(format!("{at:e}"));
    watchdog
}

const NOT_EVALUATING: &str = "🟡 **NAS**: Prometheus answers but evaluates no rules: its Watchdog alert has been missing or old for 6 minutes. Its alerts are held as they were (none is shown as resolved) until it is back.";

/// Plan 6.7: the Watchdog is never a line; once seen, an answer without it resolves nothing
/// (an empty answer is not "all clear"), and five minutes of that are reported; back, all is
/// as usual.
#[tokio::test]
async fn the_watchdog_is_never_shown_and_its_absence_holds_the_alerts_and_is_reported() {
    let (bench, issues, _) = alert_bench().await;
    let prometheus = FakePrometheus::start().await;
    let mut polls = bench
        .start_configured(issues.clone(), prometheus.config())
        .await;
    prometheus.firing(&["ServiceDown", "Watchdog"]);
    bench.poll(&mut polls, LATER).await;
    assert_eq!(sends(&bench, 0).await, [post(WIKI), button("$sent-1")]);
    // Prometheus answers, evaluating nothing: no alert at all
    prometheus.firing(&[]);
    bench.poll(&mut polls, LATER).await;
    gone_past_grace(&polls).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 2).await,
        [],
        "nothing resolved, nothing said yet"
    );
    watchdog_seen_ago(&polls, 6).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 2).await,
        [post(NOT_EVALUATING), button("$sent-3")]
    );
    // an old evaluation is as good as none
    prometheus.firing_raw(vec![watchdog_evaluated(Duration::minutes(10))]);
    lasted(&polls, Duration::minutes(180), Duration::minutes(91)).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(sends(&bench, 4).await, []);
    // evaluating again, the wiki fine meanwhile: both resolved after the grace
    prometheus.firing_raw(vec![watchdog_evaluated(Duration::seconds(20))]);
    bench.poll(&mut polls, LATER).await;
    lasted(&polls, Duration::minutes(180), Duration::minutes(91)).await;
    bench.poll(&mut polls, LATER).await;
    let after = sends(&bench, 4).await;
    assert!(
        after.contains(&edit(
            "$sent-1",
            "✅ **NAS**: wiki does not answer: for 5 minutes (resolved after 1h 29m)"
        )),
        "{after:?}"
    );
    assert!(
        after
            .iter()
            .any(|(_, rel, target, body)| rel.as_deref() == Some("m.replace")
                && target.as_deref() == Some("$sent-3")
                && body.starts_with("✅ **NAS**: Prometheus answers but evaluates no rules")),
        "{after:?}"
    );
}

/// Before a Watchdog was ever seen (its rule not deployed yet), an answer without one is
/// trusted as before.
#[tokio::test]
async fn before_a_watchdog_was_seen_an_empty_answer_resolves_as_before() {
    let (bench, issues, _) = alert_bench().await;
    let prometheus = FakePrometheus::start().await;
    let mut polls = bench
        .start_configured(issues.clone(), prometheus.config())
        .await;
    prometheus.firing(&["ServiceDown"]);
    bench.poll(&mut polls, LATER).await;
    prometheus.firing(&[]);
    bench.poll(&mut polls, LATER).await;
    lasted(&polls, Duration::minutes(180), Duration::minutes(91)).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 2).await,
        [
            edit(
                "$sent-1",
                "✅ **NAS**: wiki does not answer: for 5 minutes (resolved after 1h 29m)"
            ),
            taken_back("$sent-2"),
            in_thread(
                "$sent-1",
                "✅ **NAS**: wiki does not answer: for 5 minutes (resolved after 1h 29m)"
            )
        ]
    );
    assert_eq!(bench.saved().get("watchdog_seen"), None);
}

// ── Events and settle ───────────────────────────────────────────────────────────

/// The fixture's Watchdog, firing since `ago` (Prometheus started then).
fn watchdog_since(ago: Duration) -> Value {
    let mut watchdog = fixture_alert("Watchdog");
    watchdog["activeAt"] = json!((Utc::now() - ago).to_rfc3339());
    watchdog
}

/// Plan 6.5: a `kind: event` alert (a restart) is shown once, without a 🔕 (it never
/// repeats), never repeated, never edited to resolved; once over, the next is a new message.
#[tokio::test]
async fn an_event_is_shown_once_never_repeated_and_never_resolved() {
    let (bench, issues, _) = alert_bench().await;
    let prometheus = FakePrometheus::start().await;
    let mut polls = bench
        .start_configured(issues.clone(), prometheus.config())
        .await;
    prometheus.firing(&["SwitchRestarted", "Watchdog"]);
    bench.poll(&mut polls, LATER).await;
    let restarted = format!(
        "🟡 **sw-example**: sw-example has restarted, {}\n\
         sw-example has been up for 3m only.",
        since(&polls, "2026-12-01T13:40:00Z")
    );
    assert_eq!(sends(&bench, 0).await, [post(&restarted)]);
    sent_ago(&polls, 25).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(sends(&bench, 1).await, [], "never repeated");
    prometheus.firing(&["Watchdog"]);
    bench.poll(&mut polls, LATER).await;
    lasted(&polls, Duration::minutes(180), Duration::minutes(91)).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(sends(&bench, 1).await, [], "never edited to resolved");
    assert!(bench.saved()["last_alert_sent"]
        .as_object()
        .unwrap()
        .is_empty());
    prometheus.firing(&["SwitchRestarted", "Watchdog"]);
    bench.poll(&mut polls, LATER).await;
    assert_eq!(sends(&bench, 1).await, [post(&restarted)]);
}

/// Plan 6.5: each alert is resolved after its own `settle` (the default grace without one).
#[tokio::test]
async fn each_alert_settles_after_its_own_time() {
    let (bench, issues, _) = alert_bench().await;
    let prometheus = FakePrometheus::start().await;
    let mut polls = bench
        .start_configured(issues.clone(), prometheus.config())
        .await;
    let mut wiki = fixture_alert("ServiceDown");
    wiki["annotations"]["settle"] = json!("5m");
    prometheus.firing_raw(vec![
        wiki,
        fixture_alert("ApUplinkDowngraded"),
        fixture_alert("Watchdog"),
    ]);
    bench.poll(&mut polls, LATER).await;
    prometheus.firing(&["Watchdog"]);
    bench.poll(&mut polls, LATER).await;
    // gone for 6 minutes: past 5m, not past the access point's 30m
    lasted(&polls, Duration::minutes(180), Duration::minutes(6)).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 2).await,
        [
            edit(
                "$sent-1",
                &format!(
                    "✅ **NAS**: wiki does not answer: for 5 minutes (resolved after 2h 54m)\n\n\
                 {AP_HEAD}, {}\n{AP_LINES}",
                    since(&polls, AP_SINCE)
                )
            ),
            in_thread(
                "$sent-1",
                "✅ **NAS**: wiki does not answer: for 5 minutes (resolved after 2h 54m)"
            )
        ]
    );
}

/// For 15 minutes after Prometheus started (its Watchdog's activeAt) an alert that is gone
/// is held: one with a `for:` is pending again, not over.
#[tokio::test]
async fn after_prometheus_restarted_nothing_ends_for_a_while() {
    let (bench, issues, _) = alert_bench().await;
    let prometheus = FakePrometheus::start().await;
    let mut polls = bench
        .start_configured(issues.clone(), prometheus.config())
        .await;
    prometheus.firing(&["ServiceDown", "Watchdog"]);
    bench.poll(&mut polls, LATER).await;
    prometheus.firing_raw(vec![watchdog_since(Duration::minutes(5))]);
    bench.poll(&mut polls, LATER).await;
    gone_past_grace(&polls).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(sends(&bench, 2).await, []);
    prometheus.firing_raw(vec![watchdog_since(Duration::minutes(16))]);
    bench.poll(&mut polls, LATER).await;
    lasted(&polls, Duration::minutes(180), Duration::minutes(91)).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 2).await,
        [
            edit(
                "$sent-1",
                "✅ **NAS**: wiki does not answer: for 5 minutes (resolved after 1h 29m)"
            ),
            taken_back("$sent-2"),
            in_thread(
                "$sent-1",
                "✅ **NAS**: wiki does not answer: for 5 minutes (resolved after 1h 29m)"
            )
        ]
    );
}

// ── blinds ──────────────────────────────────────────────────────────────────────

/// `SwitchSNMPDown` for sw-example as M5 annotates it: it blinds the switch's group.
fn snmp_down() -> Value {
    json!({
        "labels": {"alertname": "SwitchSNMPDown", "severity": "warning", "instance": "192.0.2.10",
                   "job": "switches_snmp", "switch": "sw-example"},
        "annotations": {"summary": "sw-example does not answer SNMP",
                        "description": "No SNMP answer from sw-example for 15 minutes.",
                        "subject": "sw-example", "group": "switch/sw-example", "kind": "state",
                        "settle": "30m", "blinds": "switch/sw-example"},
        "state": "firing", "activeAt": "2026-12-01T13:45:00Z", "value": "0e+00"
    })
}

/// Plan 6.4 and scenario 4: while a data-source alert fires, the alerts of the group it blinds
/// are held as they were, not resolved (their data is missing, the fault need not be gone);
/// once it is over, they resolve as usual. Other groups are not held.
#[tokio::test]
async fn a_blinded_groups_alerts_are_held_not_resolved() {
    let (bench, issues, _) = alert_bench().await;
    let prometheus = FakePrometheus::start().await;
    let mut polls = bench
        .start_configured(issues.clone(), prometheus.config())
        .await;
    prometheus.firing(&["SwitchPortInErrors", "ApUplinkDowngraded", "Watchdog"]);
    bench.poll(&mut polls, LATER).await;
    let raised = sent_since(&bench, 0).await.len();
    // the switch's SNMP is gone: its port alert vanishes with its data, and the access point's
    // alert ends for real
    prometheus.firing_raw(vec![snmp_down(), fixture_alert("Watchdog")]);
    bench.poll(&mut polls, LATER).await;
    gone_past_grace(&polls).await;
    bench.poll(&mut polls, LATER).await;
    let saved = bench.saved();
    let alerted = saved["last_alert_sent"].as_object().unwrap();
    assert!(alerted
        .keys()
        .any(|c| c.starts_with("prometheus:SwitchPortInErrors:")));
    assert!(!alerted
        .keys()
        .any(|c| c.starts_with("prometheus:ApUplinkDowngraded:")));
    let edits: Vec<What> = sends(&bench, raised).await;
    assert!(
        edits
            .iter()
            .all(|(_, _, _, body)| !body.contains("✅ **sw-example port")),
        "{edits:?}"
    );
    // SNMP back, the port fine: resolved after the grace
    prometheus.firing(&["Watchdog"]);
    bench.poll(&mut polls, LATER).await;
    gone_past_grace(&polls).await;
    bench.poll(&mut polls, LATER).await;
    assert!(!bench.saved()["last_alert_sent"]
        .as_object()
        .unwrap()
        .keys()
        .any(|c| c.starts_with("prometheus:SwitchPortInErrors:")));
    let edits = sends(&bench, raised).await;
    assert!(
        edits
            .iter()
            .any(|(_, _, _, body)| body.contains("✅ **sw-example port GigabitEthernet1/0/7**")),
        "{edits:?}"
    );
}

// ── Grouping ────────────────────────────────────────────────────────────────────

/// A critical alert with a subject, group and parent (placeholder names).
fn grouped(name: &str, subject: &str, summary: &str, group: &str, parent: &str) -> Value {
    json!({
        "labels": {"alertname": name, "severity": "critical", "device": subject},
        "annotations": {"summary": summary, "subject": subject, "group": group,
                        "parent": parent, "kind": "state", "settle": "5m"},
        "state": "firing", "activeAt": "2026-12-01T13:45:00Z", "value": "1e+00"
    })
}

/// Plan 6.3 and scenario 5: an alert whose group or parent has an open message joins it as a
/// further line (a quiet edit and a notice in its thread), not a message of its own; an alert
/// of no open group is a new message.
#[tokio::test]
async fn an_alert_of_an_open_group_or_its_parent_joins_that_message() {
    let (bench, issues, _) = alert_bench().await;
    let prometheus = FakePrometheus::start().await;
    let mut polls = bench
        .start_configured(issues.clone(), prometheus.config())
        .await;
    let switch_down = grouped(
        "SwitchDown",
        "sw-example",
        "does not answer pings",
        "switch/sw-example",
        "",
    );
    prometheus.firing_raw(vec![switch_down.clone(), fixture_alert("Watchdog")]);
    bench.poll(&mut polls, LATER).await;
    let at = since(&polls, "2026-12-01T13:45:00Z");
    let switch_line = format!("🔴 **sw-example**: does not answer pings, {at}");
    assert_eq!(
        sends(&bench, 0).await,
        [post(&switch_line), button("$sent-1")]
    );
    let ap_down = grouped(
        "ApDown",
        "ap-example",
        "is not connected to the controller",
        "ap/ap-example",
        "switch/sw-example",
    );
    prometheus.firing_raw(vec![
        switch_down,
        ap_down,
        fixture_alert("ServiceDown"),
        fixture_alert("Watchdog"),
    ]);
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 2).await,
        [
            edit(
                "$sent-1",
                &format!(
                    "{switch_line}\n🔴 **ap-example**: is not connected to the controller, {at}"
                )
            ),
            in_thread(
                "$sent-1",
                "➕ **Joined this alert**\n🔴 **ap-example**: is not connected to the controller"
            ),
            post(WIKI),
            button("$sent-5"),
        ]
    );
    let sent = sent_since(&bench, 2).await;
    assert_eq!(
        sent[0].content["m.mentions"],
        json!({}),
        "the edit is quiet"
    );
    assert_eq!(sent[1].content["msgtype"], "m.notice", "the note is quiet");
    // nothing new in the next round
    bench.poll(&mut polls, LATER).await;
    assert_eq!(sent_since(&bench, 6).await.len(), 0);
}

// ── Quiet ───────────────────────────────────────────────────────────────────────

async fn command(polls: &Polls, sub: crate::commands::Sub) -> String {
    crate::commands::handle(polls.context(), sub)
        .await
        .unwrap()
        .unwrap()
}

fn quiet(rest: &str) -> crate::commands::Sub {
    crate::commands::Sub::Quiet(rest.to_owned())
}

/// The quiet's time `at` as its message shows it.
fn quiet_at(polls: &Polls, at: chrono::DateTime<Utc>) -> String {
    let started = polls.context().state.read(|s| s.quiets[0].started);
    crate::alerts::quiet_time(at, started, polls.context().zone)
}

/// Scenario 7: a planned restart inside `!health quiet`: one held line on the quiet's message,
/// nothing else; an alert of another group is raised as usual; at the end nothing is raised.
#[tokio::test]
async fn a_planned_restart_inside_a_quiet_is_one_held_line_and_nothing_else() {
    let (bench, issues, _) = alert_bench().await;
    let prometheus = FakePrometheus::start().await;
    let mut polls = bench
        .start_configured(issues.clone(), prometheus.config())
        .await;
    prometheus.firing(&["Watchdog"]);
    bench.poll(&mut polls, LATER).await;
    let answer = command(&polls, quiet("switch/sw-example 1h restart")).await;
    assert!(answer.starts_with("🔧 Quiet until "), "{answer}");
    assert!(
        answer.contains("for switch/sw-example: its new alerts are held"),
        "{answer}"
    );
    let until = polls.context().state.read(|s| s.quiets[0].until);
    let head = format!(
        "🔧 **Quiet until {}**: switch/sw-example (restart)",
        quiet_at(&polls, until)
    );
    assert_eq!(
        sends(&bench, 0).await,
        [post(&format!("{head} · no alert held"))]
    );
    assert_eq!(
        sent_since(&bench, 0).await[0].content["msgtype"],
        "m.notice"
    );
    prometheus.firing(&["SwitchRestarted", "ServiceDown", "Watchdog"]);
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 1).await,
        [
            edit(
                "$sent-1",
                &format!("{head} · 1 alert held\n🟡 **sw-example**: sw-example has restarted")
            ),
            post(WIKI),
            button("$sent-3"),
        ]
    );
    // the restart is over
    prometheus.firing(&["ServiceDown", "Watchdog"]);
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 4).await,
        [edit(
            "$sent-1",
            &format!("{head} · 1 alert held, 0 still active")
        )]
    );
    // ended early: nothing raised
    command(&polls, quiet("off")).await;
    bench.poll(&mut polls, LATER).await;
    let ended = polls.context().state.read(|s| s.quiets[0].ended.unwrap());
    assert_eq!(
        sends(&bench, 5).await,
        [edit(
            "$sent-1",
            &format!(
                "🔧 **Quiet ended at {}**: switch/sw-example (restart) · 1 alert held, none still active",
                quiet_at(&polls, ended)
            )
        )]
    );
    bench.poll(&mut polls, LATER).await;
    assert_eq!(sent_since(&bench, 6).await.len(), 0);
}

/// An alert held by a quiet and still active at its end is raised then, as usual; a critical
/// alert of another group is never held.
#[tokio::test]
async fn what_a_quiet_held_and_is_still_active_is_raised_at_its_end() {
    let (bench, issues, _) = alert_bench().await;
    let prometheus = FakePrometheus::start().await;
    let mut polls = bench
        .start_configured(issues.clone(), prometheus.config())
        .await;
    prometheus.firing(&["Watchdog"]);
    bench.poll(&mut polls, LATER).await;
    command(&polls, quiet("switch/sw-example 2h")).await;
    let down = grouped(
        "SwitchDown",
        "sw-example",
        "does not answer pings",
        "switch/sw-example",
        "",
    );
    let other = grouped(
        "SwitchDown",
        "sw-other",
        "does not answer pings",
        "switch/sw-other",
        "",
    );
    prometheus.firing_raw(vec![down.clone(), other, fixture_alert("Watchdog")]);
    bench.poll(&mut polls, LATER).await;
    let sent = sends(&bench, 1).await;
    assert_eq!(sent.len(), 3, "{sent:?}");
    assert_eq!(
        sent[1].3,
        format!(
            "🔴 **sw-other**: does not answer pings, {}",
            since(&polls, "2026-12-01T13:45:00Z")
        )
    );
    // the quiet's time is up
    polls
        .context()
        .state
        .change(|s| s.quiets[0].until = Utc::now() - Duration::minutes(1))
        .await
        .unwrap();
    prometheus.firing_raw(vec![down, fixture_alert("Watchdog")]);
    bench.poll(&mut polls, LATER).await;
    let sent = sends(&bench, 4).await;
    assert!(sent[0].3.starts_with("🔧 **Quiet ended at "), "{sent:?}");
    assert!(
        sent[0]
            .3
            .ends_with("switch/sw-example · 1 alert held, 1 still active and raised now"),
        "{sent:?}"
    );
    assert_eq!(sent[1].0, "m.room.message");
    assert!(
        sent[1]
            .3
            .starts_with("🔴 **sw-example**: does not answer pings"),
        "{sent:?}"
    );
}

/// What `!health quiet` refuses or tells.
#[tokio::test]
async fn the_quiet_command_wants_a_group_and_a_duration_and_one_at_a_time() {
    let (bench, issues, _) = alert_bench().await;
    let mut polls = bench.start_with(issues.clone()).await;
    bench.poll(&mut polls, LATER).await;
    for bad in ["", "ap", "ap soon", "ap 30s", "ap 8d"] {
        let answer = command(&polls, quiet(bad)).await;
        assert!(
            answer.starts_with("🔧 !health quiet <group|all>"),
            "{bad}: {answer}"
        );
    }
    assert_eq!(
        command(&polls, quiet("off")).await,
        "🔧 No quiet is running."
    );
    let answer = command(&polls, quiet("all 30m")).await;
    assert!(
        answer.contains("for all: every new alert is held"),
        "{answer}"
    );
    let again = command(&polls, quiet("ap 1h")).await;
    assert!(
        again.starts_with("🔧 A quiet is running already"),
        "{again}"
    );
    let now = command(&polls, quiet("")).await;
    assert!(
        now.starts_with("🔧 Quiet until ") && now.ends_with("for all: 0 held so far."),
        "{now}"
    );
}

// ── The notice of a resolution ──────────────────────────────────────────────────

/// Plan 6.8: besides the quiet edit, a critical alert and one that was repeated get a short
/// notice in the thread when resolved; a warning never repeated gets none.
#[tokio::test]
async fn a_critical_or_repeated_alert_resolved_is_also_a_notice_in_the_thread() {
    let (bench, issues, _) = alert_bench().await;
    let prometheus = FakePrometheus::start().await;
    let mut polls = bench
        .start_configured(issues.clone(), prometheus.config())
        .await;
    prometheus.firing(&["ApUplinkDowngraded", "Watchdog"]);
    bench.poll(&mut polls, LATER).await;
    // not repeated: the edit only
    prometheus.firing(&["Watchdog"]);
    bench.poll(&mut polls, LATER).await;
    lasted(&polls, Duration::minutes(180), Duration::minutes(91)).await;
    bench.poll(&mut polls, LATER).await;
    let resolved =
        "✅ **ap-example**: uplink at 100 Mbit/s instead of 1 Gbit/s (resolved after 1h 29m)";
    assert_eq!(
        sends(&bench, 2).await,
        [edit("$sent-1", resolved), taken_back("$sent-2")]
    );
    // again, repeated once: the edit and a notice
    prometheus.firing(&["ApUplinkDowngraded", "Watchdog"]);
    bench.poll(&mut polls, LATER).await;
    sent_ago(&polls, 25).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 4).await.len(),
        3,
        "a message, its button, a repeat"
    );
    prometheus.firing(&["Watchdog"]);
    bench.poll(&mut polls, LATER).await;
    let message = polls.context().state.read(|s| s.alert_messages.len() - 1);
    polls
        .context()
        .state
        .change(|s| {
            s.alert_messages[message].raised = Utc::now() - Duration::minutes(180);
            for since in s.resolved_since.values_mut() {
                *since = Utc::now() - Duration::minutes(91);
            }
        })
        .await
        .unwrap();
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 7).await,
        [
            edit("$sent-5", resolved),
            taken_back("$sent-6"),
            in_thread("$sent-5", resolved)
        ]
    );
    let notice = &sent_since(&bench, 9).await[0];
    assert_eq!(notice.content["msgtype"], "m.notice");
    assert_eq!(notice.content["m.mentions"], json!({}));
}

// ── 🔕 until resolved (D3), before run E6 ───────────────────────────────────────

/// `mute_until_resolved` (production's config) is read and changes nothing: a 🔕 holds past
/// its 7 days, up to 30, and `!health alerts` says so.
#[tokio::test]
async fn mute_until_resolved_changes_nothing_any_more() {
    let (bench, issues, taps) = alert_bench().await;
    let until_resolved = |config: String| {
        let on = config.replace(
            "# mute_until_resolved = false",
            "mute_until_resolved = true",
        );
        assert_ne!(on, config);
        on.replace("resolved_notice = true", "resolved_notice = false")
    };
    let mut polls = bench.start_configured(issues.clone(), until_resolved).await;
    issues.set(&[degraded()]);
    bench.poll(&mut polls, LATER).await;
    taps.give("$sent-1", ADMIN, "🔕", Duration::days(8));
    sent_ago(&polls, 25).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(sends(&bench, 2).await, [], "held past a week");
    let answer = alerts_answer(&polls).await;
    assert!(answer.contains("\n  🔕 acknowledged until "), "{answer}");
}

// ── Rollback ────────────────────────────────────────────────────────────────────

/// A state file this image wrote (annotations, a joined line, a repeat, a quiet, the
/// Watchdog) is read by the image before (808b7fd: its `State`, `AlertMessage` and `AlertLine`,
/// copied) with its alert messages as they are.
#[tokio::test]
async fn the_image_before_reads_the_state_file_this_one_writes() {
    #[derive(serde::Deserialize)]
    #[allow(dead_code)]
    struct LineBefore {
        code: String,
        level: crate::providers::unraid::types::IssueLevel,
        server: String,
        message: String,
        #[serde(default)]
        resolved: Option<chrono::DateTime<Utc>>,
    }
    #[derive(serde::Deserialize)]
    #[allow(dead_code)]
    struct MessageBefore {
        id: String,
        room: String,
        #[serde(default)]
        event: Option<String>,
        raised: chrono::DateTime<Utc>,
        lines: Vec<LineBefore>,
        #[serde(default)]
        buttons: Option<mxbot_common::reaction::Buttons>,
        #[serde(default)]
        repeated: Vec<(String, String)>,
    }
    #[derive(serde::Deserialize)]
    #[allow(dead_code)]
    struct StateBefore {
        #[serde(default)]
        last_alert_sent: std::collections::HashMap<String, chrono::DateTime<Utc>>,
        #[serde(default)]
        prometheus_failures: u32,
        #[serde(default)]
        alert_messages: Vec<MessageBefore>,
    }
    let (bench, issues, _) = alert_bench().await;
    let prometheus = FakePrometheus::start().await;
    let mut polls = bench
        .start_configured(issues.clone(), prometheus.config())
        .await;
    let switch_down = grouped(
        "SwitchDown",
        "sw-example",
        "does not answer pings",
        "switch/sw-example",
        "",
    );
    prometheus.firing_raw(vec![switch_down.clone(), fixture_alert("Watchdog")]);
    bench.poll(&mut polls, LATER).await;
    let ap_down = grouped(
        "ApDown",
        "ap-example",
        "is down",
        "ap/ap-example",
        "switch/sw-example",
    );
    prometheus.firing_raw(vec![switch_down, ap_down, fixture_alert("Watchdog")]);
    bench.poll(&mut polls, LATER).await;
    sent_ago(&polls, 25).await;
    bench.poll(&mut polls, LATER).await;
    command(&polls, quiet("wan 1h")).await;
    bench.poll(&mut polls, LATER).await;
    let raw = std::fs::read_to_string(bench.store.join("state.json")).unwrap();
    let saved: Value = serde_json::from_str(&raw).unwrap();
    assert!(saved["alert_messages"][0]["lines"][1]["detail"].is_object());
    assert!(saved["alert_messages"][0]["repeated_detail"].is_object());
    assert!(saved["quiets"].is_array() && saved["watchdog_seen"].is_string());
    let before: StateBefore = serde_json::from_str(&raw).unwrap();
    assert_eq!(before.alert_messages.len(), 1);
    assert_eq!(before.alert_messages[0].lines.len(), 2);
    assert_eq!(before.alert_messages[0].repeated.len(), 2);
    assert_eq!(before.last_alert_sent.len(), 2);
}

// ── Run E6 of the evaluation 2026-12-04 ────────────────────────────────────────

/// A firing alert as `/api/v1/alerts` has it, active since 13:45 (placeholder names).
fn firing(labels: Value, annotations: Value) -> Value {
    json!({"labels": labels, "annotations": annotations, "state": "firing",
           "activeAt": "2026-12-01T13:45:00Z", "value": "1e+00"})
}

/// Port 1 of sw-a goes up and down (`kind: fault`, as the rules of run E5 have it).
fn port_flapping() -> Value {
    firing(
        json!({"alertname": "SwitchPortFlapping", "severity": "warning", "switch": "sw-a",
               "ifName": "1"}),
        json!({"summary": "port 1 goes up and down", "subject": "sw-a port 1",
               "group": "switch/sw-a", "parent": "switch/sw-core", "kind": "fault",
               "settle": "1h"}),
    )
}

/// sw-b, under sw-a, does not answer (`kind: outage`).
fn switch_down() -> Value {
    firing(
        json!({"alertname": "SwitchDown", "severity": "critical", "switch": "sw-b"}),
        json!({"summary": "does not answer pings", "subject": "sw-b", "group": "switch/sw-b",
               "parent": "switch/sw-a", "kind": "outage", "settle": "5m"}),
    )
}

/// The management of sw-b answers unreliably (`kind: data`, a warning).
fn management_unreliable() -> Value {
    firing(
        json!({"alertname": "SwitchManagementUnreliable", "severity": "warning",
               "switch": "sw-b"}),
        json!({"summary": "its management answers unreliably", "subject": "sw-b",
               "group": "switch/sw-b", "parent": "switch/sw-a", "kind": "data", "settle": "2h",
               "blinds": "switch/sw-b"}),
    )
}

/// The nightly backup failed (`group: backup`, `kind: fault`, critical).
fn backup_failed() -> Value {
    firing(
        json!({"alertname": "BackupFailed", "severity": "critical", "job": "backup"}),
        json!({"summary": "the nightly backup failed", "subject": "Backup", "group": "backup",
               "kind": "fault", "settle": "1h"}),
    )
}

/// The bot's own finding of a stale backup (its `[[backups]]` job).
fn backup_stale() -> HealthIssue {
    HealthIssue {
        level: IssueLevel::Warning,
        code: "backup_stale:House backup".to_owned(),
        message: "Backup stale: House backup (40h ago)".to_owned(),
        deduction: 10,
        value: None,
    }
}

/// disk1 with `sectors` reallocated sectors.
fn reallocated(sectors: u64) -> HealthIssue {
    HealthIssue {
        level: IssueLevel::Warning,
        code: "disk_realloc:sdb".to_owned(),
        message: format!("disk1 (sdb) has {sectors} reallocated sectors"),
        deduction: 10,
        value: Some(sectors as f64),
    }
}

const PORT_LINE: &str = "🟡 **sw-a port 1**: port 1 goes up and down";

/// sw-a, under sw-core, does not answer (`kind: outage`).
fn upper_switch_down() -> Value {
    firing(
        json!({"alertname": "SwitchDown", "severity": "critical", "switch": "sw-a"}),
        json!({"summary": "does not answer pings", "subject": "sw-a", "group": "switch/sw-a",
               "parent": "switch/sw-core", "kind": "outage", "settle": "5m"}),
    )
}

/// The evaluation's run E6: an alert joins an open message only through an alert of its own
/// kind. The outage of sw-b is a message of its own beside sw-a's port that goes up and down
/// (before: it joined it); under the outage of sw-a it joins.
#[tokio::test]
async fn an_alert_joins_its_parents_message_only_through_its_own_kind() {
    let (bench, issues, _) = alert_bench().await;
    let prometheus = FakePrometheus::start().await;
    let mut polls = bench
        .start_configured(issues.clone(), prometheus.config())
        .await;
    prometheus.firing_raw(vec![port_flapping(), fixture_alert("Watchdog")]);
    bench.poll(&mut polls, LATER).await;
    let at = since(&polls, "2026-12-01T13:45:00Z");
    assert_eq!(
        sends(&bench, 0).await,
        [post(&format!("{PORT_LINE}, {at}")), button("$sent-1")]
    );
    prometheus.firing_raw(vec![
        port_flapping(),
        switch_down(),
        fixture_alert("Watchdog"),
    ]);
    bench.poll(&mut polls, LATER).await;
    let sw_b = format!("🔴 **sw-b**: does not answer pings, {at}");
    assert_eq!(sends(&bench, 2).await, [post(&sw_b), button("$sent-3")]);
    // sw-a down: its outage is a message (no outage of sw-core is open); sw-b, raised before,
    // stays where it is
    prometheus.firing_raw(vec![
        port_flapping(),
        switch_down(),
        upper_switch_down(),
        fixture_alert("Watchdog"),
    ]);
    bench.poll(&mut polls, LATER).await;
    let sw_a = format!("🔴 **sw-a**: does not answer pings, {at}");
    assert_eq!(sends(&bench, 4).await, [post(&sw_a), button("$sent-5")]);
}

/// The other way round: sw-a down first, then sw-b under it: one message.
#[tokio::test]
async fn an_outage_under_an_open_outage_joins_it() {
    let (bench, issues, _) = alert_bench().await;
    let prometheus = FakePrometheus::start().await;
    let mut polls = bench
        .start_configured(issues.clone(), prometheus.config())
        .await;
    prometheus.firing_raw(vec![upper_switch_down(), fixture_alert("Watchdog")]);
    bench.poll(&mut polls, LATER).await;
    prometheus.firing_raw(vec![
        upper_switch_down(),
        switch_down(),
        fixture_alert("Watchdog"),
    ]);
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 2).await[1],
        in_thread(
            "$sent-1",
            "➕ **Joined this alert**\n🔴 **sw-b**: does not answer pings"
        )
    );
}

/// [`management_unreliable`], active since `ago`.
fn management_unreliable_since(ago: Duration) -> Value {
    let mut alert = management_unreliable();
    alert["activeAt"] = json!((Utc::now() - ago).to_rfc3339());
    alert
}

/// The held warnings began `before` the last daily report.
async fn held_since(polls: &Polls, before: Duration) {
    let report = crate::alerts::last_report_at(polls.context(), Utc::now());
    polls
        .context()
        .state
        .change(|s| {
            for held in s.held_info.values_mut() {
                held.since = report - before;
            }
        })
        .await
        .unwrap();
}

/// The evaluation's run E6: a `kind: data` warning (the monitoring sees a switch badly) is
/// information in the daily report (before: a message at once); one that has lasted more than
/// a day at a daily report is raised right after it. A critical one is raised at once.
#[tokio::test]
async fn a_data_warning_is_information_until_it_lasted_a_day_at_a_report() {
    let (bench, issues, _) = alert_bench().await;
    let prometheus = FakePrometheus::start().await;
    let mut polls = bench
        .start_configured(issues.clone(), prometheus.config())
        .await;
    prometheus.firing_raw(vec![
        management_unreliable_since(Duration::hours(1)),
        fixture_alert("Watchdog"),
    ]);
    bench.poll(&mut polls, LATER).await;
    assert_eq!(sends(&bench, 0).await, []);
    // the next morning's report names it
    bench.poll(&mut polls, "2026-12-02T07:00:00Z").await;
    let report = sent_since(&bench, 0).await[0].body().to_owned();
    let since = crate::alerts::since_label(
        Utc::now() - Duration::hours(1),
        Utc::now(),
        polls.context().zone,
    );
    assert!(
        report.ends_with(&format!(
            "\n\n📡 **Monitoring**: Prometheus reachable, 0 alerts open\n\
             ℹ️ **sw-b**: its management answers unreliably, since {since}"
        )),
        "{report}"
    );
    // a day old an hour after the last report: held until the next one
    let seen = bench.server.sent().await.len();
    held_since(&polls, Duration::hours(23)).await;
    bench.poll(&mut polls, "2026-12-02T07:05:00Z").await;
    assert!(
        sends(&bench, seen)
            .await
            .iter()
            .all(|s| s.3.starts_with("🩺")),
        "only a report"
    );
    // more than a day old at the last report: raised
    held_since(&polls, Duration::hours(25)).await;
    bench.poll(&mut polls, "2026-12-02T07:05:00Z").await;
    let sent: Vec<_> = sends(&bench, seen)
        .await
        .into_iter()
        .filter(|s| !s.3.starts_with("🩺"))
        .collect();
    assert!(
        sent[0]
            .3
            .starts_with("🟡 **sw-b**: its management answers unreliably"),
        "{sent:?}"
    );
    assert!(bench.saved().get("held_info").is_none());
    // critical: at once
    let mut missing = management_unreliable_since(Duration::hours(1));
    missing["labels"]["switch"] = json!("sw-c");
    missing["labels"]["severity"] = json!("critical");
    missing["annotations"]["subject"] = json!("sw-c");
    missing["annotations"]["group"] = json!("switch/sw-c");
    prometheus.firing_raw(vec![
        management_unreliable_since(Duration::hours(1)),
        missing,
        fixture_alert("Watchdog"),
    ]);
    let seen = bench.server.sent().await.len();
    bench.poll(&mut polls, "2026-12-02T07:05:00Z").await;
    let sent = sends(&bench, seen).await;
    assert!(
        sent.len() == 2 && sent[0].3.starts_with("🔴 **sw-c**"),
        "a message and its button: {sent:?}"
    );
}

/// A held warning gone and back within its `settle` is the same one, since when it began.
#[tokio::test]
async fn a_held_warning_back_within_its_settle_is_the_same_one() {
    let (bench, issues, _) = alert_bench().await;
    let prometheus = FakePrometheus::start().await;
    let mut polls = bench
        .start_configured(issues.clone(), prometheus.config())
        .await;
    prometheus.firing_raw(vec![
        management_unreliable_since(Duration::hours(3)),
        fixture_alert("Watchdog"),
    ]);
    bench.poll(&mut polls, LATER).await;
    prometheus.firing_raw(vec![fixture_alert("Watchdog")]);
    bench.poll(&mut polls, LATER).await;
    let gone = polls
        .context()
        .state
        .read(|s| s.held_info.values().next().unwrap().gone);
    assert!(gone.is_some());
    // back within its settle (2 hours): the same one, since when it began
    prometheus.firing_raw(vec![
        management_unreliable_since(Duration::minutes(5)),
        fixture_alert("Watchdog"),
    ]);
    bench.poll(&mut polls, LATER).await;
    let held = polls
        .context()
        .state
        .read(|s| s.held_info.values().next().unwrap().clone());
    assert!(held.gone.is_none() && Utc::now() - held.since > Duration::hours(2));
    assert_eq!(sends(&bench, 0).await, []);
}

/// Cloud's app updates, held back without a backup (`parent: backup`, as in the rules).
fn app_updates_stale() -> Value {
    firing(
        json!({"alertname": "CloudAppUpdatesStale", "severity": "warning"}),
        json!({"summary": "app updates are missing", "subject": "Cloud", "group": "cloud",
               "parent": "backup", "kind": "fault", "settle": "1h"}),
    )
}

/// The evaluation's run E6: the bot's own "Backup stale" joins the open message of the failed
/// backup as a further line (before: a message of its own), and so do the app updates that
/// wait for a backup: one message for the chain.
#[tokio::test]
async fn the_bots_own_stale_backup_joins_the_failed_backup() {
    let (bench, issues, _) = alert_bench().await;
    let prometheus = FakePrometheus::start().await;
    let mut polls = bench
        .start_configured(issues.clone(), prometheus.config())
        .await;
    prometheus.firing_raw(vec![backup_failed(), fixture_alert("Watchdog")]);
    bench.poll(&mut polls, LATER).await;
    let at = since(&polls, "2026-12-01T13:45:00Z");
    let failed = format!("🔴 **Backup**: the nightly backup failed, {at}");
    assert_eq!(sends(&bench, 0).await, [post(&failed), button("$sent-1")]);
    issues.set(&[backup_stale()]);
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 2).await,
        [
            edit(
                "$sent-1",
                &format!("{failed}\n🟡 **NAS**: Backup stale: House backup (40h ago)")
            ),
            in_thread(
                "$sent-1",
                "➕ **Joined this alert**\n🟡 **NAS**: Backup stale: House backup (40h ago)"
            ),
        ]
    );
    prometheus.firing_raw(vec![
        backup_failed(),
        app_updates_stale(),
        fixture_alert("Watchdog"),
    ]);
    bench.poll(&mut polls, LATER).await;
    let sent = sends(&bench, 4).await;
    assert_eq!(
        sent[1],
        in_thread(
            "$sent-1",
            "➕ **Joined this alert**\n🟡 **Cloud**: app updates are missing"
        ),
        "{sent:?}"
    );
}

/// The evaluation's run E6: an acknowledged disk is reported again once its sectors rise
/// (before: the 🔕 held it); a new 🔕 holds it at the new count.
#[tokio::test]
async fn an_acknowledged_disk_is_reported_again_when_its_sectors_rise() {
    let (bench, issues, taps) = alert_bench().await;
    let mut polls = bench.start_with(issues.clone()).await;
    issues.set(&[reallocated(1728)]);
    bench.poll(&mut polls, LATER).await;
    taps.give("$sent-1", ADMIN, "🔕", Duration::hours(1));
    sent_ago(&polls, 25).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(sends(&bench, 2).await, [], "acknowledged");
    // the same count, a day later: quiet
    sent_ago(&polls, 25).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(sends(&bench, 2).await, []);
    issues.set(&[reallocated(1800)]);
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 2).await,
        [in_thread(
            "$sent-1",
            "📈 **Worse than when acknowledged**\n🟡 **NAS**: disk1 (sdb) has 1800 reallocated sectors"
        )]
    );
    // the old 🔕 counts no more; a new one holds at 1800
    sent_ago(&polls, 25).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 3).await,
        [in_thread(
            "$sent-1",
            "🔁 **Still active**\n🟡 **NAS**: disk1 (sdb) has 1800 reallocated sectors"
        )]
    );
    taps.give("$sent-1", ADMIN, "🔕", Duration::minutes(1));
    sent_ago(&polls, 25).await;
    bench.poll(&mut polls, LATER).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(sends(&bench, 4).await, []);
    let saved = bench.saved();
    assert_eq!(saved["acknowledged"]["disk_realloc:sdb"]["value"], 1800.0);
}

/// The evaluation's run E6, for its state across the update: what the image before it
/// (fd15fbb: its `State`, `AlertMessage`, `AlertLine` and `Detail`, the fields copied) reads.
mod before_e6 {
    use std::collections::HashMap;

    use chrono::{DateTime, Utc};
    use serde::{Deserialize, Serialize};

    use crate::providers::unraid::types::IssueLevel;

    #[derive(Serialize, Deserialize)]
    pub struct State {
        #[serde(default)]
        pub last_alert_sent: HashMap<String, DateTime<Utc>>,
        #[serde(default)]
        pub resolved_since: HashMap<String, DateTime<Utc>>,
        #[serde(default)]
        pub last_daily_report: Option<chrono::NaiveDate>,
        #[serde(default)]
        pub last_weekly_report: Option<u32>,
        #[serde(default)]
        pub prometheus_failures: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub watchdog_seen: Option<DateTime<Utc>>,
        #[serde(default)]
        pub backups_initialized: bool,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        pub alert_messages: Vec<AlertMessage>,
    }

    #[derive(Serialize, Deserialize)]
    pub struct AlertMessage {
        pub id: String,
        pub room: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub event: Option<String>,
        pub raised: DateTime<Utc>,
        pub lines: Vec<AlertLine>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub buttons: Option<mxbot_common::reaction::Buttons>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        pub repeated: Vec<(String, String)>,
        #[serde(default, skip_serializing_if = "HashMap::is_empty")]
        pub repeated_detail: HashMap<String, Detail>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        pub joined: Vec<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        pub resolved_note: Vec<String>,
    }

    #[derive(Serialize, Deserialize)]
    pub struct AlertLine {
        pub code: String,
        pub level: IssueLevel,
        pub server: String,
        pub message: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub resolved: Option<DateTime<Utc>>,
        #[serde(default)]
        pub repeats: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub raised: Option<DateTime<Utc>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub detail: Option<Detail>,
    }

    #[derive(Serialize, Deserialize)]
    pub struct Detail {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub subject: Option<String>,
        pub summary: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub group: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub parent: Option<String>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        pub event: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub settle_secs: Option<i64>,
    }
}

/// A state file with all that run E6 adds (an acknowledgement, a held `kind: data` warning, a
/// line's value, a detail's kind, a worse repeat), and the bench that wrote it.
async fn state_of_run_e6() -> (Bench, Issues, Taps, FakePrometheus, Polls, String) {
    let (bench, issues, taps) = alert_bench().await;
    let prometheus = FakePrometheus::start().await;
    let mut polls = bench
        .start_configured(issues.clone(), prometheus.config())
        .await;
    prometheus.firing_raw(vec![
        port_flapping(),
        management_unreliable_since(Duration::hours(1)),
        fixture_alert("Watchdog"),
    ]);
    issues.set(&[reallocated(1728)]);
    bench.poll(&mut polls, LATER).await;
    taps.give("$sent-1", ADMIN, "🔕", Duration::minutes(5));
    sent_ago(&polls, 25).await;
    bench.poll(&mut polls, LATER).await;
    issues.set(&[reallocated(1800)]);
    bench.poll(&mut polls, LATER).await;
    let raw = std::fs::read_to_string(bench.store.join("state.json")).unwrap();
    let saved: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(saved["acknowledged"]["disk_realloc:sdb"]["value"], 1728.0);
    assert!(saved["held_info"].as_object().is_some_and(|h| h.len() == 1));
    let message = &saved["alert_messages"][0];
    assert_eq!(message["repeated_worse"], json!(["disk_realloc:sdb"]));
    let lines = message["lines"].as_array().unwrap();
    assert!(lines.iter().any(|l| l["value"] == 1800.0));
    assert!(lines.iter().any(|l| l["detail"]["kind"] == "fault"));
    (bench, issues, taps, prometheus, polls, raw)
}

/// Rollback: the image before E6 reads the state file this one writes, its alert messages as
/// they are, and leaves the new fields out when it writes it again.
#[tokio::test]
async fn the_image_before_e6_reads_the_state_file_this_one_writes() {
    let (_bench, _, _, _, _polls, raw) = state_of_run_e6().await;
    let before: before_e6::State = serde_json::from_str(&raw).unwrap();
    assert_eq!(before.alert_messages.len(), 1);
    let message = &before.alert_messages[0];
    assert_eq!(message.lines.len(), 2);
    assert_eq!(message.repeated.len(), 1);
    assert!(message
        .lines
        .iter()
        .all(|l| l.detail.is_none() || !l.detail.as_ref().unwrap().event));
    let written: Value = serde_json::to_value(&before).unwrap();
    assert!(written.get("acknowledged").is_none() && written.get("held_info").is_none());
}

/// Update: this image reads a state file of the image before (here: its own, as the image before
/// writes it back), and learns the 🔕 that was given then from the server: the repeat stays
/// quiet, more sectors are reported as worse.
#[tokio::test]
async fn this_image_reads_the_state_file_of_the_image_before_e6_and_learns_its_mutes() {
    let (bench, issues, _taps, _prometheus, polls, raw) = state_of_run_e6().await;
    drop(polls);
    let before: before_e6::State = serde_json::from_str(&raw).unwrap();
    let mut old: Value = serde_json::to_value(&before).unwrap();
    // as the image before wrote it: the disk at 1728, nothing repeated as worse
    old["alert_messages"][0]["repeated"] = json!([]);
    std::fs::write(
        bench.store.join("state.json"),
        serde_json::to_string(&old).unwrap(),
    )
    .unwrap();
    let loaded: crate::state::State = serde_json::from_value(old).unwrap();
    assert!(loaded.acknowledged.is_empty() && loaded.held_info.is_empty());
    assert!(loaded.alert_messages[0]
        .lines
        .iter()
        .all(|l| l.value.is_none()));

    let prometheus = FakePrometheus::start().await;
    let mut polls = bench
        .start_configured(issues.clone(), prometheus.config())
        .await;
    prometheus.firing_raw(vec![port_flapping(), fixture_alert("Watchdog")]);
    issues.set(&[reallocated(1728)]);
    let seen = bench.server.sent().await.len();
    sent_ago(&polls, 25).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(sends(&bench, seen).await, [], "the 🔕 given before holds");
    assert_eq!(
        bench.saved()["acknowledged"]["disk_realloc:sdb"]["value"],
        1728.0
    );
    issues.set(&[reallocated(1800)]);
    bench.poll(&mut polls, LATER).await;
    let sent = sends(&bench, seen).await;
    assert!(
        sent.len() == 1 && sent[0].3.starts_with("📈 **Worse than when acknowledged**"),
        "{sent:?}"
    );
}

/// The rules before run E5 carry no `kind`: their alerts still join by `group` and `parent` as
/// before (no kind is a state, which joins outages and faults), and none is held as information.
#[tokio::test]
async fn this_image_reads_the_annotations_of_the_rules_before_e5() {
    let (bench, issues, _) = alert_bench().await;
    let prometheus = FakePrometheus::start().await;
    let mut polls = bench
        .start_configured(issues.clone(), prometheus.config())
        .await;
    let unkinded = |mut alert: Value| {
        alert["annotations"].as_object_mut().unwrap().remove("kind");
        alert
    };
    let switch = unkinded(grouped(
        "SwitchDown",
        "sw-a",
        "does not answer pings",
        "switch/sw-a",
        "",
    ));
    prometheus.firing_raw(vec![switch.clone(), fixture_alert("Watchdog")]);
    bench.poll(&mut polls, LATER).await;
    let ap = unkinded(grouped(
        "ApDown",
        "ap-example",
        "is down",
        "ap/ap-example",
        "switch/sw-a",
    ));
    prometheus.firing_raw(vec![switch.clone(), ap.clone(), fixture_alert("Watchdog")]);
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 2).await[1],
        in_thread(
            "$sent-1",
            "➕ **Joined this alert**\n🔴 **ap-example**: is down"
        )
    );
    // a fault of the rules after E5 under it joins too (an unsaid kind is a state)
    prometheus.firing_raw(vec![
        switch,
        ap,
        port_flapping_of("sw-a"),
        fixture_alert("Watchdog"),
    ]);
    bench.poll(&mut polls, LATER).await;
    let sent = sends(&bench, 4).await;
    assert!(
        sent[1].3.starts_with("➕ **Joined this alert**"),
        "{sent:?}"
    );
    assert!(bench.saved().get("held_info").is_none());
}

/// The evaluation's run E6: an acknowledged warning that turns critical is reported again.
#[tokio::test]
async fn an_acknowledged_warning_that_turns_critical_is_reported_again() {
    let (bench, issues, taps) = alert_bench().await;
    let mut polls = bench.start_with(issues.clone()).await;
    issues.set(&[memory(91)]);
    bench.poll(&mut polls, LATER).await;
    taps.give("$sent-1", ADMIN, "🔕", Duration::hours(1));
    sent_ago(&polls, 25).await;
    bench.poll(&mut polls, LATER).await;
    assert_eq!(sends(&bench, 2).await, [], "acknowledged");
    let critical = HealthIssue {
        level: IssueLevel::Critical,
        ..memory(97)
    };
    issues.set(&[critical]);
    bench.poll(&mut polls, LATER).await;
    assert_eq!(
        sends(&bench, 2).await,
        [in_thread(
            "$sent-1",
            "📈 **Worse than when acknowledged**\n🔴 **NAS**: Memory usage high: 97%"
        )]
    );
}

/// [`port_flapping`] of a port of `switch` (its group `switch/<switch>`).
fn port_flapping_of(switch: &str) -> Value {
    let mut alert = port_flapping();
    alert["labels"]["switch"] = json!(switch);
    alert["annotations"]["group"] = json!(format!("switch/{switch}"));
    alert["annotations"]["subject"] = json!(format!("{switch} port 1"));
    alert
}
