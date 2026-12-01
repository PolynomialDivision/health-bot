//! An alert's life in the alert room: raised, repeated after the cooldown, resolved. Against
//! the mock homeserver, with a provider whose issues the test sets, the state file as the bot
//! keeps it and the scheduler's polls.

use std::sync::{Arc, Mutex};

use chrono::{Duration, Utc};
use mxbot_common::testing::Sent;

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
struct Issues(Arc<Mutex<Vec<HealthIssue>>>);

impl Issues {
    fn set(&self, issues: &[HealthIssue]) {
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
    }
}

fn memory(pct: u8) -> HealthIssue {
    HealthIssue {
        level: IssueLevel::Warning,
        code: "high_memory".to_owned(),
        message: format!("Memory usage high: {pct}%"),
        deduction: 5,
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

fn message(body: &str) -> (String, String, Option<String>, Option<String>) {
    ("m.room.message".to_owned(), body.to_owned(), None, None)
}

/// Before the alert message (and as it stays switched off): every alert its own message,
/// critical ones first, `m.text` that names nobody; after the cooldown the same message again;
/// nothing when it is resolved.
#[tokio::test]
async fn today_each_alert_is_a_message_of_its_own_repeated_anew_and_resolved_in_silence() {
    let bench = Bench::new(&state_file("2026-12-01", 49)).await;
    let issues = Issues::default();
    let mut polls = bench.start_with(issues.clone()).await;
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
