//! Recorded alert sequences played through the bot minute by minute (run E6 of the evaluation
//! of 2026-12-04): what the room gets from them. `tests/fixtures/replay-2026-12-03.json` has
//! each sequence's alerts as two sets of rules gave them (`old`: before the evaluation's run E5,
//! `new`: after it), with placeholder names; it is made by the evaluation's
//! `tools/e6_replay_fixture.py` in the monitoring plan (not in this repository).
//!
//! - `network_day`: 2026-12-03 UTC. `old` is what Prometheus fired in production (from 05:58,
//!   when the recording begins); `new` is the switches' management alerts of run E5's recorded
//!   promtool test, played from its start at 22:00 the evening before (only the day's messages
//!   count), and the access point's restart, unchanged. The host's lasting findings of
//!   that day (a disk's reallocated sectors, the container of a stack switched off on purpose)
//!   are on a message raised two days before, as they were.
//! - `internet`: an outage of 4 h 20 min (00:20 to 04:40), the minutes around it made up as in
//!   run E5's promtool test.
//!
//! `cargo test replay -- --nocapture` prints each replay's messages.

use chrono::{DateTime, Duration, Utc};
use serde_json::{json, Value};

use crate::{
    alert_tests::{alert_bench, fixture_alert, what, FakePrometheus, Issues, Taps, ADMIN},
    context::Clock,
    providers::{
        unraid::{
            collect::{score, switch_off},
            types::{HealthIssue, UnraidSnapshot},
        },
        Provider, ProviderSnapshot, SnapshotData,
    },
    scheduler_tests::Bench,
};

const FIXTURE: &str = include_str!("../tests/fixtures/replay-2026-12-03.json");

/// The host of the network day: disk1 with 1728 reallocated sectors, and the container of the
/// stack `office`, switched off on purpose (exit 0, its policy still `unless-stopped`).
fn host_snapshot(at: DateTime<Utc>) -> UnraidSnapshot {
    serde_json::from_value(json!({
        "taken_at": at,
        "server_name": "NAS",
        "array": {"state": "started", "num_disks": 1, "parity_errors": 0},
        "disks": [{
            "slot": "disk1", "device": "sdb", "status": "ok", "temp_c": 30,
            "size_bytes": 1000, "used_bytes": 100, "free_bytes": 900, "fs_type": "xfs",
            "smart": {"passed": true, "reallocated_sectors": 1728, "pending_sectors": 0,
                      "uncorrectable": 0, "reported_uncorrect": 0, "power_on_hours": 40000,
                      "temp_c": 30}
        }],
        "system": {
            "hostname": "nas", "uptime_secs": 0, "cpu_pct": 0.0,
            "mem_total_bytes": 100, "mem_used_bytes": 10,
            "swap_total_bytes": 0, "swap_used_bytes": 0,
            "load_1m": 0.0, "load_5m": 0.0, "load_15m": 0.0
        },
        "docker": [{
            "name": "office", "state": "exited", "image": "example/office:1",
            "restart_count": 0, "exit_code": 0, "restart_policy": "unless-stopped",
            "stack": "office", "finished_at": "2026-11-21T12:00:00Z",
            "started_at": "2026-11-20T12:00:00Z", "created_at": "2026-11-20T12:00:00Z"
        }],
        "docker_read": true,
        "backups": [],
        "health_score": 100,
        "issues": []
    }))
    .unwrap()
}

/// The host as the provider reads it, its findings from `score` (none for the internet).
#[derive(Clone)]
struct Host {
    clock: Clock,
    lasting: bool,
}

#[async_trait::async_trait]
impl Provider for Host {
    fn name(&self) -> &str {
        "NAS"
    }

    async fn snapshot(&self) -> anyhow::Result<ProviderSnapshot> {
        let mut snapshot = host_snapshot(self.clock.now());
        if !self.lasting {
            snapshot.disks.clear();
            snapshot.docker.clear();
        }
        // as production's config names it (`[docker] disabled_stacks`, from house-infra)
        switch_off(&mut snapshot.docker, &["office".to_owned()]);
        let (points, issues) = score(&snapshot, &Default::default());
        snapshot.health_score = points;
        snapshot.issues = issues.clone();
        Ok(ProviderSnapshot {
            provider: "NAS".to_owned(),
            score: points,
            issues,
            data: SnapshotData::Unraid(Box::new(snapshot)),
        })
    }
}

/// What a replay gave, in the room.
#[derive(Debug, Default)]
struct Room {
    /// New alert messages: (minute, their text).
    messages: Vec<(DateTime<Utc>, String)>,
    /// Notes in their threads: repeats, joined alerts, resolved ones, worse ones.
    thread: Vec<(DateTime<Utc>, String)>,
    /// Edits of alert messages (quiet).
    edits: usize,
    /// The daily reports.
    reports: Vec<String>,
}

impl Room {
    fn notes(&self, head: &str) -> usize {
        self.thread
            .iter()
            .filter(|(_, t)| t.starts_with(head))
            .count()
    }

    fn print(&self, title: &str) {
        println!("── {title}: {} messages", self.messages.len());
        for (at, text) in &self.messages {
            println!("{} {}", at.format("%d %H:%M"), text.replace('\n', " ⏎ "));
        }
        for (at, text) in &self.thread {
            println!(
                "  {} thread: {}",
                at.format("%d %H:%M"),
                text.replace('\n', " ⏎ ")
            );
        }
        println!("  {} quiet edits", self.edits);
        for report in &self.reports {
            let tail: Vec<&str> = report
                .lines()
                .skip_while(|l| !l.starts_with("🚨") && !l.starts_with("📡"))
                .collect();
            println!("  daily report, its end: {}", tail.join(" ⏎ "));
        }
    }
}

/// The alerts of `sequence` as `rules` gave them, firing at `at`, as `/api/v1/alerts` answers.
fn firing_at(alerts: &[Value], at: DateTime<Utc>) -> Vec<Value> {
    let mut firing = Vec::new();
    for alert in alerts {
        for span in alert["firing"].as_array().unwrap() {
            let from: DateTime<Utc> = span["from"].as_str().unwrap().parse().unwrap();
            let to: DateTime<Utc> = span["to"].as_str().unwrap().parse().unwrap();
            if from <= at && at < to + Duration::minutes(1) {
                firing.push(json!({
                    "labels": alert["labels"], "annotations": alert["annotations"],
                    "state": "firing", "activeAt": span["active_at"], "value": "1e+00"
                }));
            }
        }
    }
    firing
}

/// Prometheus' Watchdog as `vector(time())` gives it at `at`, firing for a long time.
fn watchdog(at: DateTime<Utc>) -> Value {
    let mut watchdog = fixture_alert("Watchdog");
    watchdog["activeAt"] = json!("2026-11-01T00:00:00Z");
    watchdog["value"] = json!(format!("{:e}", at.timestamp() as f64));
    watchdog
}

/// Plays `sequence` with the alerts of `rules` through the bot (production's settings: 🔕
/// until resolved, a day's cooldown, notices of resolved alerts). `acknowledge`: an admin gives
/// 🔕 on each new alert message that long after it came.
async fn replay(sequence: &str, rules: &str, acknowledge: Option<Duration>) -> Room {
    let fixture: Value = serde_json::from_str(FIXTURE).unwrap();
    let lasting = sequence == "network_day";
    let sequence = &fixture[sequence];
    let alerts = sequence[rules]["alerts"].as_array().unwrap().clone();
    let time = |value: &Value| -> DateTime<Utc> { value.as_str().unwrap().parse().unwrap() };
    let (from, day, to) = (
        time(&sequence[rules]["from"]),
        time(&sequence["day"]),
        time(&sequence["to"]),
    );

    let (bench, _, taps): (Bench, Issues, Taps) = alert_bench().await;
    // the reports of the day before are made, the weekly one of the week too
    let day_before = (day - Duration::days(1)).format("%Y-%m-%d").to_string();
    std::fs::write(
        bench.store.join("state.json"),
        crate::scheduler_tests::state_file(&day_before, 49),
    )
    .unwrap();
    let prometheus = FakePrometheus::start().await;
    let configure = prometheus.config();
    let production = move |config: String| {
        let config = configure(config);
        let on = config.replace(
            "# mute_until_resolved = false",
            "mute_until_resolved = true",
        );
        assert_ne!(on, config);
        on
    };
    // two days before: the host's lasting findings raised (and acknowledged)
    let warm_up = from - Duration::days(2);
    let clock = Clock::manual(warm_up);
    let host = Host {
        clock: clock.clone(),
        lasting,
    };
    let mut polls = bench.start_clocked(host, production, clock.clone()).await;
    prometheus.firing_raw(vec![watchdog(warm_up)]);
    polls.round(warm_up, &bench.alive).await;

    let mut room = Room::default();
    let mut seen = 0;
    // new alert messages not yet acknowledged: (their event, when they came)
    let mut to_acknowledge: Vec<(String, DateTime<Utc>)> = Vec::new();
    let give_taps = |at: DateTime<Utc>, pending: &mut Vec<(String, DateTime<Utc>)>| {
        if let Some(after) = acknowledge {
            pending.retain(|(event, came)| {
                if at >= *came + after {
                    taps.give_at(event, ADMIN, "🔕", *came + after);
                    return false;
                }
                true
            });
        }
    };
    let mut collect = |sent: Vec<mxbot_common::testing::Sent>,
                       at: DateTime<Utc>,
                       room: &mut Room,
                       pending: &mut Vec<(String, DateTime<Utc>)>,
                       counted: bool| {
        for (n, send) in sent.iter().enumerate().skip(seen) {
            let (kind, rel, _, body) = what(send);
            if kind != "m.room.message" {
                continue;
            }
            match rel.as_deref() {
                None if body.starts_with("🩺") => {
                    if counted {
                        room.reports.push(body);
                    }
                }
                None if body.starts_with("📊") || body.starts_with("🔧") => {}
                None => {
                    pending.push((format!("$sent-{}", n + 1), at));
                    if counted {
                        room.messages.push((at, body));
                    }
                }
                Some("m.thread") if counted => room.thread.push((at, body)),
                Some("m.replace") if counted => room.edits += 1,
                _ => {}
            }
        }
        seen = sent.len();
    };
    collect(
        bench.server.sent().await,
        warm_up,
        &mut room,
        &mut to_acknowledge,
        false,
    );

    let mut at = from;
    while at <= to {
        clock.set(at);
        give_taps(at, &mut to_acknowledge);
        let mut firing = firing_at(&alerts, at);
        firing.push(watchdog(at));
        prometheus.firing_raw(firing);
        polls.round(at, &bench.alive).await;
        collect(
            bench.server.sent().await,
            at,
            &mut room,
            &mut to_acknowledge,
            at >= day,
        );
        at += Duration::minutes(1);
    }
    room
}

fn title(sequence: &str, rules: &str, acknowledge: Option<Duration>) -> String {
    match acknowledge {
        Some(after) => format!(
            "{sequence}, {rules} rules, 🔕 {} min after each message",
            after.num_minutes()
        ),
        None => format!("{sequence}, {rules} rules, no 🔕"),
    }
}

async fn played(sequence: &str, rules: &str, acknowledge: Option<Duration>) -> Room {
    let room = replay(sequence, rules, acknowledge).await;
    room.print(&title(sequence, rules, acknowledge));
    room
}

/// The network day with the rules before run E5, as production had it.
#[tokio::test]
async fn replay_the_network_day_with_the_old_rules() {
    let room = played("network_day", "old", None).await;
    assert_eq!(room.messages.len(), 8, "{room:#?}");
    assert_eq!((room.notes("➕"), room.notes("🔁")), (16, 1));
    // the access point's restart (an event) no longer joins the ping losses (a state)
    assert!(room.messages[4].1.starts_with("🟡 **ap-example**"));
    // 🔕 acknowledges: what comes back within a week stays quiet; what joined a message after
    // its 🔕 is not acknowledged by it (sw-b, sw-c, sw-d come back as messages once)
    let room = played("network_day", "old", Some(Duration::minutes(10))).await;
    assert_eq!(room.messages.len(), 4, "{room:#?}");
    assert_eq!((room.notes("➕"), room.notes("🔁")), (3, 0));
    let report = &room.reports[0];
    assert!(
        report.ends_with("\n🔕 **Acknowledged**: disk1 (sdb) has 1728 reallocated sectors")
            && !report.contains("🚨"),
        "{report}"
    );
}

/// The network day with the rules of run E5.
#[tokio::test]
async fn replay_the_network_day_with_the_new_rules() {
    let room = played("network_day", "new", None).await;
    assert_eq!(room.messages.len(), 1, "{room:#?}");
    assert_eq!((room.notes("➕"), room.notes("🔁")), (0, 1));
    // the switches' management (kind data) is information in the report
    let report = &room.reports[0];
    for switch in ["sw-b", "sw-c", "sw-d", "sw-e"] {
        assert!(
            report.contains(&format!(
                "\nℹ️ **{switch}**: its management answers unreliably"
            )),
            "{report}"
        );
    }
    let room = played("network_day", "new", Some(Duration::minutes(10))).await;
    assert_eq!(room.messages.len(), 1, "{room:#?}");
    assert_eq!((room.notes("➕"), room.notes("🔁")), (0, 0));
}

/// The internet outage of 4 h 20 min with the rules before run E5.
#[tokio::test]
async fn replay_the_internet_outage_with_the_old_rules() {
    let room = played("internet", "old", None).await;
    assert_eq!(room.messages.len(), 5, "{room:#?}");
}

/// The internet outage of 4 h 20 min with the rules of run E5.
#[tokio::test]
async fn replay_the_internet_outage_with_the_new_rules() {
    let room = played("internet", "new", None).await;
    assert_eq!(room.messages.len(), 1, "{room:#?}");
    assert_eq!(room.notes("➕"), 0);
}

/// The host's own findings as `score` makes them (the fixture's other tests set issues): the
/// stack switched off on purpose is one only while the config does not name it.
#[test]
fn the_hosts_lasting_finding_is_the_disk_once_the_stack_is_named_switched_off() {
    let at: DateTime<Utc> = "2026-12-03T00:00:00Z".parse().unwrap();
    let codes = |snapshot: &UnraidSnapshot| -> Vec<String> {
        let (_, issues) = score(snapshot, &Default::default());
        issues
            .iter()
            .map(|i: &HealthIssue| i.code.clone())
            .collect()
    };
    let mut snapshot = host_snapshot(at);
    assert_eq!(
        codes(&snapshot),
        ["disk_realloc:sdb", "container_exited:office"]
    );
    switch_off(&mut snapshot.docker, &["office".to_owned()]);
    assert_eq!(codes(&snapshot), ["disk_realloc:sdb"]);
}
