//! When the scheduled reports go out: the daily report from its time until its day ends, the
//! weekly summary on its day from midnight, each once, also across a restart and when the bot
//! was down at its time. Against the mock homeserver, with a provider that answers a fixed
//! snapshot and the state file as the bot keeps it.

use std::{path::PathBuf, sync::Arc, time::SystemTime};

use chrono::{DateTime, Utc};
use mxbot_common::{
    matrix_sdk::ruma::{RoomId, TransactionId},
    persist::{IfDamaged, JsonFile},
    supervise::{self, Alive},
    testing::{security, Homeserver},
    Bot,
};

use crate::{
    config::Config,
    context::BotContext,
    providers::{unraid::types::UnraidSnapshot, Provider, ProviderSnapshot, SnapshotData},
    scheduler::Polls,
    state::State,
};

pub(crate) const HOUSE: &str = "!health:example.org";
const DAILY: &str = "🩺 **Daily health report**";
const WEEKLY: &str = "📊 **Weekly Summary: NAS**";

pub(crate) fn utc(at: &str) -> DateTime<Utc> {
    at.parse().unwrap()
}

/// The server, always the same healthy answer: nothing to alert about.
pub(crate) struct Healthy;

#[async_trait::async_trait]
impl Provider for Healthy {
    fn name(&self) -> &str {
        "NAS"
    }

    async fn snapshot(&self) -> anyhow::Result<ProviderSnapshot> {
        let snapshot: UnraidSnapshot = serde_json::from_value(serde_json::json!({
            "taken_at": "2026-11-30T00:00:00Z",
            "server_name": "NAS",
            "array": {"state": "started", "num_disks": 0, "parity_errors": 0},
            "disks": [],
            "system": {
                "hostname": "nas", "uptime_secs": 0, "cpu_pct": 0.0,
                "mem_total_bytes": 0, "mem_used_bytes": 0,
                "swap_total_bytes": 0, "swap_used_bytes": 0,
                "load_1m": 0.0, "load_5m": 0.0, "load_15m": 0.0
            },
            "docker": [],
            "backups": [],
            "health_score": 100,
            "issues": []
        }))?;
        Ok(ProviderSnapshot {
            provider: "NAS".to_owned(),
            score: 100,
            issues: Vec::new(),
            data: SnapshotData::Unraid(Box::new(snapshot)),
        })
    }
}

/// The state file as the image before this one leaves it: the daily report's date, the
/// weekly summary's ISO week (no year), the rest as a running bot has it.
pub(crate) fn state_file(last_daily: &str, last_weekly: u32) -> String {
    format!(
        r#"{{"last_alert_sent":{{}},"resolved_since":{{}},"parity_action":null,"last_daily_report":"{last_daily}","last_weekly_report":{last_weekly},"prometheus_failures":0,"parity_syncing":false,"backups_ok":[],"backups_initialized":true}}"#
    )
}

/// The bot in its room, its reports at 08:00 and on Mondays, in Berlin.
pub(crate) struct Bench {
    pub(crate) server: Homeserver,
    pub(crate) bot: Bot,
    pub(crate) store: PathBuf,
    pub(crate) alive: Alive,
    /// What the house directory answers (`[residents]`); `None`: it does not answer.
    pub(crate) directory: crate::residents::Fixed,
}

impl Drop for Bench {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.store);
    }
}

impl Bench {
    /// The bot on a store whose state file is `state`.
    pub(crate) async fn new(state: &str) -> Self {
        let server = Homeserver::new().await;
        let store = std::env::temp_dir().join(format!("health-schedule-{}", TransactionId::new()));
        std::fs::create_dir_all(&store).unwrap();
        std::fs::write(store.join("state.json"), state).unwrap();
        let bot = server
            .start_bot(
                &store,
                &security("allowed_rooms = \"all\"\nadmin_users = [\"@admin:example.org\"]"),
            )
            .await
            .unwrap();
        server.join(&bot, <&RoomId>::try_from(HOUSE).unwrap()).await;
        server.accept_sends().await;
        let alive = supervise::report(format!("health scheduler {}", TransactionId::new()));
        Self {
            server,
            bot,
            store,
            alive,
            directory: Default::default(),
        }
    }

    /// The bot as it starts: the state read from its file, a scheduler of its own (a restart).
    pub(crate) async fn start(&self) -> Polls {
        self.start_with(Healthy).await
    }

    /// [`Bench::start`] watching `provider`.
    /// Resolved alerts get no notice in their thread here (`resolved_notice = false`, as before
    /// it): the tests of that are on [`Bench::start_configured`].
    pub(crate) async fn start_with(&self, provider: impl Provider + 'static) -> Polls {
        self.start_configured(provider, |config| {
            let off = config.replace("resolved_notice = true", "resolved_notice = false");
            assert_ne!(off, config);
            off
        })
        .await
    }

    /// [`Bench::start_with`] on the example config as `edit` changes it.
    pub(crate) async fn start_configured(
        &self,
        provider: impl Provider + 'static,
        edit: impl FnOnce(String) -> String,
    ) -> Polls {
        self.start_clocked(provider, edit, Default::default()).await
    }

    /// [`Bench::start_configured`] with the alerts handled at the time of `clock`.
    pub(crate) async fn start_clocked(
        &self,
        provider: impl Provider + 'static,
        edit: impl FnOnce(String) -> String,
        clock: crate::context::Clock,
    ) -> Polls {
        let config = edit(
            include_str!("../config.example.toml")
                .replace("weekly_summary_day = 0", "weekly_summary_day = 1"),
        );
        let config: Config = toml::from_str(&config).unwrap();
        let state = JsonFile::open(self.store.join("state.json"), IfDamaged::Quarantine)
            .await
            .unwrap();
        let alerts = match config.alerts.one_message {
            true => Some(
                crate::alerts::open_with(
                    self.bot.client.clone(),
                    state.clone(),
                    config.alerts.mutes(),
                    mxbot_common::clock::Zone::DEFAULT,
                    &self.store.join(crate::alerts::OUTBOX_FILE),
                    // what waits for the homeserver goes at the next round
                    mxbot_common::outbox::Policy {
                        backoff: std::time::Duration::ZERO,
                        ..Default::default()
                    },
                )
                .await
                .unwrap(),
            ),
            false => None,
        };
        let residents = config.residents.as_ref().map(|config| {
            Arc::new(crate::residents::Residents::fixed(
                config,
                self.directory.clone(),
            ))
        });
        let ctx = BotContext {
            config: Arc::new(config),
            state,
            zone: mxbot_common::clock::Zone::DEFAULT,
            room_id: <&RoomId>::try_from(HOUSE).unwrap().to_owned(),
            alert_room_id: <&RoomId>::try_from(HOUSE).unwrap().to_owned(),
            client: self.bot.client.clone(),
            bot: self.bot.clone(),
            alerts,
            providers: Arc::new(vec![Box::new(provider) as Box<dyn Provider>]),
            clock,
            residents,
        };
        Polls::new(ctx)
    }

    /// One poll at `now`.
    pub(crate) async fn poll(&self, polls: &mut Polls, now: &str) {
        polls.round(utc(now), &self.alive).await;
    }

    /// The first lines of what the bot sent, oldest first.
    pub(crate) async fn sent(&self) -> Vec<String> {
        self.server
            .sent()
            .await
            .into_iter()
            .map(|sent| sent.first_line().to_owned())
            .collect()
    }

    /// The weekly summaries the bot sent.
    async fn weekly(&self) -> Vec<String> {
        let mut sent = self.sent().await;
        sent.retain(|line| line == WEEKLY);
        sent
    }

    /// What the state file says now.
    pub(crate) fn saved(&self) -> serde_json::Value {
        serde_json::from_str(&std::fs::read_to_string(self.store.join("state.json")).unwrap())
            .unwrap()
    }

    /// When the status file says the next report is due.
    fn next_due(&self) -> Option<SystemTime> {
        supervise::snapshot()
            .into_iter()
            .find(|task| task.name == self.alive.name())
            .unwrap()
            .next_due
    }
}

/// [`Healthy`] while the flag is clear; while it is set, no snapshot (SSH unreachable).
struct Flaky(Arc<std::sync::atomic::AtomicBool>);

#[async_trait::async_trait]
impl Provider for Flaky {
    fn name(&self) -> &str {
        "NAS"
    }

    async fn snapshot(&self) -> anyhow::Result<ProviderSnapshot> {
        if self.0.load(std::sync::atomic::Ordering::SeqCst) {
            anyhow::bail!("connection refused");
        }
        Healthy.snapshot().await
    }
}

fn at(time: &str) -> Option<SystemTime> {
    Some(SystemTime::from(utc(time)))
}

#[tokio::test]
async fn the_daily_report_goes_out_at_its_time_once_also_across_a_restart() {
    // Tuesday 1 December 2026; Berlin is UTC+1.
    let bench = Bench::new(&state_file("2026-11-30", 49)).await;
    let mut polls = bench.start().await;
    bench.poll(&mut polls, "2026-12-01T06:59:00Z").await;
    assert!(bench.sent().await.is_empty());
    assert_eq!(bench.next_due(), at("2026-12-01T07:00:00Z"));
    bench.poll(&mut polls, "2026-12-01T07:00:00Z").await;
    assert_eq!(bench.sent().await, [DAILY]);
    assert_eq!(bench.next_due(), at("2026-12-02T07:00:00Z"));
    bench.poll(&mut polls, "2026-12-01T07:01:00Z").await;
    assert_eq!(bench.sent().await, [DAILY]);
    assert_eq!(bench.saved()["last_daily_report"], "2026-12-01");
    assert_eq!(bench.saved()["last_weekly_report"], 49);
    // A restart later that morning: nothing again.
    let mut polls = bench.start().await;
    bench.poll(&mut polls, "2026-12-01T07:05:00Z").await;
    assert_eq!(bench.sent().await, [DAILY]);
    assert_eq!(bench.next_due(), at("2026-12-02T07:00:00Z"));
}

/// The plan's acceptance: a report whose time fell while the bot was down comes on catch-up
/// within its window (that day), once; a day the bot was down throughout is not made up.
#[tokio::test]
async fn a_daily_report_whose_time_passed_while_the_bot_was_down_comes_on_catch_up_once() {
    let bench = Bench::new(&state_file("2026-11-30", 49)).await;
    // Down over 08:00, up at 15:30.
    let mut polls = bench.start().await;
    bench.poll(&mut polls, "2026-12-01T14:30:00Z").await;
    bench.poll(&mut polls, "2026-12-01T14:31:00Z").await;
    assert_eq!(bench.sent().await, [DAILY]);
    let mut polls = bench.start().await;
    bench.poll(&mut polls, "2026-12-01T14:35:00Z").await;
    assert_eq!(bench.sent().await, [DAILY]);
    // Down all of 2 December, up at 00:30 on the 3rd: the 2nd's is over, the 3rd's not yet.
    let mut polls = bench.start().await;
    bench.poll(&mut polls, "2026-12-02T23:30:00Z").await;
    assert_eq!(bench.sent().await, [DAILY]);
    assert_eq!(bench.next_due(), at("2026-12-03T07:00:00Z"));
    bench.poll(&mut polls, "2026-12-03T07:30:00Z").await;
    assert_eq!(bench.sent().await, [DAILY, DAILY]);
    assert_eq!(bench.saved()["last_daily_report"], "2026-12-03");
}

#[tokio::test]
async fn the_weekly_summary_comes_on_its_day_from_midnight_once_and_that_day_only() {
    // Monday 30 November 2026 is in ISO week 49 (the daily reports go on, not counted here).
    let bench = Bench::new(&state_file("2026-11-29", 48)).await;
    let mut polls = bench.start().await;
    bench.poll(&mut polls, "2026-11-29T22:59:00Z").await;
    assert!(bench.weekly().await.is_empty());
    bench.poll(&mut polls, "2026-11-29T23:00:00Z").await;
    bench.poll(&mut polls, "2026-11-29T23:01:00Z").await;
    assert_eq!(bench.weekly().await, [WEEKLY]);
    assert_eq!(bench.saved()["last_weekly_report"], 49);
    let mut polls = bench.start().await;
    bench.poll(&mut polls, "2026-11-30T12:00:00Z").await;
    assert_eq!(bench.weekly().await, [WEEKLY]);

    // Down from Sunday until 23:30 on Monday: caught up, once.
    let late = Bench::new(&state_file("2026-11-29", 48)).await;
    let mut polls = late.start().await;
    late.poll(&mut polls, "2026-11-30T22:30:00Z").await;
    late.poll(&mut polls, "2026-11-30T22:31:00Z").await;
    assert_eq!(late.weekly().await, [WEEKLY]);

    // Down until Tuesday: that week's summary is not made up.
    let missed = Bench::new(&state_file("2026-11-29", 48)).await;
    let mut polls = missed.start().await;
    missed.poll(&mut polls, "2026-11-30T23:00:00Z").await;
    assert!(missed.weekly().await.is_empty());
    assert_eq!(missed.saved()["last_weekly_report"], 48);
}

/// Without a snapshot (the host unreachable) the daily report cannot be made, and that is a
/// fault, not a plan: its slot stays due in the status file (BotScheduledPostMissed after half
/// an hour, as with the image before the shared schedule), the round says why (the snapshot);
/// the first poll with a snapshot that day sends it, once.
#[tokio::test]
async fn without_a_snapshot_the_daily_report_stays_due_until_one_comes() {
    let bench = Bench::new(&state_file("2026-11-30", 49)).await;
    let down = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let mut polls = bench.start_with(Flaky(down.clone())).await;
    let dailies = |sent: Vec<String>| sent.into_iter().filter(|line| line == DAILY).count();
    bench.poll(&mut polls, "2026-12-01T07:00:00Z").await;
    bench.poll(&mut polls, "2026-12-01T07:40:00Z").await;
    assert_eq!(dailies(bench.sent().await), 0);
    assert_eq!(bench.next_due(), at("2026-12-01T07:00:00Z"));
    let task = supervise::snapshot()
        .into_iter()
        .find(|task| task.name == bench.alive.name())
        .unwrap();
    let reason = task.last_err_reason.unwrap();
    assert!(reason.starts_with("snapshot collection failed"), "{reason}");
    assert!(!reason.contains("daily report"), "{reason}");
    // The host answers again: the report goes out, once; tomorrow's is due.
    down.store(false, std::sync::atomic::Ordering::SeqCst);
    bench.poll(&mut polls, "2026-12-01T07:45:00Z").await;
    bench.poll(&mut polls, "2026-12-01T07:50:00Z").await;
    assert_eq!(dailies(bench.sent().await), 1);
    assert_eq!(bench.next_due(), at("2026-12-02T07:00:00Z"));
}

/// The state file as the image before this one leaves it (its `State::save`), every field set:
/// an alert in its cooldown and gone since 08:55, a parity check running, the reports of
/// Monday 30 November done, Prometheus failed twice, a backup seen.
const EVERY_FIELD: &str = r#"{
  "last_alert_sent": {
    "disk_temp_warn:sda": "2026-11-30T08:00:00Z"
  },
  "resolved_since": {
    "disk_temp_warn:sda": "2026-11-30T08:55:00Z"
  },
  "parity_action": "Parity check",
  "last_daily_report": "2026-11-30",
  "last_weekly_report": 49,
  "prometheus_failures": 2,
  "parity_syncing": true,
  "backups_ok": [
    "appdata"
  ],
  "backups_initialized": true
}"#;

#[tokio::test]
async fn a_state_file_with_every_field_the_image_before_wrote_is_carried_on() {
    let state = State {
        last_alert_sent: [("disk_temp_warn:sda".to_owned(), utc("2026-11-30T08:00:00Z"))].into(),
        resolved_since: [("disk_temp_warn:sda".to_owned(), utc("2026-11-30T08:55:00Z"))].into(),
        parity_action: Some("Parity check".to_owned()),
        last_daily_report: Some(chrono::NaiveDate::from_ymd_opt(2026, 11, 30).unwrap()),
        last_weekly_report: Some(49),
        prometheus_failures: 2,
        watchdog_seen: None,
        parity_syncing: true,
        backups_ok: ["appdata".to_owned()].into(),
        backups_initialized: true,
        // not written while empty: the file reads as before
        alert_messages: Vec::new(),
        quiets: Vec::new(),
        acknowledged: Default::default(),
        held_info: Default::default(),
        resident_notices: Default::default(),
        resident_sent: Vec::new(),
        resident_held_told: false,
        resident_directory_unreadable: None,
        house: Default::default(),
    };
    assert_eq!(serde_json::to_string_pretty(&state).unwrap(), EVERY_FIELD);

    // Monday 30 November, 10:00 in Berlin: both reports were made, the check has ended
    let bench = Bench::new(EVERY_FIELD).await;
    let mut polls = bench.start().await;
    bench.poll(&mut polls, "2026-11-30T09:00:00Z").await;
    assert_eq!(bench.sent().await, ["✅ **NAS**: Parity check completed"]);
    let saved = bench.saved();
    assert_eq!(saved["parity_syncing"], false);
    assert_eq!(saved["parity_action"], serde_json::Value::Null);
    assert_eq!(saved["last_daily_report"], "2026-11-30");
    assert_eq!(saved["last_weekly_report"], 49);
    assert_eq!(saved["prometheus_failures"], 2);
    assert_eq!(
        saved["backups_ok"],
        serde_json::json!([]),
        "the backup is gone, not news"
    );
    assert_eq!(saved["backups_initialized"], true);
    // gone since 08:55 (the alerts clear by the clock, not the poll's time): past its grace
    // now, so forgotten; without the file's time it would only start its grace now
    assert_eq!(saved["last_alert_sent"], serde_json::json!({}));
    assert_eq!(saved["resolved_since"], serde_json::json!({}));

    // a restart: nothing again
    let mut polls = bench.start().await;
    bench.poll(&mut polls, "2026-11-30T09:05:00Z").await;
    assert_eq!(bench.sent().await, ["✅ **NAS**: Parity check completed"]);
}

/// A stop between sending the reports and keeping that they went out: after the restart they
/// go again, each under the transaction of its slot, so the server makes no second message.
#[tokio::test]
async fn a_report_sent_again_after_a_stop_before_it_was_kept_is_one_message() {
    // Monday 30 November 2026 (ISO week 49): the daily report at 08:00, the weekly summary
    let before = state_file("2026-11-29", 48);
    let bench = Bench::new(&before).await;
    let mut polls = bench.start().await;
    bench.poll(&mut polls, "2026-11-30T07:00:00Z").await;
    assert_eq!(bench.sent().await.len(), 2);
    // as if the bot stopped before it kept them
    std::fs::write(bench.store.join("state.json"), &before).unwrap();
    let mut polls = bench.start().await;
    bench.poll(&mut polls, "2026-11-30T07:05:00Z").await;
    let sent = bench.sent().await;
    assert_eq!(sent.len(), 4, "sent again: {sent:?}");
    let mut made: Vec<String> = bench
        .server
        .requests_to("/send/m.room.message/")
        .await
        .into_iter()
        .map(|request| request.url.path().to_owned())
        .collect();
    made.sort();
    made.dedup();
    assert_eq!(made.len(), 2, "{made:?}");
}

/// Plan 6.9: the daily report ends with a monitoring line from the round's read of Prometheus,
/// and the `info` alerts, which are never a message of their own.
#[tokio::test]
async fn the_daily_report_says_how_the_monitoring_is_and_lists_the_info_alerts() {
    use crate::alert_tests::{fixture_alert, FakePrometheus};
    let bench = Bench::new(&state_file("2026-11-30", 49)).await;
    let prometheus = FakePrometheus::start().await;
    let mut polls = bench.start_configured(Healthy, prometheus.config()).await;
    let info = serde_json::json!({
        "labels": {"alertname": "PortSlow", "severity": "info", "switch": "sw-example"},
        "annotations": {"summary": "links at 100 Mbit/s for a week", "subject": "sw-example port 3"},
        "state": "firing", "activeAt": "2026-11-24T07:00:00Z", "value": "1e+00"
    });
    prometheus.firing_raw(vec![
        fixture_alert("ServiceDown"),
        fixture_alert("Watchdog"),
        info,
    ]);
    bench.poll(&mut polls, "2026-12-01T07:00:00Z").await;
    let daily = |bench_sent: Vec<mxbot_common::testing::Sent>| {
        bench_sent
            .into_iter()
            .map(|s| s.body().to_owned())
            .find(|body| body.starts_with(DAILY))
            .unwrap()
    };
    let report = daily(bench.server.sent().await);
    assert!(
        report.ends_with(
            "\n\n📡 **Monitoring**: Prometheus reachable, 1 alert open\n\
             ℹ️ **sw-example port 3**: links at 100 Mbit/s for a week"
        ),
        "{report}"
    );
    // the next day, Prometheus down
    prometheus.down();
    bench.poll(&mut polls, "2026-12-02T07:00:00Z").await;
    let sent = bench.server.sent().await;
    let report = sent
        .iter()
        .map(|s| s.body().to_owned())
        .rfind(|body| body.starts_with(DAILY))
        .unwrap();
    assert!(
        report
            .ends_with("\n\n📡 **Monitoring**: Prometheus not reachable, its alerts are not seen"),
        "{report}"
    );
}
