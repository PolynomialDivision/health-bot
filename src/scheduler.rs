use std::time::{Duration, SystemTime};

use chrono::{DateTime, Datelike, Utc};
use mxbot_common::{
    clock::Tz,
    format::Text,
    persist::NotSaved,
    schedule::{Delivery, Job, Ledger, Outcome, Rule, Runner, Slot},
    send::{Occurrence, SendKey},
    supervise::Alive,
};
use tracing::{error, info, warn};

use crate::{
    alerts,
    config::TimeOfDay,
    context::BotContext,
    prometheus,
    providers::{
        unraid::types::{HealthIssue, IssueLevel, UnraidSnapshot},
        ProviderSnapshot,
    },
    reports,
};

/// The daily report's job, and its entry in the state file (`last_daily_report`).
const DAILY: &str = "daily report";
/// The weekly summary's job (`last_weekly_report`).
const WEEKLY: &str = "weekly summary";
/// A report not sent (or no snapshot to make it from) is looked at again at the next poll.
const NEXT_POLL: Duration = Duration::from_secs(1);

/// Background scheduler: polls Unraid, processes alerts, fires scheduled reports.
pub async fn run(ctx: BotContext, alive: Alive) {
    info!("Health-bot scheduler started");
    alive.expect_every(std::time::Duration::from_secs(
        ctx.config.schedule.poll_interval_secs,
    ));
    let mut polls = Polls::new(ctx.clone());
    loop {
        alive.tick();
        polls.round(Utc::now(), &alive).await;
        tokio::time::sleep(tokio::time::Duration::from_secs(
            ctx.config.schedule.poll_interval_secs,
        ))
        .await;
    }
}

/// The polls of the scheduler, one round at a time (`now`: when it runs), and the two reports
/// as jobs of the shared schedule the polls feed: each runs in the first poll that finds it
/// due, with that poll's snapshot.
pub(crate) struct Polls {
    ctx: BotContext,
    daily: Runner,
    weekly: Runner,
}

impl Polls {
    pub(crate) fn new(ctx: BotContext) -> Self {
        let schedule = &ctx.config.schedule;
        let (zone, at, day) = (
            ctx.zone,
            schedule.daily_report_time,
            schedule.weekly_summary_day,
        );
        // From its time on, once a day: a poll that misses the minute (a slow snapshot, a
        // failed one, a restart, a skipped DST hour) still sends it later that day.
        let daily = Job::new(
            DAILY,
            zone,
            Delivery::AtLeastOnce,
            Duration::ZERO,
            move || Some(Rule::daily(at)),
        )
        .until_day_end();
        // On its weekday from midnight on, once a week.
        let weekly = Job::new(
            WEEKLY,
            zone,
            Delivery::AtLeastOnce,
            Duration::ZERO,
            move || {
                Some(Rule::Weekly {
                    day,
                    at: TimeOfDay::new(0, 0),
                })
            },
        )
        .until_day_end();
        Self {
            ctx,
            daily: Runner::new(daily),
            weekly: Runner::new(weekly),
        }
    }

    /// The context the polls run in (tests change its state between polls).
    #[cfg(test)]
    pub(crate) fn context(&self) -> &BotContext {
        &self.ctx
    }

    /// One poll at `now`, reported to `alive` for the status file: the round's outcome and
    /// when the daily report is due next.
    pub(crate) async fn round(&mut self, now: DateTime<Utc>, alive: &Alive) {
        let ctx = &self.ctx;
        let (mut round, snapshot, monitoring) = tick(ctx).await;
        let unraid = snapshot.as_ref().and_then(|s| s.data.as_unraid());
        let ledger = Reports::new(ctx);
        let local = now.with_timezone(&ctx.zone.tz());
        let mut daily = |slot: Slot| send_daily(ctx, unraid, monitoring.as_ref(), local, slot);
        let polled = self.daily.poll(&ledger, now, &mut daily).await;
        // without a snapshot the round already says why
        if let (Some(_), Some((_, Outcome::RetryIn(_)))) = (unraid, &polled.ran) {
            round.problem("daily report not sent");
        }
        alive.next_due(polled.due.map(SystemTime::from));
        let mut weekly = |slot: Slot| send_weekly(ctx, unraid, slot);
        let polled = self.weekly.poll(&ledger, now, &mut weekly).await;
        if let (Some(_), Some((_, Outcome::RetryIn(_)))) = (unraid, &polled.ran) {
            round.problem("weekly summary not sent");
        }
        if let Some(error) = ledger.unsaved() {
            round.problem(format!("state not saved: {error}"));
        }
        round.report(alive);
    }
}

/// Which report went out when: the state file's `last_daily_report` (the date) and
/// `last_weekly_report` (the ISO week, without its year), as before.
struct Reports<'a> {
    ctx: &'a BotContext,
    /// Why recording a report failed (it counts as sent in this process all the same).
    unsaved: std::sync::Mutex<Option<String>>,
}

impl<'a> Reports<'a> {
    fn new(ctx: &'a BotContext) -> Self {
        Self {
            ctx,
            unsaved: std::sync::Mutex::new(None),
        }
    }

    fn unsaved(&self) -> Option<String> {
        self.unsaved
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
    }
}

impl Ledger for Reports<'_> {
    async fn is_done(&self, entry: &str, slot: &Slot) -> anyhow::Result<bool> {
        let date = slot.local.date();
        Ok(self.ctx.state.read(|state| {
            if entry == DAILY {
                state.last_daily_report == Some(date)
            } else {
                state.last_weekly_report == Some(date.iso_week().week())
            }
        }))
    }

    async fn mark_done(&self, entry: &str, slot: &Slot) -> anyhow::Result<()> {
        let date = slot.local.date();
        let saved = self
            .ctx
            .state
            .change(|state| {
                if entry == DAILY {
                    state.last_daily_report = Some(date);
                } else {
                    state.last_weekly_report = Some(date.iso_week().week());
                }
            })
            .await
            .map_err(NotSaved::into_error);
        if let Err(error) = &saved {
            *self.unsaved.lock().unwrap_or_else(|e| e.into_inner()) = Some(format!("{error:#}"));
        }
        saved
    }
}

/// What a round read from Prometheus.
#[derive(Default, Clone)]
struct PromRead {
    /// Its firing alerts as issues (the Watchdog taken out), and the bot's own about it.
    issues: Vec<HealthIssue>,
    details: alerts::Details,
    /// Whether what it reports can be trusted this round: read, and evaluated (its Watchdog
    /// there, once one was seen). Otherwise the alerts it does not report keep their state.
    seen: bool,
    /// Whether it answered at all.
    answered: bool,
    /// The groups its firing data-source alerts blind (`blinds`).
    blinds: Vec<String>,
    /// Whether it evaluates its rules (its Watchdog fresh, or never seen).
    evaluating: bool,
    /// Its firing `info` alerts, for the daily report.
    info: Vec<crate::state::Detail>,
    /// Its firing alerts for one resident each: in none of the above, never in a room.
    residents: Vec<prometheus::Alert>,
}

/// Prometheus' firing alerts, read on their own (also when the host's snapshot fails), and
/// whether they could be read. Unreachable is reported after three failed reads in a row: one
/// slow answer or a restart of Prometheus is no news. Once its `Watchdog` was seen, an answer
/// without it (or with an old one) is not trusted, and five minutes of that are reported.
async fn prometheus_issues(ctx: &BotContext) -> PromRead {
    let Some(prom) = &ctx.config.prometheus else {
        return PromRead {
            seen: true,
            ..PromRead::default()
        };
    };
    let timeout = std::time::Duration::from_secs(prom.timeout_secs);
    let grafana = ctx.config.links.grafana_url.as_deref();
    match prometheus::firing(&prom.url, timeout, grafana).await {
        Ok(mut firing) => {
            let now = ctx.clock.now();
            let (watchdog, started) = prometheus::take_watchdog(&mut firing, now);
            let last_seen = ctx
                .state
                .change(|state| {
                    state.prometheus_failures = 0;
                    if watchdog == prometheus::Watchdog::Fresh {
                        state.watchdog_seen = Some(now);
                    }
                    state.watchdog_seen
                })
                .await
                .unwrap_or_else(|not_saved| not_saved.value);
            let mut read = PromRead {
                answered: true,
                seen: true,
                evaluating: true,
                ..PromRead::default()
            };
            if watchdog != prometheus::Watchdog::Fresh {
                if let Some(last) = last_seen {
                    warn!(
                        ?watchdog,
                        "Prometheus answers without a fresh Watchdog: its alerts are held"
                    );
                    read.seen = false;
                    read.evaluating = false;
                    if (now - last).num_seconds() >= prometheus::WATCHDOG_STALE_SECS {
                        read.issues.push(prometheus::not_evaluating(last, now));
                    }
                }
            }
            // just (re)started: an alert with a `for:` is pending again for a while, not over
            if let Some(started) = started.filter(|_| watchdog == prometheus::Watchdog::Fresh) {
                if (now - started).num_seconds() < prometheus::RESTART_HOLD_SECS {
                    read.seen = false;
                }
            }
            for alert in firing {
                if alert.resident.is_some() {
                    read.residents.push(alert);
                    continue;
                }
                // with [house], an alert for the house is the house loop's (src/house.rs) alone;
                // without it, it goes to the admins like any other
                if alert.house.is_some() && ctx.config.house.is_some() {
                    continue;
                }
                if alert.issue.level == IssueLevel::Info {
                    read.info.push(alert.detail.clone());
                }
                read.blinds.extend(alert.blinds.iter().cloned());
                read.details.insert(alert.issue.code.clone(), alert.detail);
                read.issues.push(alert.issue);
            }
            read
        }
        Err(e) => {
            warn!("Prometheus alerts not read: {e:#}");
            let failures = ctx
                .state
                .change(|state| {
                    state.prometheus_failures += 1;
                    state.prometheus_failures
                })
                .await
                .unwrap_or_else(|not_saved| not_saved.value);
            let issues = if failures >= 3 {
                vec![prometheus::unreachable(&e)]
            } else {
                Vec::new()
            };
            PromRead {
                issues,
                ..PromRead::default()
            }
        }
    }
}

/// How a round went, for the status file (the round does not depend on it).
#[derive(Debug, PartialEq, Eq)]
enum Round {
    /// Collected and handled.
    Done,
    /// No provider (or not an Unraid one): nothing to watch.
    Idle,
    /// Done in part: what did not work.
    Problems(Vec<String>),
}

impl Round {
    fn problem(&mut self, what: impl Into<String>) {
        match self {
            Round::Problems(problems) => problems.push(what.into()),
            _ => *self = Round::Problems(vec![what.into()]),
        }
    }

    fn report(self, alive: &Alive) {
        match self {
            Round::Done => alive.ok(),
            Round::Idle => alive.idle(),
            Round::Problems(problems) => alive.failed(problems.join("; ")),
        }
    }
}

/// One poll of the host and Prometheus: alerts, parity and backup events. Returns how it went
/// and the snapshot, if one was taken (the reports are made from it).
async fn tick(ctx: &BotContext) -> (Round, Option<ProviderSnapshot>, Option<Monitoring>) {
    let provider = match ctx.providers.first() {
        Some(p) => p,
        None => return (Round::Idle, None, None),
    };

    let prom = prometheus_issues(ctx).await;
    crate::residents::process(ctx, &prom.residents, prom.seen).await;
    // after the round's alerts: what they hold as information is in it
    let monitoring = |ctx: &BotContext, prom: &PromRead| {
        ctx.config
            .prometheus
            .as_ref()
            .map(|_| Monitoring::of(ctx, prom))
    };
    let (prom_issues, mut details, prom_seen) =
        (prom.issues.clone(), prom.details.clone(), prom.seen);
    let mut round = Round::Done;
    if !prom.answered && ctx.config.prometheus.is_some() {
        round.problem("Prometheus alerts not read");
    }
    // A source that did not answer leaves its codes' cooldowns as they are (process_alerts),
    // and so does a group a firing data-source alert blinds (`blinds`: its data is missing,
    // which is not the fault being gone).
    let blinded = blinded_codes(ctx, &prom.blinds);
    let prom_unknown =
        move |code: &str| (!prom_seen && code.starts_with("prometheus:")) || blinded.contains(code);

    let snap = match provider.snapshot().await {
        Ok(s) => s,
        Err(e) => {
            warn!("Snapshot collection failed: {e:#}");
            // The alerts of Prometheus still go out, with the SSH failure (one call: it is an
            // issue like the others, with their cooldown); the host's own codes are unknown
            // this round.
            let host_unknown = |code: &str| {
                (code != SSH_UNAVAILABLE && !code.starts_with("prometheus")) || prom_unknown(code)
            };
            let mut issues = vec![ssh_unavailable(&e)];
            issues.extend(prom_issues);
            let server = &ctx.config.unraid.name;
            alerts::process_alerts(ctx, &issues, &details, server, &host_unknown).await;
            round.problem(format!("snapshot collection failed: {e:#}"));
            return (round, None, monitoring(ctx, &prom));
        }
    };

    let Some(unraid) = snap.data.as_unraid() else {
        return (Round::Idle, None, monitoring(ctx, &prom));
    };

    // Process alerts (dedup inside), the firing Prometheus alerts with them: one call, because
    // it forgets the state of every issue not in the list (a second call would resend these).
    // Containers that could not be read this round keep their alerts' state, and so do the
    // disks without SMART data (spun down: smartctl -n standby does not wake them).
    let mut issues = snap.issues.clone();
    issues.extend(prom_issues);
    details.extend(alerts::host_details(&snap.issues));
    let docker_read = unraid.docker_read;
    let unread_disks: Vec<String> = unraid
        .disks
        .iter()
        .filter(|d| d.smart.is_none())
        .map(|d| d.device.clone())
        .collect();
    let unknown = move |code: &str| {
        prom_unknown(code)
            || unread_container(docker_read, code)
            || unread_smart(&unread_disks, code)
    };
    alerts::process_alerts(ctx, &issues, &details, &snap.provider, &unknown).await;

    // Parity and backup transition events
    notify_parity_events(ctx, unraid).await;
    notify_backup_events(ctx, unraid).await;

    let monitoring = monitoring(ctx, &prom);
    (round, Some(snap), monitoring)
}

/// The codes on alert messages whose group one of `blinds` covers.
fn blinded_codes(ctx: &BotContext, blinds: &[String]) -> std::collections::HashSet<String> {
    if blinds.is_empty() {
        return Default::default();
    }
    ctx.state.read(|state| {
        state
            .alert_messages
            .iter()
            .flat_map(|message| &message.lines)
            .filter(|line| {
                let group = line.detail.as_ref().and_then(|d| d.group.as_deref());
                group.is_some_and(|g| blinds.iter().any(|b| alerts::covers(b, g)))
            })
            .map(|line| line.code.clone())
            .collect()
    })
}

/// What the daily report says about the monitoring (plan 6.9): one line from the round's read
/// of Prometheus, its `info` alerts (never a message of their own), and its warnings about
/// itself held as information (the evaluation's run E6, `alerts::hold_as_info`).
pub(crate) struct Monitoring {
    line: String,
    /// (subject, text) of each.
    info: Vec<(String, String)>,
}

impl Monitoring {
    fn of(ctx: &BotContext, read: &PromRead) -> Self {
        let now = ctx.clock.now();
        let held = ctx.state.read(|s| s.held_info.clone());
        let open = read
            .issues
            .iter()
            .filter(|i| i.code.starts_with("prometheus:") && i.level != IssueLevel::Info)
            .filter(|i| !held.get(&i.code).is_some_and(|h| h.gone.is_none()))
            .count();
        let held = ctx.state.read(|s| {
            s.quiets
                .iter()
                .filter(|q| q.ended.is_none())
                .flat_map(|q| &q.held)
                .filter(|l| l.resolved.is_none())
                .count()
        });
        let alerts = |n: usize| match n {
            1 => "1 alert".to_owned(),
            n => format!("{n} alerts"),
        };
        let line = match (read.answered, read.evaluating) {
            (false, _) => "Prometheus not reachable, its alerts are not seen".to_owned(),
            (true, false) => "Prometheus answers but evaluates no rules".to_owned(),
            (true, true) => {
                let mut line = format!("Prometheus reachable, {} open", alerts(open));
                if held > 0 {
                    line.push_str(&format!(", {held} held by a quiet"));
                }
                line
            }
        };
        let mut info: Vec<(String, String)> = read
            .info
            .iter()
            .map(|info| {
                (
                    info.subject
                        .clone()
                        .unwrap_or_else(|| "Prometheus".to_owned()),
                    info.summary.clone(),
                )
            })
            .collect();
        info.extend(
            ctx.state
                .read(|s| alerts::held_info_lines(s, now, ctx.zone)),
        );
        Self { line, info }
    }

    /// Its lines under the report.
    fn append_to(&self, text: Text) -> Text {
        let mut text = text
            .markup("\n\n📡 **Monitoring**: ")
            .push(self.line.clone());
        for (subject, info) in &self.info {
            text = text
                .markup("\nℹ️ ")
                .bold(subject.clone())
                .push(format!(": {info}"));
        }
        text
    }
}

const SSH_UNAVAILABLE: &str = "ssh_unavailable";

/// The issue when no snapshot could be taken (no SSH connection, or it broke off).
fn ssh_unavailable(error: &anyhow::Error) -> HealthIssue {
    HealthIssue {
        level: IssueLevel::Critical,
        code: SSH_UNAVAILABLE.to_owned(),
        message: format!("Cannot collect data via SSH ({error:#}). Monitoring unavailable."),
        deduction: 0,
        value: None,
    }
}

/// Whether `code` is a container's, in a round whose `docker inspect` was unreadable.
fn unread_container(docker_read: bool, code: &str) -> bool {
    !docker_read && code.starts_with("container_")
}

/// Whether `code` is a SMART alert of a disk whose SMART was not read this round.
fn unread_smart(unread_disks: &[String], code: &str) -> bool {
    match code.split_once(':') {
        Some(("disk_smart_fail" | "disk_realloc" | "disk_pending", device)) => {
            unread_disks.iter().any(|d| d == device)
        }
        _ => false,
    }
}

/// Send the daily report (its header with the time `local`) from the poll's snapshot; without
/// one, it is tried again at the next poll and stays due (no snapshot is a fault, not a plan:
/// the status file shows it as late).
async fn send_daily(
    ctx: &BotContext,
    unraid: Option<&UnraidSnapshot>,
    monitoring: Option<&Monitoring>,
    local: DateTime<Tz>,
    slot: Slot,
) -> Outcome {
    let Some(unraid) = unraid else {
        return Outcome::RetryIn(NEXT_POLL);
    };
    info!("Firing daily health report");
    // what an admin acknowledged is named in one line of its own, not as an issue
    let now = ctx.clock.now();
    let (acknowledged, line) = ctx.state.read(|state| {
        let holding: Vec<String> = state
            .acknowledged
            .iter()
            .filter(|(_, ack)| ack.holds(now))
            .map(|(code, _)| code.clone())
            .collect();
        (holding, alerts::acknowledged_line(state, now))
    });
    let mut shown = unraid.clone();
    shown
        .issues
        .retain(|issue| !acknowledged.contains(&issue.code));
    let report = Text::new().trusted_markup(reports::daily_report(&shown, &local));
    let report = match monitoring {
        Some(monitoring) => monitoring.append_to(report),
        None => report,
    };
    let report = match (line, monitoring.is_some()) {
        (Some(line), true) => report.markup("\n🔕 **Acknowledged**: ").push(line),
        (Some(line), false) => report.markup("\n\n🔕 **Acknowledged**: ").push(line),
        (None, _) => report,
    };
    // Recorded only once it is out: a failed send is tried again at the next poll, under the
    // slot's key (a stop before it was recorded sends no second report either).
    let key = SendKey::new("health:daily", Occurrence::id(slot.key()));
    let report = crate::format::message(report);
    match alerts::post_to_room(ctx, &ctx.room_id, &report, &key).await {
        Ok(()) => Outcome::Done,
        Err(e) => {
            error!("Failed to send the daily report: {e}");
            Outcome::RetryIn(NEXT_POLL)
        }
    }
}

/// Send the weekly summary from the poll's snapshot; without one, it is tried again at the
/// next poll ([`send_daily`]).
async fn send_weekly(ctx: &BotContext, unraid: Option<&UnraidSnapshot>, slot: Slot) -> Outcome {
    let Some(unraid) = unraid else {
        return Outcome::RetryIn(NEXT_POLL);
    };
    info!("Firing weekly health summary");
    let report = format_weekly(unraid);
    let key = SendKey::new("health:weekly", Occurrence::id(slot.key()));
    match alerts::send_to_room(ctx, &ctx.room_id, &report, &key).await {
        Ok(()) => Outcome::Done,
        Err(e) => {
            error!("Failed to send the weekly summary: {e}");
            Outcome::RetryIn(NEXT_POLL)
        }
    }
}

fn format_weekly(unraid: &crate::providers::unraid::types::UnraidSnapshot) -> String {
    use crate::format::{bytes_human, score_emoji};
    let emoji = score_emoji(unraid.health_score);
    let data_disks: Vec<_> = unraid
        .disks
        .iter()
        .filter(|d| !d.is_parity() && !d.is_cache())
        .collect();
    let total_bytes: u64 = data_disks.iter().map(|d| d.size_bytes).sum();
    let used_bytes: u64 = data_disks.iter().filter_map(|d| d.used_bytes).sum();
    let used_pct = (used_bytes * 100).checked_div(total_bytes).unwrap_or(0);

    format!(
        "📊 **Weekly Summary: {}**\n\
         {emoji} Score: {}/100\n\
         Array: {} · {} disks\n\
         Storage: {}% used ({} / {})\n\
         Open issues: {}",
        unraid.server_name,
        unraid.health_score,
        unraid.array.state.label(),
        unraid.array.num_disks,
        used_pct,
        bytes_human(used_bytes),
        bytes_human(total_bytes),
        unraid.issues.len(),
    )
}

/// The message for a parity sync that started or ended between two polls, if one did.
/// `started_as`: the action remembered from its start (once it ends, the array no longer
/// says what it was).
fn parity_event(
    server: &str,
    was_syncing: bool,
    now_action: Option<&str>,
    started_as: Option<&str>,
) -> Option<String> {
    match (was_syncing, now_action) {
        (false, Some(action)) => Some(format!("🔄 **{server}**: {action} started")),
        (true, None) => Some(format!(
            "✅ **{server}**: {} completed",
            started_as.unwrap_or("Parity sync")
        )),
        _ => None,
    }
}

async fn notify_parity_events(
    ctx: &BotContext,
    unraid: &crate::providers::unraid::types::UnraidSnapshot,
) {
    let now_action = unraid
        .array
        .sync_progress
        .map(|_| unraid.array.sync_action.as_deref().unwrap_or("Parity sync"));
    let (was_syncing, started_as) = ctx
        .state
        .read(|state| (state.parity_syncing, state.parity_action.clone()));

    if let Some(msg) = parity_event(
        &unraid.server_name,
        was_syncing,
        now_action,
        started_as.as_deref(),
    ) {
        // Not sent: the change stays unrecorded, and is tried again on the next tick.
        if let Err(e) = alerts::send_to_room(ctx, &ctx.room_id, &msg, &SendKey::fresh()).await {
            error!("Failed to send parity event notification: {e}");
            return;
        }
    }

    // written only when it changed
    let action = now_action.map(str::to_owned);
    ctx.state
        .change(|state| {
            state.parity_syncing = now_action.is_some();
            state.parity_action = action;
        })
        .await
        .ok();
}

async fn notify_backup_events(
    ctx: &BotContext,
    unraid: &crate::providers::unraid::types::UnraidSnapshot,
) {
    use crate::providers::unraid::types::BackupStatus;

    let mut msgs: Vec<(String, String)> = Vec::new();

    ctx.state.read(|state| {
        if state.backups_initialized {
            for b in &unraid.backups {
                let was_ok = state.backups_ok.contains(&b.name);
                let now_ok = b.status == BackupStatus::Ok;
                if !was_ok && now_ok {
                    msgs.push((
                        b.name.clone(),
                        format!(
                            "✅ **{}**: Backup completed: {}",
                            unraid.server_name, b.name
                        ),
                    ));
                }
            }
        }
    });

    let mut now_ok: std::collections::HashSet<String> = unraid
        .backups
        .iter()
        .filter(|b| b.status == BackupStatus::Ok)
        .map(|b| b.name.clone())
        .collect();

    for (name, msg) in &msgs {
        // Not sent: it does not count as seen, and is tried again on the next tick.
        if let Err(e) = alerts::send_to_room(ctx, &ctx.room_id, msg, &SendKey::fresh()).await {
            error!("Failed to send backup event notification: {e}");
            now_ok.remove(name);
        }
    }

    // written only when it changed
    ctx.state
        .change(|state| {
            state.backups_ok = now_ok;
            state.backups_initialized = true;
        })
        .await
        .ok();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_parity_sync_is_announced_at_start_and_end_with_its_name() {
        assert_eq!(
            parity_event("tower", false, Some("Parity check"), None).as_deref(),
            Some("🔄 **tower**: Parity check started")
        );
        assert_eq!(
            parity_event("tower", true, Some("Parity check"), Some("Parity check")),
            None
        );
        // The array no longer names it once done: the remembered name.
        assert_eq!(
            parity_event("tower", true, None, Some("Parity rebuild")).as_deref(),
            Some("✅ **tower**: Parity rebuild completed")
        );
        assert_eq!(
            parity_event("tower", true, None, None).as_deref(),
            Some("✅ **tower**: Parity sync completed")
        );
        assert_eq!(parity_event("tower", false, None, None), None);
    }

    #[test]
    fn unknown_codes_of_a_round() {
        // SSH failed: the host's codes are unknown, the SSH issue and Prometheus' are not.
        assert!(unread_container(false, "container_exited:db"));
        assert!(!unread_container(true, "container_exited:db"));
        assert!(!unread_container(false, "disk_status:sda"));
        // A spun-down disk keeps its SMART alerts, not its others; other disks keep nothing.
        let asleep = vec!["sdb".to_owned()];
        assert!(unread_smart(&asleep, "disk_realloc:sdb"));
        assert!(unread_smart(&asleep, "disk_smart_fail:sdb"));
        assert!(unread_smart(&asleep, "disk_pending:sdb"));
        assert!(!unread_smart(&asleep, "disk_temp_crit:sdb"));
        assert!(!unread_smart(&asleep, "disk_realloc:sda"));
        assert!(!unread_smart(&asleep, "disk_realloc:sdbb"));
        let e = anyhow::anyhow!("connection refused");
        let issue = ssh_unavailable(&e);
        assert_eq!(issue.code, SSH_UNAVAILABLE);
        assert_eq!(issue.level, IssueLevel::Critical);
        assert!(issue.message.contains("connection refused"));
    }

    #[test]
    fn rounds_are_reported_for_the_status_file() {
        use mxbot_common::supervise::{report, snapshot};
        let alive = report("health scheduler under test");
        Round::Done.report(&alive);
        Round::Idle.report(&alive);
        let mut round = Round::Done;
        round.problem("Prometheus alerts not read");
        round.problem("daily report not sent");
        round.report(&alive);
        let task = snapshot()
            .into_iter()
            .find(|t| t.name == "health scheduler under test")
            .unwrap();
        assert_eq!(
            (task.ok_total, task.idle_total, task.failed_total),
            (1, 1, 1)
        );
        assert_eq!(
            task.last_err_reason.as_deref(),
            Some("Prometheus alerts not read; daily report not sent")
        );
    }
}
