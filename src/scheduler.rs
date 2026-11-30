use chrono::{Datelike, NaiveDate, NaiveDateTime, NaiveTime, TimeZone, Weekday};
use mxbot_common::supervise::Alive;
use tracing::{error, info, warn};

use crate::{
    alerts,
    config::TimeOfDay,
    context::BotContext,
    prometheus,
    providers::unraid::types::{HealthIssue, IssueLevel},
    reports,
};

/// Background scheduler: polls Unraid, processes alerts, fires scheduled reports.
pub async fn run(ctx: BotContext, alive: Alive) {
    info!("Health-bot scheduler started");
    alive.expect_every(std::time::Duration::from_secs(
        ctx.config.schedule.poll_interval_secs,
    ));
    let mut polls = Polls::new(ctx.clone());
    loop {
        alive.tick();
        polls.round(chrono::Utc::now(), &alive).await;
        tokio::time::sleep(tokio::time::Duration::from_secs(
            ctx.config.schedule.poll_interval_secs,
        ))
        .await;
    }
}

/// The polls of the scheduler, one round at a time (`now`: when it runs).
pub(crate) struct Polls {
    ctx: BotContext,
}

impl Polls {
    pub(crate) fn new(ctx: BotContext) -> Self {
        Self { ctx }
    }

    /// One poll at `now`, reported to `alive` for the status file.
    pub(crate) async fn round(&mut self, now: chrono::DateTime<chrono::Utc>, alive: &Alive) {
        let ctx = &self.ctx;
        match tick(ctx, now).await {
            Ok(round) => round.report(alive),
            Err(e) => {
                error!("Scheduler error: {e}");
                alive.failed(format!("scheduler error: {e:#}"));
            }
        }
        report_daily_due(ctx, alive, now).await;
    }
}

/// Prometheus' firing alerts, read on their own (also when the host's snapshot fails), and
/// whether they could be read. Unreachable is reported after three failed reads in a row: one
/// slow answer or a restart of Prometheus is no news.
async fn prometheus_issues(ctx: &BotContext) -> (Vec<HealthIssue>, bool) {
    let Some(prom) = &ctx.config.prometheus else {
        return (Vec::new(), true);
    };
    match prometheus::firing(&prom.url, std::time::Duration::from_secs(prom.timeout_secs)).await {
        Ok(firing) => {
            ctx.state.lock().await.prometheus_failures = 0;
            (firing, true)
        }
        Err(e) => {
            warn!("Prometheus alerts not read: {e:#}");
            let failures = {
                let mut state = ctx.state.lock().await;
                state.prometheus_failures += 1;
                state.prometheus_failures
            };
            let issues = if failures >= 3 {
                vec![prometheus::unreachable(&e)]
            } else {
                Vec::new()
            };
            (issues, false)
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

/// The daily report's next due time for the status file: today's time until it is out,
/// then tomorrow's.
async fn report_daily_due(ctx: &BotContext, alive: &Alive, now: chrono::DateTime<chrono::Utc>) {
    let schedule = &ctx.config.schedule;
    let local = now.with_timezone(&schedule.timezone);
    let last = ctx.state.lock().await.last_daily_report;
    let next = next_daily(local.naive_local(), schedule.daily_report_time, last);
    let due = schedule
        .timezone
        .from_local_datetime(&next)
        .earliest()
        .map(|at| std::time::SystemTime::from(at.with_timezone(&chrono::Utc)));
    alive.next_due(due);
}

/// When the daily report is due next (local time): today at its time unless it went out
/// today (also when that time has passed: it is still due), else tomorrow.
fn next_daily(now: NaiveDateTime, at: TimeOfDay, last: Option<NaiveDate>) -> NaiveDateTime {
    let fire = NaiveTime::from_hms_opt(at.hour, at.minute, 0).expect("TimeOfDay is valid");
    if last == Some(now.date()) {
        (now.date() + chrono::Days::new(1)).and_time(fire)
    } else {
        now.date().and_time(fire)
    }
}

async fn tick(ctx: &BotContext, now: chrono::DateTime<chrono::Utc>) -> anyhow::Result<Round> {
    let provider = match ctx.providers.first() {
        Some(p) => p,
        None => return Ok(Round::Idle),
    };

    let (prom_issues, prom_seen) = prometheus_issues(ctx).await;
    let mut round = Round::Done;
    if !prom_seen {
        round.problem("Prometheus alerts not read");
    }
    // A source that did not answer leaves its codes' cooldowns as they are (process_alerts).
    let prom_unknown = move |code: &str| !prom_seen && code.starts_with("prometheus:");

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
            alerts::process_alerts(ctx, &issues, &ctx.config.unraid.name, &host_unknown).await;
            round.problem(format!("snapshot collection failed: {e:#}"));
            return Ok(round);
        }
    };

    let Some(unraid) = snap.data.as_unraid() else {
        return Ok(Round::Idle);
    };

    // Process alerts (dedup inside), the firing Prometheus alerts with them: one call, because
    // it forgets the state of every issue not in the list (a second call would resend these).
    // Containers that could not be read this round keep their alerts' state, and so do the
    // disks without SMART data (spun down: smartctl -n standby does not wake them).
    let mut issues = snap.issues.clone();
    issues.extend(prom_issues);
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
    alerts::process_alerts(ctx, &issues, &snap.provider, &unknown).await;

    // Parity and backup transition events
    notify_parity_events(ctx, unraid).await;
    notify_backup_events(ctx, unraid).await;

    // Scheduled daily report
    if !maybe_daily_report(ctx, unraid, now).await? {
        round.problem("daily report not sent");
    }

    // Weekly summary
    if !maybe_weekly_report(ctx, unraid, now).await? {
        round.problem("weekly summary not sent");
    }

    Ok(round)
}

const SSH_UNAVAILABLE: &str = "ssh_unavailable";

/// The issue when no snapshot could be taken (no SSH connection, or it broke off).
fn ssh_unavailable(error: &anyhow::Error) -> HealthIssue {
    HealthIssue {
        level: IssueLevel::Critical,
        code: SSH_UNAVAILABLE.to_owned(),
        message: format!("Cannot collect data via SSH ({error:#}). Monitoring unavailable."),
        deduction: 0,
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

/// Whether the daily report is due at `now`: from its time on, once a day. A tick that misses
/// the exact minute (a slow snapshot, a failed one, a restart, a skipped DST hour) still sends
/// it later that day.
fn daily_due(now: NaiveDateTime, at: TimeOfDay, last: Option<NaiveDate>) -> bool {
    let fire = NaiveTime::from_hms_opt(at.hour, at.minute, 0).expect("TimeOfDay is valid");
    now.time() >= fire && last != Some(now.date())
}

/// Whether the weekly summary is due at `now`: on its weekday from midnight on, once a week.
fn weekly_due(now: NaiveDateTime, day: Weekday, last: Option<u32>) -> bool {
    now.weekday() == day && last != Some(now.iso_week().week())
}

/// Sends the daily report when due; `false` when it was due and could not be sent.
async fn maybe_daily_report(
    ctx: &BotContext,
    unraid: &crate::providers::unraid::types::UnraidSnapshot,
    now: chrono::DateTime<chrono::Utc>,
) -> anyhow::Result<bool> {
    let schedule = &ctx.config.schedule;
    let local = now.with_timezone(&schedule.timezone);
    let last = ctx.state.lock().await.last_daily_report;
    if !daily_due(local.naive_local(), schedule.daily_report_time, last) {
        return Ok(true);
    }

    info!("Firing daily health report");
    let report = reports::daily_report(unraid, &local);
    // Recorded only once it is out: a failed send is tried again on the next tick.
    if let Err(e) = alerts::send_to_room(ctx, &ctx.room_id, &report).await {
        error!("Failed to send the daily report: {e}");
        return Ok(false);
    }

    let mut state = ctx.state.lock().await;
    state.last_daily_report = Some(local.date_naive());
    state.save(&ctx.state_path).await?;

    Ok(true)
}

/// Sends the weekly summary when due; `false` when it was due and could not be sent.
async fn maybe_weekly_report(
    ctx: &BotContext,
    unraid: &crate::providers::unraid::types::UnraidSnapshot,
    now: chrono::DateTime<chrono::Utc>,
) -> anyhow::Result<bool> {
    let schedule = &ctx.config.schedule;
    let local = now.with_timezone(&schedule.timezone);
    let last = ctx.state.lock().await.last_weekly_report;
    if !weekly_due(local.naive_local(), schedule.weekly_summary_day, last) {
        return Ok(true);
    }

    info!("Firing weekly health summary");
    let report = format_weekly(unraid);
    if let Err(e) = alerts::send_to_room(ctx, &ctx.room_id, &report).await {
        error!("Failed to send the weekly summary: {e}");
        return Ok(false);
    }

    let mut state = ctx.state.lock().await;
    state.last_weekly_report = Some(local.iso_week().week());
    state.save(&ctx.state_path).await?;

    Ok(true)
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
    let (was_syncing, started_as) = {
        let state = ctx.state.lock().await;
        (state.parity_syncing, state.parity_action.clone())
    };

    if let Some(msg) = parity_event(
        &unraid.server_name,
        was_syncing,
        now_action,
        started_as.as_deref(),
    ) {
        // Not sent: the change stays unrecorded, and is tried again on the next tick.
        if let Err(e) = alerts::send_to_room(ctx, &ctx.room_id, &msg).await {
            error!("Failed to send parity event notification: {e}");
            return;
        }
    }

    let mut state = ctx.state.lock().await;
    let action = now_action.map(str::to_owned);
    if state.parity_syncing != now_action.is_some() || state.parity_action != action {
        state.parity_syncing = now_action.is_some();
        state.parity_action = action;
        state.save(&ctx.state_path).await.ok();
    }
}

async fn notify_backup_events(
    ctx: &BotContext,
    unraid: &crate::providers::unraid::types::UnraidSnapshot,
) {
    use crate::providers::unraid::types::BackupStatus;

    let mut msgs: Vec<(String, String)> = Vec::new();

    {
        let state = ctx.state.lock().await;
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
    }

    let mut now_ok: std::collections::HashSet<String> = unraid
        .backups
        .iter()
        .filter(|b| b.status == BackupStatus::Ok)
        .map(|b| b.name.clone())
        .collect();

    for (name, msg) in &msgs {
        // Not sent: it does not count as seen, and is tried again on the next tick.
        if let Err(e) = alerts::send_to_room(ctx, &ctx.room_id, msg).await {
            error!("Failed to send backup event notification: {e}");
            now_ok.remove(name);
        }
    }

    let mut state = ctx.state.lock().await;
    if state.backups_ok != now_ok || !state.backups_initialized {
        state.backups_ok = now_ok;
        state.backups_initialized = true;
        state.save(&ctx.state_path).await.ok();
    }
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

    fn at(date: &str, time: &str) -> NaiveDateTime {
        NaiveDateTime::parse_from_str(&format!("{date} {time}"), "%Y-%m-%d %H:%M").unwrap()
    }

    #[test]
    fn daily_report_is_due_from_its_time_once_a_day() {
        let eight = TimeOfDay::new(8, 0);
        let yesterday = NaiveDate::from_ymd_opt(2026, 10, 21);
        let today = NaiveDate::from_ymd_opt(2026, 10, 22);
        assert!(!daily_due(at("2026-10-22", "07:59"), eight, yesterday));
        assert!(daily_due(at("2026-10-22", "08:00"), eight, yesterday));
        // a tick that skipped 08:00 (slow snapshot, restart) still sends it
        assert!(daily_due(at("2026-10-22", "08:01"), eight, yesterday));
        assert!(daily_due(at("2026-10-22", "15:30"), eight, None));
        assert!(!daily_due(at("2026-10-22", "08:01"), eight, today));
    }

    #[test]
    fn the_daily_report_is_due_today_until_it_is_out() {
        let eight = TimeOfDay::new(8, 0);
        let yesterday = NaiveDate::from_ymd_opt(2026, 10, 21);
        let today = NaiveDate::from_ymd_opt(2026, 10, 22);
        assert_eq!(
            next_daily(at("2026-10-22", "07:00"), eight, yesterday),
            at("2026-10-22", "08:00")
        );
        // Past its time and not out yet: still today's (late).
        assert_eq!(
            next_daily(at("2026-10-22", "09:00"), eight, yesterday),
            at("2026-10-22", "08:00")
        );
        assert_eq!(
            next_daily(at("2026-10-22", "09:00"), eight, today),
            at("2026-10-23", "08:00")
        );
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

    #[test]
    fn weekly_summary_is_due_on_its_day_once_a_week() {
        // 2026-10-19 is a Monday (ISO week 43)
        assert!(weekly_due(
            at("2026-10-19", "00:00"),
            Weekday::Mon,
            Some(42)
        ));
        assert!(weekly_due(at("2026-10-19", "00:03"), Weekday::Mon, None));
        assert!(!weekly_due(
            at("2026-10-19", "00:03"),
            Weekday::Mon,
            Some(43)
        ));
        assert!(!weekly_due(
            at("2026-10-20", "00:00"),
            Weekday::Mon,
            Some(42)
        ));
        assert!(weekly_due(
            at("2026-10-25", "09:00"),
            Weekday::Sun,
            Some(42)
        ));
    }
}
