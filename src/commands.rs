use anyhow::Result;
#[cfg(test)]
use mxbot_common::command::Parsed;
use mxbot_common::{
    command::{Commands, Spec},
    dispatch::Call,
};
use tracing::error;

use crate::{context::BotContext, reports};

/// A `!health` subcommand.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Sub {
    Summary,
    Full,
    Disks,
    Parity,
    Cache,
    Backups,
    Docker,
    System,
    Ups,
    Alerts,
    /// `!health quiet …` with what follows it.
    Quiet(String),
    Help,
    Unknown(String),
    /// A command only admins may run, from someone else.
    NotAdmin,
}

/// The `!health` subcommands, in the order of the help. Only in this
/// spelling, and a reply's quoted fallback makes a message no command.
pub const COMMANDS: Commands = Commands::family(
    "health",
    &[
        // Each of these collects from the server over SSH: admins only.
        Spec::new("", "📋", "summary and score")
            .aliases(&["summary"])
            .admin(),
        Spec::new("full", "📑", "complete report").admin(),
        Spec::new("disks", "💽", "SMART and space")
            .aliases(&["disk"])
            .admin(),
        Spec::new("parity", "🛡️", "parity and drives").admin(),
        Spec::new("cache", "⚡", "cache pool").admin(),
        Spec::new("backups", "💾", "backup age")
            .aliases(&["backup"])
            .admin(),
        Spec::new("docker", "🐳", "containers").admin(),
        Spec::new("system", "🖥️", "CPU, RAM, uptime").admin(),
        Spec::new("ups", "🔋", "UPS battery").admin(),
        Spec::new("alerts", "🔕", "muted alerts"),
        Spec::new(
            "quiet",
            "🔧",
            "hold new alerts while you work: quiet <group|all> <duration> [reason], quiet off",
        )
        .admin(),
        Spec::new("help", "", "this help").aliases(&["?"]).hidden(),
    ],
)
.case_sensitive()
.raw_body();

/// The subcommand of a `!health` message from an admin; words after it are ignored.
#[cfg(test)]
fn parse(body: &str) -> Option<Sub> {
    parse_as(body, || true)
}

/// The subcommand of a `!health` message; `is_admin` is asked for a command only admins may
/// run.
#[cfg(test)]
fn parse_as(body: &str, is_admin: impl FnOnce() -> bool) -> Option<Sub> {
    Some(match COMMANDS.parse_as(body, is_admin) {
        Parsed::Run(invocation) if invocation.spec.name == "quiet" => {
            Sub::Quiet(invocation.rest.to_owned())
        }
        Parsed::Run(invocation) => by_name(invocation.spec.name),
        Parsed::Unknown(word) => Sub::Unknown(word.to_owned()),
        Parsed::Refused(_) => Sub::NotAdmin,
        Parsed::NotOurs => return None,
    })
}

/// The subcommand the table ([`COMMANDS`], read by the inbound pipeline) found.
pub fn sub_of(call: &Call) -> Sub {
    match call {
        Call::Run { spec, rest, .. } if spec.name == "quiet" => Sub::Quiet(rest.clone()),
        Call::Run { spec, .. } => by_name(spec.name),
        Call::Unknown(word) => Sub::Unknown(word.clone()),
        Call::Refused(_) => Sub::NotAdmin,
    }
}

fn by_name(name: &str) -> Sub {
    match name {
        "" => Sub::Summary,
        "full" => Sub::Full,
        "disks" => Sub::Disks,
        "parity" => Sub::Parity,
        "cache" => Sub::Cache,
        "backups" => Sub::Backups,
        "docker" => Sub::Docker,
        "system" => Sub::System,
        "ups" => Sub::Ups,
        "alerts" => Sub::Alerts,
        _ => Sub::Help,
    }
}

/// Answer a `!health` command: the reply text, or None.
pub async fn handle(ctx: &BotContext, sub: Sub) -> Result<Option<String>> {
    match sub {
        Sub::Summary => collect_and_format(ctx, reports::summary_report).await,
        Sub::Full => collect_and_format(ctx, reports::full_report).await,
        Sub::Disks => collect_and_format(ctx, reports::disks_report).await,
        Sub::Parity => collect_and_format(ctx, reports::parity_report).await,
        Sub::Cache => collect_and_format(ctx, reports::cache_report).await,
        Sub::Backups => collect_and_format(ctx, reports::backups_report).await,
        Sub::Docker => collect_and_format(ctx, reports::docker_report).await,
        Sub::System => collect_and_format(ctx, reports::system_report).await,
        Sub::Ups => collect_and_format(ctx, reports::ups_report).await,
        Sub::Alerts => cmd_alerts(ctx).await,
        Sub::Quiet(rest) => cmd_quiet(ctx, &rest, ctx.clock.now()).await,
        Sub::Help => Ok(Some(help_text())),
        Sub::Unknown(unknown) => Ok(Some(format!(
            "🤔 I don't know '{}'.\n💡 Try !health help",
            unknown
        ))),
        Sub::NotAdmin => Ok(Some(mxbot_common::reply::NOT_ADMIN.to_owned())),
    }
}

async fn collect_and_format<F>(ctx: &BotContext, fmt: F) -> Result<Option<String>>
where
    F: Fn(&crate::providers::unraid::types::UnraidSnapshot) -> String,
{
    // Poll all providers; for Phase 1 we use the first Unraid one.
    let provider = match ctx.providers.first() {
        Some(p) => p,
        None => return Ok(Some("⚠️ No server to monitor is configured.".to_owned())),
    };

    match provider.snapshot().await {
        Ok(snap) => {
            if let Some(unraid) = snap.data.as_unraid() {
                Ok(Some(fmt(unraid)))
            } else {
                Ok(Some("⚠️ The server sent no Unraid data.".to_owned()))
            }
        }
        Err(e) => {
            error!("Snapshot failed: {e}");
            Ok(Some(format!("❌ Could not collect data:\n{e}")))
        }
    }
}

/// How long `!health alerts` waits for the server to say which alerts 🔕 acknowledges.
const MUTE_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

/// The alerts in their cooldown, and those an admin's 🔕 acknowledges (until when, in the bot's
/// zone). When the server cannot say about 🔕 within [`MUTE_WAIT`], the answer says so in a
/// line of its own and shows what is known.
async fn cmd_alerts(ctx: &BotContext) -> Result<Option<String>> {
    let last_alert_sent = ctx.state.read(|state| state.last_alert_sent.clone());
    let now = ctx.clock.now();
    let read = tokio::time::timeout(MUTE_WAIT, crate::alerts::acknowledged_until(ctx, now))
        .await
        .ok()
        .flatten();
    // what was known before asking, when the server could not say
    let acknowledged = read.clone().unwrap_or_else(|| {
        ctx.state.read(|state| {
            state
                .acknowledged
                .iter()
                .filter(|(_, ack)| ack.holds(now))
                .map(|(code, ack)| (code.clone(), ack.at + crate::alerts::ACKNOWLEDGED_FOR))
                .collect()
        })
    });
    if last_alert_sent.is_empty() && acknowledged.is_empty() {
        return Ok(Some("✅ No active alerts.".to_owned()));
    }
    let mut codes: Vec<&String> = last_alert_sent.keys().chain(acknowledged.keys()).collect();
    codes.sort();
    codes.dedup();
    let mut lines = vec!["🔕 **Muted alerts**".to_owned()];
    for code in codes {
        let remaining = last_alert_sent.get(code).map_or(0, |last_sent| {
            let age_secs = now.signed_duration_since(*last_sent).num_seconds().max(0) as u64;
            ctx.config.alerts.cooldown_secs.saturating_sub(age_secs)
        });
        let until = acknowledged.get(code);
        if remaining > 0 || until.is_some() {
            // ISSUE #9 fix: show friendly label + short remaining time.
            // Raw codes like "container_not_running:plex-media-server" are
            // 40+ chars and meaningless to non-developers on mobile.
            let label = friendly_alert_label(code);
            lines.push(format!("• {label}"));
            match until {
                Some(until) => {
                    let until = ctx.zone.local(*until).format("%a %d %b %H:%M");
                    lines.push(format!(
                        "  🔕 acknowledged until {until}, sooner if it gets worse"
                    ));
                }
                None => lines.push(format!("  ⏳ again in {} min", remaining / 60)),
            }
        }
    }
    let mut answer = if lines.len() == 1 {
        "✅ No muted alerts.".to_owned()
    } else {
        lines.join("\n")
    };
    if read.is_none() {
        answer.push_str("\n⚠️ Could not read the 🔕 acknowledgements just now.");
    }
    Ok(Some(answer))
}

const QUIET_USAGE: &str = "🔧 !health quiet <group|all> <duration> [reason] holds the new alerts of a group while you work (a group: switch/<switch>, ap/<access point>, ap, wan, router; a duration: 30m, 2h, at most 7d). !health quiet off ends it.";

/// `!health quiet <group|all> <duration> [reason]`, `!health quiet off`, or `!health quiet`
/// (what holds now). Plan 6.6.
async fn cmd_quiet(
    ctx: &BotContext,
    rest: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<Option<String>> {
    use crate::{alerts, state::Quiet};
    let running = ctx
        .state
        .read(|s| s.quiets.iter().find(|q| q.ended.is_none()).cloned());
    let local = |at| ctx.zone.local(at).format("%a %d %b %H:%M").to_string();
    let mut words = rest.split_whitespace();
    let Some(scope) = words.next() else {
        return Ok(Some(match running {
            Some(q) => format!(
                "🔧 Quiet until {} for {}: {} held so far.",
                local(q.until),
                q.scope,
                q.held.len()
            ),
            None => QUIET_USAGE.to_owned(),
        }));
    };
    if scope == "off" {
        let Some(quiet) = running else {
            return Ok(Some("🔧 No quiet is running.".to_owned()));
        };
        ctx.state
            .change(|s| {
                if let Some(q) = s.quiets.iter_mut().find(|q| q.id == quiet.id) {
                    q.until = now;
                }
            })
            .await
            .map_err(|not_saved| not_saved.error)?;
        return Ok(Some(
            "🔧 Quiet ends: the alerts it held that are still active are raised at the next check."
                .to_owned(),
        ));
    }
    if let Some(q) = running {
        return Ok(Some(format!(
            "🔧 A quiet is running already (until {} for {}). End it with !health quiet off first.",
            local(q.until),
            q.scope
        )));
    }
    let lasts = words
        .next()
        .and_then(crate::prometheus::duration_secs)
        .map(chrono::Duration::seconds)
        .filter(|d| *d >= chrono::Duration::minutes(1) && *d <= alerts::QUIET_AT_MOST);
    let Some(lasts) = lasts else {
        return Ok(Some(QUIET_USAGE.to_owned()));
    };
    let reason = words.collect::<Vec<_>>().join(" ");
    let quiet = Quiet {
        id: format!("{}{}", alerts::QUIET, now.timestamp_millis()),
        room: ctx.alert_room_id.clone(),
        event: None,
        scope: scope.trim_end_matches('/').to_owned(),
        reason: (!reason.is_empty()).then_some(reason),
        started: now,
        until: now + lasts,
        ended: None,
        held: Vec::new(),
    };
    let answer = format!(
        "🔧 Quiet until {} for {}: {}, and raised at its end if still active.{} !health quiet off ends it.",
        local(quiet.until),
        quiet.scope,
        match quiet.scope.as_str() {
            "all" => "every new alert is held",
            _ => "its new alerts are held",
        },
        match quiet.scope.as_str() {
            "all" => "",
            _ => " Alerts of other groups are not held.",
        }
    );
    let id = quiet.id.clone();
    ctx.state
        .change(|s| s.quiets.push(quiet))
        .await
        .map_err(|not_saved| not_saved.error)?;
    alerts::show_quiet(ctx, &id).await;
    Ok(Some(answer))
}

/// Convert an internal alert code into a short human-readable label.
fn friendly_alert_label(code: &str) -> String {
    // Format: "category:target" or just "category"
    let (category, target) = code
        .split_once(':')
        .map(|(c, t)| (c, Some(t)))
        .unwrap_or((code, None));

    let desc = match category {
        "disk_smart_fail" => "SMART failure",
        "disk_status" => "Disk status error",
        "disk_realloc" => "Reallocated sectors",
        "disk_pending" => "Pending sectors",
        "disk_temp_warn" => "Disk temp elevated",
        "disk_temp_crit" => "Disk temp critical",
        "storage_warn" => "Storage high",
        "storage_crit" => "Storage critical",
        "array_degraded" => "Array degraded",
        "array_error" => "Array error",
        "array_stopped" => "Array stopped",
        "parity_errors" => "Parity errors",
        "high_memory" => "High memory usage",
        "container_not_running" => "Container down",
        "container_restarts" => "Container restarting",
        "container_exited" => "Container stopped",
        "container_unhealthy" => "Container unhealthy",
        "backup_missing" => "Backup missing",
        "backup_stale" => "Backup stale",
        "ups_on_battery" => "UPS on battery",
        "ups_low_battery" => "UPS battery critical",
        "ssh_unavailable" => "Server unreachable",
        other => other,
    };

    match target {
        Some(t) => format!("{desc} ({t})"),
        None => desc.to_owned(),
    }
}

/// ISSUE #4 fix: no padding spaces for fake column alignment.
/// Proportional fonts on mobile render spaces at varying widths,
/// making aligned columns look jagged. Natural line breaks read better.
fn help_text() -> String {
    COMMANDS.help("🏥 **Health Bot**\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn alert_codes_get_short_labels() {
        assert_eq!(
            friendly_alert_label("disk_temp_crit:sdb"),
            "Disk temp critical (sdb)"
        );
        assert_eq!(friendly_alert_label("array_degraded"), "Array degraded");
        assert_eq!(
            friendly_alert_label("container_not_running:plex"),
            "Container down (plex)"
        );
        assert_eq!(friendly_alert_label("something_new:x"), "something_new (x)");
    }

    // Pinned before the move to mxbot_common::command: what admins get must
    // not change with it.
    #[test]
    fn command_corpus_is_pinned() {
        let unknown = |word: &str| Some(Sub::Unknown(word.to_owned()));
        let corpus = [
            ("!health", Some(Sub::Summary)),
            ("  !health  ", Some(Sub::Summary)),
            ("!health summary", Some(Sub::Summary)),
            ("!health full", Some(Sub::Full)),
            ("!health disks", Some(Sub::Disks)),
            ("!health disk", Some(Sub::Disks)),
            ("!health parity", Some(Sub::Parity)),
            ("!health cache", Some(Sub::Cache)),
            ("!health backups", Some(Sub::Backups)),
            ("!health backup", Some(Sub::Backups)),
            ("!health docker", Some(Sub::Docker)),
            ("!health system", Some(Sub::System)),
            ("!health ups", Some(Sub::Ups)),
            ("!health alerts", Some(Sub::Alerts)),
            ("!health quiet", Some(Sub::Quiet(String::new()))),
            (
                "!health quiet switch/sw-example 2h firmware update",
                Some(Sub::Quiet(
                    "switch/sw-example 2h firmware update".to_owned(),
                )),
            ),
            ("!health quiet off", Some(Sub::Quiet("off".to_owned()))),
            ("!health help", Some(Sub::Help)),
            ("!health ?", Some(Sub::Help)),
            ("!health   disks  sdb", Some(Sub::Disks)),
            ("!health\tdocker", Some(Sub::Docker)),
            ("!health\nups", Some(Sub::Ups)),
            ("!health Disks", unknown("Disks")),
            ("!health HELP", unknown("HELP")),
            ("!health bogus x", unknown("bogus")),
            ("!health 🩺", unknown("🩺")),
            ("!Health", None),
            ("!HEALTH disks", None),
            ("!healthy", None),
            ("!health-disks", None),
            ("health", None),
            ("", None),
            ("x !health", None),
            ("!admin", None),
            ("> <@a:x> !health\n\n!health", None),
        ];
        for (body, expected) in corpus {
            assert_eq!(parse(body), expected, "{body:?}");
        }
    }

    #[test]
    fn only_admins_make_the_bot_collect_from_the_server() {
        let anyone = |body: &str| parse_as(body, || false);
        for body in [
            "!health",
            "!health full",
            "!health disks",
            "!health parity",
            "!health cache",
            "!health backups",
            "!health docker",
            "!health system",
            "!health ups",
            "!health quiet all 1h",
        ] {
            assert_eq!(anyone(body), Some(Sub::NotAdmin), "{body}");
        }
        // what the bot knows already, and the help
        assert_eq!(anyone("!health alerts"), Some(Sub::Alerts));
        assert_eq!(anyone("!health help"), Some(Sub::Help));
        assert_eq!(
            anyone("!health bogus"),
            Some(Sub::Unknown("bogus".to_owned()))
        );
    }

    #[test]
    fn help_is_pinned() {
        assert_eq!(
            help_text(),
            "🏥 **Health Bot**\n\
             \n\
             📋 !health: summary and score\n\
             📑 !health full: complete report\n\
             💽 !health disks: SMART and space\n\
             🛡️ !health parity: parity and drives\n\
             ⚡ !health cache: cache pool\n\
             💾 !health backups: backup age\n\
             🐳 !health docker: containers\n\
             🖥️ !health system: CPU, RAM, uptime\n\
             🔋 !health ups: UPS battery\n\
             🔕 !health alerts: muted alerts\n\
             🔧 !health quiet: hold new alerts while you work: quiet <group|all> <duration> [reason], quiet off"
        );
    }

    #[test]
    fn help_lists_every_subcommand() {
        let help = help_text();
        for sub in [
            "full", "disks", "parity", "cache", "backups", "docker", "system", "ups", "alerts",
            "quiet",
        ] {
            assert!(help.contains(&format!("!health {sub}")), "missing {sub}");
        }
    }
}
