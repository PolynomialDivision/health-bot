// Mobile-first formatting: target ~38 chars per line (portrait smartphone).
// Each section uses vertical layout (one data point per line) rather than
// concatenating multiple values with · separators onto a single long line.
// Usage bars (10 chars) + label fit on one line; SMART details are split.

use crate::{
    format::{bytes_human, duration_human, score_emoji, usage_bar},
    providers::unraid::types::*,
};

// ── Disk sort order: parity → cache → data disks → flash → rest ──────────────

fn disk_sort_key(slot: &str) -> (u8, u32) {
    if let Some(n) = slot.strip_prefix("parity") {
        (0, n.parse().unwrap_or(0))
    } else if slot.starts_with("cache") {
        (1, 0)
    } else if let Some(n) = slot.strip_prefix("disk") {
        (2, n.parse().unwrap_or(0))
    } else if slot == "flash" {
        (3, 0)
    } else {
        (4, 0)
    }
}

// ── Public entry points ───────────────────────────────────────────────────────

/// Full health report, all sections.
pub fn full_report(snap: &UnraidSnapshot) -> String {
    let mut lines = vec![
        report_header(snap),
        String::new(),
        section_system(snap),
        String::new(),
        section_array(snap),
        String::new(),
        section_disks(snap),
    ];
    if !snap.backups.is_empty() {
        lines.push(String::new());
        lines.push(section_backups(snap));
    }
    if !snap.docker.is_empty() || !snap.docker_read {
        lines.push(String::new());
        lines.push(section_docker_summary(snap));
    }
    if let Some(ref ups) = snap.ups {
        lines.push(String::new());
        lines.push(section_ups(ups));
    }
    if !snap.issues.is_empty() {
        lines.push(String::new());
        lines.push(section_issues(snap));
    }
    lines.join("\n")
}

/// Brief two-line summary with health score.
/// ISSUE #5 fix: split the second line at a natural break so it never
/// wraps mid-phrase on a narrow screen.
pub fn summary_report(snap: &UnraidSnapshot) -> String {
    let emoji = score_emoji(snap.health_score);
    let array = snap.array.state.label();
    let mem = snap.system.mem_pct();
    let cpu = snap.system.cpu_pct as u8;

    let issue_str = match snap.issues.len() {
        0 => "✅ No issues".to_owned(),
        1 => "⚠️ 1 issue".to_owned(),
        n => format!("⚠️ {n} issues"),
    };

    // Three short lines, each under 40 chars for portrait mode.
    format!(
        "{emoji} **{}**: {}/100\n🗄️ {} · ⚙️ {}% · 🧠 {}%\n{issue_str}",
        snap.server_name, snap.health_score, array, cpu, mem
    )
}

/// Daily report: full report with timestamp.
/// The daily report, headed by the local time it was made at.
pub fn daily_report(
    snap: &UnraidSnapshot,
    now: &chrono::DateTime<mxbot_common::clock::Tz>,
) -> String {
    let ts = now.format("%Y-%m-%d %H:%M %Z");
    format!(
        "🩺 **Daily health report**\n🕒 {ts}\n\n{}",
        full_report(snap)
    )
}

// ── Full-report sections ──────────────────────────────────────────────────────

fn report_header(snap: &UnraidSnapshot) -> String {
    let emoji = score_emoji(snap.health_score);
    format!(
        "{emoji} **{}**: {}/100",
        snap.server_name, snap.health_score
    )
}

/// ISSUE #8 fix: load averages on their own line so CPU % and load
/// don't wrap mid-number on small screens.
fn section_system(snap: &UnraidSnapshot) -> String {
    let s = &snap.system;
    let mem_pct = s.mem_pct();
    let swap_pct = s.swap_pct();
    let mut lines = vec![
        "🖥️ **System**".to_owned(),
        format!("⚙️ CPU: {:.0}%", s.cpu_pct),
        format!(
            "📈 Load: {:.2} / {:.2} / {:.2}",
            s.load_1m, s.load_5m, s.load_15m
        ),
        format!(
            "🧠 RAM: {} {}",
            usage_bar(mem_pct),
            bytes_human(s.mem_total_bytes)
        ),
    ];
    if s.swap_total_bytes > 0 {
        lines.push(format!(
            "🔄 Swap: {} {}",
            usage_bar(swap_pct),
            bytes_human(s.swap_total_bytes)
        ));
    }
    lines.push(format!("⏱️ Uptime: {}", s.uptime_human()));
    if let Some(v) = &s.unraid_version {
        lines.push(format!("🏷️ Unraid: {v}"));
    }
    if let Some(t) = s.cpu_temp_c {
        lines.push(format!("🌡️ CPU temp: {t}°C"));
    }
    lines.join("\n")
}

fn section_array(snap: &UnraidSnapshot) -> String {
    let a = &snap.array;
    let mut lines = vec![
        "🗄️ **Array**".to_owned(),
        format!("📍 State: {}", a.state.label()),
    ];
    if a.parity_errors > 0 {
        lines.push(format!("⚠️ Parity errors: {}", a.parity_errors));
    }
    if let Some(pct) = a.sync_progress {
        let label = a.sync_action.as_deref().unwrap_or("Sync");
        lines.push(format!("🔁 {}: {:.1}%", label, pct));
        if let Some(spd) = a.sync_speed_kb {
            lines.push(format!("🚀 Speed: {} KB/s", spd));
        }
    }
    lines.join("\n")
}

/// ISSUE #2 fix: two-line format per disk.
/// Line 1: status icon + slot + device + temp (≤30 chars)
/// Line 2 (indented): usage bar + size + SMART warning (≤38 chars)
fn section_disks(snap: &UnraidSnapshot) -> String {
    let mut lines = vec!["💽 **Disks**".to_owned()];
    let mut disks: Vec<&DiskInfo> = snap.disks.iter().collect();
    disks.sort_by_key(|d| disk_sort_key(&d.slot));

    for disk in &disks {
        if disk.status == DiskStatus::NotPresent || disk.status == DiskStatus::Disabled {
            continue;
        }
        let icon = if disk.status == DiskStatus::Ok {
            "🟢"
        } else {
            "🔴"
        };
        let temp_str = disk.temp_c.map(|t| format!(" {t}°C")).unwrap_or_default();

        // Line 1: identity, always short
        lines.push(format!(
            "{icon} {} ({}){}",
            disk.slot, disk.device, temp_str
        ));

        // Line 2: usage + warnings, indented, split from line 1
        let smart_warn = disk
            .smart
            .as_ref()
            .map(|s| {
                if !s.passed {
                    " ⚠️ SMART FAIL"
                } else if s.reallocated_sectors > 0 {
                    " ⚠️ realloc"
                } else {
                    ""
                }
            })
            .unwrap_or("");

        if let (Some(used), size) = (disk.used_bytes, disk.size_bytes) {
            if let Some(pct) = (used * 100).checked_div(size) {
                let pct = pct as u8;
                lines.push(format!(
                    "  {} {}{}",
                    usage_bar(pct),
                    bytes_human(size),
                    smart_warn
                ));
            }
        } else if !smart_warn.is_empty() {
            lines.push(format!("  {}", smart_warn.trim()));
        }
    }

    lines.join("\n")
}

fn section_backups(snap: &UnraidSnapshot) -> String {
    let mut lines = vec!["💾 **Backups**".to_owned()];
    for b in &snap.backups {
        let icon = match b.status {
            BackupStatus::Ok => "🟢",
            BackupStatus::Stale => "🟡",
            BackupStatus::Missing => "🔴",
        };
        let age_str = b
            .age_secs
            .map(|s| format!(" · {} ago", duration_human(s)))
            .unwrap_or_else(|| " · never".to_owned());
        lines.push(format!("{icon} {}{}", b.name, age_str));
    }
    lines.join("\n")
}

/// A container that is not running, as a report line: 🔴 when that is a problem, ⚪ for a
/// finished job, one stopped on purpose (`ContainerInfo::exit_problem`) or one a deploy is
/// just replacing (`ContainerInfo::not_running_problem`).
fn stopped_line(c: &ContainerInfo, now: chrono::DateTime<chrono::Utc>) -> String {
    if c.switched_off {
        return format!("⚪ {} (stack switched off)", c.name);
    }
    if c.state == "exited" {
        let icon = if c.exit_problem(now).is_some() {
            "🔴"
        } else {
            "⚪"
        };
        let code = c.exit_code.unwrap_or(0);
        format!("{icon} {} (exited, code {code})", c.name)
    } else {
        let icon = if c.not_running_problem(now) {
            "🔴"
        } else {
            "⚪"
        };
        format!("{icon} {} ({})", c.name, c.state)
    }
}

/// When `docker inspect` gave nothing readable.
const DOCKER_UNREAD: &str = "❔ Container states could not be read";

fn section_docker_summary(snap: &UnraidSnapshot) -> String {
    if !snap.docker_read {
        return format!("🐳 **Docker**\n{DOCKER_UNREAD}");
    }
    let running = snap.docker.iter().filter(|c| c.is_running()).count();
    let total = snap.docker.len();
    let mut lines = vec![format!("🐳 **Docker** · {running}/{total} running")];

    for c in snap.docker.iter().filter(|c| !c.is_running()) {
        lines.push(stopped_line(c, snap.taken_at));
    }
    for c in snap
        .docker
        .iter()
        .filter(|c| c.restarted_recently(snap.taken_at))
    {
        lines.push(format!("🔁 {}: {} restarts", c.name, c.restart_count));
    }
    lines.join("\n")
}

/// ISSUE #3 fix: each UPS metric on its own line; use duration_human for
/// runtime instead of raw "3600s"; no long concatenated line.
fn section_ups(ups: &UpsInfo) -> String {
    let icon = if ups.state.is_critical() {
        "🔴"
    } else if ups.state.is_warning() {
        "🟡"
    } else {
        "🟢"
    };
    format!(
        "🔋 **UPS** {icon} {}\n🔋 Battery: {}%\n⏳ Runtime: {}\n🔌 Load: {}%",
        ups.state.label(),
        ups.battery_charge_pct,
        duration_human(ups.battery_runtime_secs),
        ups.load_pct,
    )
}

fn section_issues(snap: &UnraidSnapshot) -> String {
    let mut lines = vec!["🚨 **Issues**".to_owned()];
    for issue in &snap.issues {
        lines.push(format!("{} {}", issue.level.emoji(), issue.message));
    }
    lines.join("\n")
}

// ── Subcommand reports (one section each) ────────────────────────────────────

/// ISSUE #1 fix: SMART details split across two lines so neither wraps.
/// ISSUE #7 fix: storage uses usage_bar (concise) instead of verbose
/// "X used / Y free (Z%)" which overflows with 4-space indentation.
pub fn disks_report(snap: &UnraidSnapshot) -> String {
    let mut lines = vec![format!("💽 **Disks: {}**", snap.server_name)];
    let mut disks: Vec<&DiskInfo> = snap.disks.iter().collect();
    disks.sort_by_key(|d| disk_sort_key(&d.slot));
    for disk in &disks {
        if disk.status == DiskStatus::NotPresent || disk.status == DiskStatus::Disabled {
            lines.push(format!("⚪ {}: not present", disk.slot));
            continue;
        }
        lines.push(String::new());
        let icon = if disk.status == DiskStatus::Ok {
            "🟢"
        } else {
            "🔴"
        };
        lines.push(format!("{icon} **{}** (/dev/{})", disk.slot, disk.device));
        lines.push(format!("  📍 Status: {}", disk.status.label()));
        if let Some(t) = disk.temp_c {
            lines.push(format!("  🌡️ Temp: {t}°C"));
        }
        if disk.size_bytes > 0 {
            match (disk.used_bytes, disk.free_bytes) {
                (Some(u), Some(f)) => {
                    // FIX #7: usage bar keeps line under 35 chars even with indent
                    let pct = (u * 100).checked_div(disk.size_bytes).unwrap_or(0) as u8;
                    lines.push(format!(
                        "  {} {}",
                        usage_bar(pct),
                        bytes_human(disk.size_bytes)
                    ));
                    lines.push(format!("  🆓 Free: {}", bytes_human(f)));
                }
                _ => {
                    lines.push(format!("  📦 Size: {}", bytes_human(disk.size_bytes)));
                }
            }
        }
        if let Some(s) = &disk.smart {
            // FIX #1: two lines. Pass/fail + hours on line 1, counts on line 2 only
            // if any are non-zero (most disks have all zeros, so no noise).
            lines.push(format!(
                "  🩺 SMART: {} · {:.0}h on",
                if s.passed { "✅ PASS" } else { "❌ FAIL" },
                s.power_on_hours,
            ));
            let has_counts = s.reallocated_sectors > 0
                || s.pending_sectors > 0
                || s.uncorrectable > 0
                || s.reported_uncorrect > 0;
            if has_counts {
                lines.push(format!(
                    "  ⚠️ Realloc {} · Pend {} · Uncorr {}",
                    s.reallocated_sectors, s.pending_sectors, s.uncorrectable,
                ));
            }
        } else if disk.smart_standby {
            lines.push("  💤 SMART: not read, the disk is spun down".to_owned());
        }
    }
    lines.join("\n")
}

pub fn docker_report(snap: &UnraidSnapshot) -> String {
    let running = snap.docker.iter().filter(|c| c.is_running()).count();
    let total = snap.docker.len();
    if !snap.docker_read {
        return format!("🐳 **Docker: {}**\n{DOCKER_UNREAD}", snap.server_name);
    }
    let mut lines = vec![
        format!("🐳 **Docker: {}**", snap.server_name),
        format!("▶️ {}/{} running", running, total),
    ];
    for c in &snap.docker {
        if c.is_running() {
            lines.push(format!("🟢 **{}** ({})", c.name, c.state));
        } else {
            lines.push(stopped_line(c, snap.taken_at));
        }
        if c.restart_count > 0 {
            lines.push(format!("  🔁 {} restarts", c.restart_count));
        }
    }
    lines.join("\n")
}

pub fn system_report(snap: &UnraidSnapshot) -> String {
    let s = &snap.system;
    let mem = s.mem_pct();
    // Each field on its own line, no concatenated values that wrap mid-number.
    format!(
        "🖥️ **System: {}**\n\
         ⚙️ CPU: {:.0}%\n\
         📈 Load: {:.2} / {:.2} / {:.2}\n\
         🧠 RAM: {} {}\n\
         🔄 Swap: {} {}\n\
         ⏱️ Uptime: {}\n\
         🐧 Kernel: {}\n\
         🏷️ Unraid: {}",
        snap.server_name,
        s.cpu_pct,
        s.load_1m,
        s.load_5m,
        s.load_15m,
        usage_bar(mem),
        bytes_human(s.mem_total_bytes),
        usage_bar(s.swap_pct()),
        bytes_human(s.swap_total_bytes),
        s.uptime_human(),
        s.kernel_version.as_deref().unwrap_or("unknown"),
        s.unraid_version.as_deref().unwrap_or("unknown"),
    )
}

pub fn parity_report(snap: &UnraidSnapshot) -> String {
    let a = &snap.array;
    let parity_disks: Vec<&DiskInfo> = snap.disks.iter().filter(|d| d.is_parity()).collect();
    let mut lines = vec![format!("🛡️ **Parity: {}**", snap.server_name)];
    lines.push(format!("📍 State: {}", a.state.label()));
    lines.push(format!("⚠️ Errors: {}", a.parity_errors));
    if let Some(pct) = a.sync_progress {
        lines.push(format!("🔁 Sync: {:.1}%", pct));
        if let Some(spd) = a.sync_speed_kb {
            lines.push(format!("🚀 Speed: {} KB/s", spd));
        }
    }
    for disk in parity_disks {
        lines.push(String::new());
        lines.push(format!("💽 **{}** (/dev/{})", disk.slot, disk.device));
        if let Some(t) = disk.temp_c {
            lines.push(format!("🌡️ Temp: {t}°C"));
        }
        if let Some(h) = disk.smart.as_ref().map(|s| s.power_on_hours) {
            lines.push(format!("⏱️ {:.0}h ({:.1} years)", h, h as f64 / 8760.0));
        }
    }
    lines.join("\n")
}

pub fn cache_report(snap: &UnraidSnapshot) -> String {
    let cache_disks: Vec<&DiskInfo> = snap.disks.iter().filter(|d| d.is_cache()).collect();
    let mut lines = vec![format!("⚡ **Cache: {}**", snap.server_name)];
    if cache_disks.is_empty() {
        lines.push("🤷 No cache pool configured.".to_owned());
        return lines.join("\n");
    }
    for disk in cache_disks {
        lines.push(format!("💽 **{}** (/dev/{})", disk.slot, disk.device));
        lines.push(format!("  📍 Status: {}", disk.status.label()));
        if let Some(t) = disk.temp_c {
            lines.push(format!("  🌡️ Temp: {t}°C"));
        }
        if let (Some(u), Some(f)) = (disk.used_bytes, disk.free_bytes) {
            let total = u + f;
            if let Some(pct) = (u * 100).checked_div(total) {
                let pct = pct as u8;
                lines.push(format!("  {} {}", usage_bar(pct), bytes_human(total)));
                lines.push(format!("  🆓 Free: {}", bytes_human(f)));
            }
        }
        if let Some(fs) = &disk.fs_type {
            lines.push(format!("  🗂️ FS: {fs}"));
        }
    }
    lines.join("\n")
}

pub fn backups_report(snap: &UnraidSnapshot) -> String {
    if snap.backups.is_empty() {
        return format!(
            "💾 **Backups: {}**\n🤷 No backup jobs configured.",
            snap.server_name
        );
    }
    let mut lines = vec![format!("💾 **Backups: {}**", snap.server_name)];
    for b in &snap.backups {
        let icon = match b.status {
            BackupStatus::Ok => "🟢",
            BackupStatus::Stale => "🟡",
            BackupStatus::Missing => "🔴",
        };
        let age_str = match b.age_secs {
            Some(s) => format!("{} ago", duration_human(s)),
            None => "never backed up".to_owned(),
        };
        lines.push(format!("{icon} **{}**", b.name));
        lines.push(format!("  🕒 {age_str}"));
    }
    lines.join("\n")
}

/// ISSUE #6 fix: model on its own line, state + metrics below it.
/// Long APC model names (35+ chars) no longer push past wrap threshold.
pub fn ups_report(snap: &UnraidSnapshot) -> String {
    match &snap.ups {
        None => format!(
            "🔋 **UPS: {}**\n🤷 No UPS data.\nNUT is not running or not set up.",
            snap.server_name
        ),
        Some(ups) => {
            let icon = if ups.state.is_critical() {
                "🔴"
            } else if ups.state.is_warning() {
                "🟡"
            } else {
                "🟢"
            };
            // FIX #6: model on its own line; status + each metric on separate lines.
            format!(
                "🔋 **UPS: {}**\n\
                 🏷️ {}\n\
                 {icon} {}\n\
                 🔋 Battery: {}%\n\
                 ⏳ Runtime: {}\n\
                 🔌 Load: {}%\n\
                 ⚡ In: {:.0}V · Out: {:.0}V",
                snap.server_name,
                ups.model,
                ups.state.label(),
                ups.battery_charge_pct,
                duration_human(ups.battery_runtime_secs),
                ups.load_pct,
                ups.input_voltage,
                ups.output_voltage,
            )
        }
    }
}
