use std::{collections::HashMap, io::Read, time::Duration};

use anyhow::{Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use chrono::{DateTime, TimeZone, Utc};
use tracing::{debug, warn};

use super::types::*;
use crate::{
    config::{BackupJobConfig, Thresholds, UnraidConfig},
    providers::ssh::{self, SshAuth, SshConfig, MAX_SSH_OUTPUT},
};

/// Build the SSH config from the Unraid config block.
pub fn ssh_config(cfg: &UnraidConfig) -> Result<SshConfig> {
    let auth = if let Some(ref key_path) = cfg.key_path {
        SshAuth::PrivateKey {
            key_path: key_path.into(),
            passphrase: cfg.key_passphrase.clone(),
        }
    } else if let Some(ref pass) = cfg.password {
        SshAuth::Password(pass.clone())
    } else {
        anyhow::bail!("Unraid config requires either `password` or `key_path`");
    };

    let known_host_key = cfg
        .known_host_key
        .as_deref()
        .map(|b64| {
            STANDARD
                .decode(b64)
                .context("known_host_key is not valid base64")
        })
        .transpose()?;

    Ok(SshConfig {
        host: cfg.host.clone(),
        port: cfg.port,
        username: cfg.username.clone(),
        auth,
        timeout_secs: cfg.timeout_secs,
        known_host_key,
    })
}

/// Collect a full snapshot from Unraid via SSH.
///
/// Opens a single SSH session and runs all commands sequentially.
/// Individual failures (e.g. NUT not installed) degrade gracefully:
/// the affected field is None / empty rather than failing the whole snapshot.
pub async fn collect(
    server_name: &str,
    ssh: &SshConfig,
    backup_jobs: &[BackupJobConfig],
    thresholds: &Thresholds,
    disabled_stacks: &[String],
) -> Result<UnraidSnapshot> {
    let ssh_clone = ssh.clone();
    let backup_jobs = backup_jobs.to_vec();
    let server_name = server_name.to_owned();
    let thresholds = thresholds.clone();
    let disabled_stacks = disabled_stacks.to_vec();

    tokio::task::spawn_blocking(move || {
        collect_blocking(
            &server_name,
            &ssh_clone,
            &backup_jobs,
            &thresholds,
            &disabled_stacks,
        )
    })
    .await
    .map_err(|e| anyhow::anyhow!("Snapshot task panicked: {e}"))?
}

// ── Blocking collection (all commands on one SSH session) ─────────────────────

fn collect_blocking(
    server_name: &str,
    ssh: &SshConfig,
    backup_jobs: &[BackupJobConfig],
    thresholds: &Thresholds,
    disabled_stacks: &[String],
) -> Result<UnraidSnapshot> {
    let sess = ssh::connect_blocking(ssh)?;

    // A command that fails to run at all (the session broke off) gives no snapshot: its empty
    // answer would read as "no backups" (false criticals), "no containers" and "no disks"
    // (their alerts forgotten, so sent again once the data is back). What a command prints,
    // also nothing, is data.
    let broken: std::cell::RefCell<Option<anyhow::Error>> = std::cell::RefCell::new(None);
    let run = |cmd: &str| -> String {
        exec(&sess, cmd).unwrap_or_else(|e| {
            broken.borrow_mut().get_or_insert(e);
            String::new()
        })
    };

    // ── Collect raw data ──────────────────────────────────────────────────────

    let var_ini = run("cat /var/local/emhttp/var.ini 2>/dev/null");
    let disks_ini = run("cat /var/local/emhttp/disks.ini 2>/dev/null");
    let meminfo = run("cat /proc/meminfo");
    let loadavg = run("cat /proc/loadavg");
    let uptime_raw = run("cat /proc/uptime");
    let hostname = run("hostname -s");
    let uname_r = run("uname -r");
    let unraid_ver = run("cat /etc/unraid-version 2>/dev/null");

    // CPU: two /proc/stat reads 1 second apart
    let stat1 = run("cat /proc/stat");
    std::thread::sleep(Duration::from_secs(1));
    let stat2 = run("cat /proc/stat");

    // CPU temperature (Unraid: /sys/class/thermal or hwmon)
    let cpu_temp_raw = run("cat /sys/class/thermal/thermal_zone0/temp 2>/dev/null \
         || cat /sys/class/hwmon/hwmon0/temp1_input 2>/dev/null");

    // Docker containers. A daemon that is down prints nothing (no containers: `[]`, from
    // health-collect); the string is the one its allowlist knows.
    let docker_raw = run("docker inspect $(docker ps -aq 2>/dev/null) 2>/dev/null");

    // UPS via NUT
    let ups_raw = run("upsc ups@localhost 2>/dev/null");

    // Storage: array and cache
    let df_raw = run("df -B1 /mnt/user /mnt/cache 2>/dev/null");

    // ── Disk list (needed before SMART loop) ─────────────────────────────────

    let disk_sect = parse_sectioned_ini(&disks_ini);

    let mut raw_disks: Vec<(String, String)> = disk_sect
        .iter()
        .filter_map(|s| {
            let name = s.get("name")?.trim_matches('"').to_owned();
            let device = s.get("device")?.trim_matches('"').to_owned();
            if device.is_empty() {
                return None;
            }
            Some((name, device))
        })
        .collect();
    raw_disks.dedup_by(|a, b| a.1 == b.1);

    // SMART data per disk: device name validated before use. `-n standby`: a spun-down disk
    // is not woken; smartctl then only says it sleeps (smart_standby, its alerts kept).
    let smart_results: HashMap<String, String> = raw_disks
        .iter()
        .map(|(_, dev)| {
            let out = if is_safe_device(dev) {
                run(&format!("smartctl --json -n standby -a /dev/{dev} 2>/dev/null"))
            } else {
                warn!(device = %dev, "Skipping smartctl: device name contains unexpected characters");
                String::new()
            };
            (dev.clone(), out)
        })
        .collect();

    // Backup file timestamps: paths/patterns already validated by Config::validate()
    // Command format: `backup-timestamp /path/to/dir *.pattern`
    // Server-side health-collect script dispatches this to a safe `find` invocation.
    let backup_results: Vec<(String, String)> = backup_jobs
        .iter()
        .map(|job| {
            let cmd = format!(
                "backup-timestamp {} {}",
                job.path.trim(),
                job.pattern.trim()
            );
            (job.name.clone(), run(&cmd))
        })
        .collect();

    if let Some(e) = broken.into_inner() {
        return Err(e.context("SSH session broke off while collecting"));
    }

    // ── Parse collected data ──────────────────────────────────────────────────

    let var_map = parse_flat_ini(&var_ini);

    let array = parse_array_status(&var_map);
    let disks = parse_disks(&disk_sect, &smart_results, &df_raw);
    let system = parse_system(
        &meminfo,
        &loadavg,
        &uptime_raw,
        &stat1,
        &stat2,
        &hostname,
        &uname_r,
        &unraid_ver,
        &cpu_temp_raw,
    );
    let (mut docker, docker_read) = read_docker(&docker_raw);
    switch_off(&mut docker, disabled_stacks);
    let backups = parse_backups(backup_jobs, &backup_results);
    let ups = parse_ups(&ups_raw);

    let mut snapshot = UnraidSnapshot {
        taken_at: Utc::now(),
        server_name: server_name.to_owned(),
        array,
        disks,
        system,
        docker,
        docker_read,
        backups,
        ups,
        health_score: 100,
        issues: Vec::new(),
    };

    let (score, issues) = score(&snapshot, thresholds);
    snapshot.health_score = score;
    snapshot.issues = issues;

    Ok(snapshot)
}

/// Execute a single command on an existing session.
/// Caps output at MAX_SSH_OUTPUT bytes to prevent memory exhaustion.
fn exec(sess: &ssh2::Session, cmd: &str) -> Result<String> {
    debug!(cmd, "SSH exec");
    let mut channel = sess.channel_session()?;
    channel.exec(cmd)?;
    let mut raw = Vec::new();
    (&mut channel).take(MAX_SSH_OUTPUT).read_to_end(&mut raw)?;
    channel.send_eof().ok();
    channel.wait_close().ok();
    // Lossy: one odd byte (a container label, a disk's model) must not cost the whole answer.
    Ok(String::from_utf8_lossy(&raw).into_owned())
}

/// Returns true only for simple block device names (sda, nvme0n1, etc.).
/// Rejects anything with slashes, spaces, or shell metacharacters.
fn is_safe_device(dev: &str) -> bool {
    !dev.is_empty() && dev.len() <= 20 && dev.chars().all(|c| c.is_ascii_alphanumeric())
}

// ── Parsers ───────────────────────────────────────────────────────────────────

fn parse_flat_ini(input: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for line in input.lines() {
        let line = line.trim();
        if line.starts_with('#') || line.starts_with(';') || line.starts_with('[') {
            continue;
        }
        if let Some((k, v)) = line.split_once('=') {
            map.insert(k.trim().to_owned(), v.trim().trim_matches('"').to_owned());
        }
    }
    map
}

fn parse_meminfo(input: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for line in input.lines() {
        if let Some((k, v)) = line.split_once(':') {
            map.insert(k.trim().to_owned(), v.trim().to_owned());
        }
    }
    map
}

fn parse_sectioned_ini(input: &str) -> Vec<HashMap<String, String>> {
    let mut sections: Vec<HashMap<String, String>> = Vec::new();
    let mut current: Option<HashMap<String, String>> = None;
    for line in input.lines() {
        let line = line.trim();
        if line.starts_with('[') && line.ends_with(']') {
            if let Some(prev) = current.take() {
                sections.push(prev);
            }
            current = Some(HashMap::new());
        } else if let Some(ref mut map) = current {
            if let Some((k, v)) = line.split_once('=') {
                map.insert(k.trim().to_owned(), v.trim().trim_matches('"').to_owned());
            }
        }
    }
    if let Some(last) = current {
        sections.push(last);
    }
    sections
}

fn parse_array_status(var: &HashMap<String, String>) -> ArrayStatus {
    let state = ArrayState::parse(var.get("mdState").map(|s| s.as_str()).unwrap_or(""));
    let num_disks = var
        .get("mdNumDisks")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    // The errors of the last parity check: sbSyncErrs (Unraid 6.12 to 7.3); the other two
    // are older releases' names.
    let parity_errors = var
        .get("sbSyncErrs")
        .or_else(|| var.get("sbNumErrors"))
        .or_else(|| var.get("mdResyncErr"))
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);

    let resync = var
        .get("mdResync")
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);
    let sync_progress = if resync > 0 {
        let pos = var
            .get("mdResyncPos")
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);
        let size = var
            .get("mdResyncSize")
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(1);
        if size > 0 {
            Some(pos as f64 / size as f64 * 100.0)
        } else {
            None
        }
    } else {
        None
    };

    let sync_speed_kb = var.get("mdResyncSpeed").and_then(|s| s.parse().ok());

    let sync_action = if sync_progress.is_some() {
        let raw = var
            .get("mdResyncAction")
            .map(|s| s.trim_matches('"'))
            .unwrap_or("");
        let label = if raw.contains("check") {
            "Parity check"
        } else if raw.contains("recon") || raw.contains("rebuild") {
            "Parity rebuild"
        } else if raw.contains("clear") {
            "Disk clear"
        } else {
            // "sync", other and empty states all read as a parity sync.
            "Sync"
        };
        Some(label.to_owned())
    } else {
        None
    };

    ArrayStatus {
        state,
        num_disks,
        parity_errors,
        sync_progress,
        sync_speed_kb,
        sync_action,
    }
}

fn parse_disks(
    sections: &[HashMap<String, String>],
    smart: &HashMap<String, String>,
    df_raw: &str,
) -> Vec<DiskInfo> {
    let df_map = parse_df(df_raw);

    let mut seen_devices: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut disks = Vec::new();

    for s in sections {
        let name = s.get("name").cloned().unwrap_or_default();
        let device = s.get("device").cloned().unwrap_or_default();
        if device.is_empty() || name.is_empty() {
            continue;
        }
        if !seen_devices.insert(device.clone()) {
            continue;
        }

        let status = DiskStatus::parse(s.get("status").map(|s| s.as_str()).unwrap_or(""));
        let temp_c: Option<i32> = s.get("temp").and_then(|t| {
            let t = t.trim().trim_matches('*');
            if t.is_empty() || t == "*" || t == "-1" {
                None
            } else {
                t.parse().ok()
            }
        });
        let size_bytes: u64 = s
            .get("size")
            .and_then(|s| s.parse::<u64>().ok())
            .map(|kb| kb * 1024)
            .unwrap_or(0);

        let (used_bytes, free_bytes, fs_type) = df_map
            .get(&format!("/dev/{device}"))
            .or_else(|| {
                if name == "cache" {
                    df_map.get("/dev/md2").or(df_map.get("/mnt/cache"))
                } else {
                    df_map.get(&format!("/mnt/{name}"))
                }
            })
            .map(|e| (Some(e.used), Some(e.avail), Some(e.fs.clone())))
            .unwrap_or((None, None, None));

        let raw_smart = smart.get(&device).map(String::as_str).unwrap_or("");
        let smart_standby = smartctl_in_standby(raw_smart);
        let smart_info = if smart_standby {
            None
        } else {
            parse_smartctl(raw_smart)
        };

        disks.push(DiskInfo {
            slot: name,
            device,
            status,
            temp_c,
            size_bytes,
            used_bytes,
            free_bytes,
            fs_type,
            smart: smart_info,
            smart_standby,
        });
    }

    disks
}

struct DfEntry {
    fs: String,
    used: u64,
    avail: u64,
}

fn parse_df(raw: &str) -> HashMap<String, DfEntry> {
    let mut map = HashMap::new();
    for line in raw.lines().skip(1) {
        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.len() < 6 {
            continue;
        }
        let fs = parts[0].to_owned();
        let used = parts[2].parse().unwrap_or(0);
        let avail = parts[3].parse().unwrap_or(0);
        let mount = parts[5].to_owned();
        map.insert(
            mount,
            DfEntry {
                fs: fs.clone(),
                used,
                avail,
            },
        );
        map.insert(parts[0].to_owned(), DfEntry { fs, used, avail });
    }
    map
}

/// Whether smartctl (`-n standby`) skipped the disk because it is spun down: it then prints
/// only a message ("Device is in STANDBY mode, exit(2)"; SLEEP for some disks).
fn smartctl_in_standby(raw: &str) -> bool {
    let Ok(v) = serde_json::from_str::<serde_json::Value>(raw) else {
        return false;
    };
    v["smartctl"]["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|m| m["string"].as_str())
        .any(|s| s.contains("STANDBY mode") || s.contains("SLEEP mode"))
}

/// None without an overall SMART verdict (no answer, a device without SMART, smartctl
/// failed): all-zero values would read as a healthy disk and clear its alerts.
fn parse_smartctl(raw: &str) -> Option<SmartInfo> {
    if raw.trim().is_empty() {
        return None;
    }
    let v: serde_json::Value = serde_json::from_str(raw).ok()?;

    let passed = v["smart_status"]["passed"].as_bool()?;
    let temp_c = v["temperature"]["current"].as_i64().map(|t| t as i32);
    let power_on_hours = v["power_on_time"]["hours"].as_u64().unwrap_or(0);

    let mut reallocated_sectors = 0u64;
    let mut pending_sectors = 0u64;
    let mut uncorrectable = 0u64;
    let mut reported_uncorrect = 0u64;

    if let Some(attrs) = v["ata_smart_attributes"]["table"].as_array() {
        for attr in attrs {
            let id = attr["id"].as_u64().unwrap_or(0);
            let raw_val = attr["raw"]["value"].as_u64().unwrap_or(0);
            match id {
                5 => reallocated_sectors = raw_val,
                187 => reported_uncorrect = raw_val,
                197 => pending_sectors = raw_val,
                198 => uncorrectable = raw_val,
                _ => {}
            }
        }
    }

    Some(SmartInfo {
        passed,
        reallocated_sectors,
        pending_sectors,
        uncorrectable,
        reported_uncorrect,
        power_on_hours,
        temp_c,
    })
}

#[allow(clippy::too_many_arguments)]
fn parse_system(
    meminfo: &str,
    loadavg: &str,
    uptime_raw: &str,
    stat1: &str,
    stat2: &str,
    hostname: &str,
    uname_r: &str,
    unraid_ver: &str,
    cpu_temp_raw: &str,
) -> SystemInfo {
    let mem_map = parse_meminfo(meminfo);
    let mem_total = kb_to_bytes(&mem_map, "MemTotal");
    let mem_avail = kb_to_bytes(&mem_map, "MemAvailable");
    let mem_used = mem_total.saturating_sub(mem_avail);
    let swap_total = kb_to_bytes(&mem_map, "SwapTotal");
    let swap_free = kb_to_bytes(&mem_map, "SwapFree");
    let swap_used = swap_total.saturating_sub(swap_free);

    let la: Vec<&str> = loadavg.split_whitespace().collect();
    let load_1m = la.first().and_then(|s| s.parse().ok()).unwrap_or(0.0);
    let load_5m = la.get(1).and_then(|s| s.parse().ok()).unwrap_or(0.0);
    let load_15m = la.get(2).and_then(|s| s.parse().ok()).unwrap_or(0.0);

    let uptime_secs = uptime_raw
        .split_whitespace()
        .next()
        .and_then(|s| s.parse::<f64>().ok())
        .map(|f| f as u64)
        .unwrap_or(0);

    let cpu_pct = cpu_pct_from_stat(stat1, stat2);
    let cpu_temp_c =
        cpu_temp_raw
            .trim()
            .parse::<i32>()
            .ok()
            .map(|t| if t > 1000 { t / 1000 } else { t });

    let unraid_version = unraid_ver.lines().find_map(|l| {
        l.split_once('=')
            .map(|(_, v)| v.trim().trim_matches('"').to_owned())
    });

    SystemInfo {
        hostname: hostname.trim().to_owned(),
        uptime_secs,
        cpu_pct,
        mem_total_bytes: mem_total,
        mem_used_bytes: mem_used,
        swap_total_bytes: swap_total,
        swap_used_bytes: swap_used,
        load_1m,
        load_5m,
        load_15m,
        cpu_temp_c,
        kernel_version: Some(uname_r.trim().to_owned()),
        unraid_version,
    }
}

fn kb_to_bytes(map: &HashMap<String, String>, key: &str) -> u64 {
    map.get(key)
        .and_then(|v| v.split_whitespace().next())
        .and_then(|s| s.parse::<u64>().ok())
        .map(|kb| kb * 1024)
        .unwrap_or(0)
}

fn cpu_pct_from_stat(s1: &str, s2: &str) -> f32 {
    fn parse_cpu(s: &str) -> Option<(u64, u64)> {
        let line = s.lines().find(|l| l.starts_with("cpu "))?;
        let nums: Vec<u64> = line
            .split_whitespace()
            .skip(1)
            .filter_map(|n| n.parse().ok())
            .collect();
        if nums.len() < 4 {
            return None;
        }
        let idle = nums[3] + nums.get(4).copied().unwrap_or(0);
        let total = nums.iter().sum();
        Some((idle, total))
    }
    let Some((idle1, total1)) = parse_cpu(s1) else {
        return 0.0;
    };
    let Some((idle2, total2)) = parse_cpu(s2) else {
        return 0.0;
    };
    let delta_total = (total2 - total1) as f32;
    let delta_idle = (idle2 - idle1) as f32;
    if delta_total <= 0.0 {
        return 0.0;
    }
    (1.0 - delta_idle / delta_total) * 100.0
}

/// Marks the containers of the stacks switched off on purpose (`[docker] disabled_stacks`).
pub(crate) fn switch_off(docker: &mut [ContainerInfo], disabled_stacks: &[String]) {
    for container in docker {
        container.switched_off = container
            .stack
            .as_ref()
            .is_some_and(|stack| disabled_stacks.contains(stack));
    }
}

/// The containers and whether they could be read at all (else no container's alert state
/// changes: `scheduler`).
fn read_docker(raw: &str) -> (Vec<ContainerInfo>, bool) {
    match parse_docker(raw) {
        Some(docker) => (docker, true),
        None => (Vec::new(), false),
    }
}

/// The containers `docker inspect` describes, or None when its answer is no list of
/// containers. Nothing printed is None too: a Docker daemon that is down (or a `docker ps`
/// that failed) answers nothing, and "0/0 running" would forget every container's alert
/// state. No containers at all is `[]` (health-collect prints it).
fn parse_docker(raw: &str) -> Option<Vec<ContainerInfo>> {
    if raw.trim().is_empty() {
        warn!("Docker inspect answered nothing (is the Docker daemon down?)");
        return None;
    }
    let arr: serde_json::Value = match serde_json::from_str(raw) {
        Ok(v) => v,
        Err(e) => {
            warn!("Docker inspect parse error: {e}");
            return None;
        }
    };
    let Some(list) = arr.as_array() else {
        warn!("Docker inspect answered no list");
        return None;
    };

    let time = |v: &serde_json::Value| {
        v.as_str()
            .and_then(|t| DateTime::parse_from_rfc3339(t).ok())
            .map(|t| t.with_timezone(&Utc))
            .filter(|t| t.timestamp() > 0) // "0001-01-01T00:00:00Z": never
    };
    let containers = list
        .iter()
        .filter_map(|c| {
            let raw_name = c["Name"]
                .as_str()
                .unwrap_or("")
                .trim_start_matches('/')
                .to_owned();
            if raw_name.is_empty() {
                return None;
            }
            let state = c["State"]["Status"]
                .as_str()
                .unwrap_or("unknown")
                .to_owned();
            let image = c["Config"]["Image"].as_str().unwrap_or("").to_owned();
            let restart_count = c["RestartCount"].as_u64().unwrap_or(0) as u32;
            let started_at = time(&c["State"]["StartedAt"]);
            let health = c["State"]["Health"]["Status"].as_str().map(str::to_owned);
            Some(ContainerInfo {
                name: raw_name,
                state,
                image,
                restart_count,
                started_at,
                created_at: time(&c["Created"]),
                health,
                exit_code: c["State"]["ExitCode"].as_i64(),
                oom_killed: c["State"]["OOMKilled"].as_bool().unwrap_or(false),
                finished_at: time(&c["State"]["FinishedAt"]),
                restart_policy: c["HostConfig"]["RestartPolicy"]["Name"]
                    .as_str()
                    .map(str::to_owned),
                stack: c["Config"]["Labels"]["house-infra.stack"]
                    .as_str()
                    .map(str::to_owned),
                error: c["State"]["Error"]
                    .as_str()
                    .map(str::trim)
                    .filter(|e| !e.is_empty())
                    .map(str::to_owned),
                switched_off: false,
            })
        })
        .collect();
    Some(containers)
}

fn parse_backups(jobs: &[BackupJobConfig], results: &[(String, String)]) -> Vec<BackupInfo> {
    jobs.iter()
        .zip(results.iter())
        .map(|(job, (_, ts_raw))| {
            let ts_raw = ts_raw.trim();
            let last_backup_at: Option<DateTime<Utc>> = ts_raw
                .parse::<f64>()
                .ok()
                .and_then(|ts| Utc.timestamp_opt(ts as i64, 0).single());

            let age_secs = last_backup_at
                .map(|t| Utc::now().signed_duration_since(t).num_seconds().max(0) as u64);

            let status = match (last_backup_at.is_some(), age_secs) {
                (false, _) => BackupStatus::Missing,
                (true, Some(age)) if age > job.max_age_hours * 3600 => BackupStatus::Stale,
                _ => BackupStatus::Ok,
            };

            BackupInfo {
                name: job.name.clone(),
                last_backup_at,
                age_secs,
                status,
            }
        })
        .collect()
}

fn parse_ups(raw: &str) -> Option<UpsInfo> {
    if raw.trim().is_empty() {
        return None;
    }

    let map: HashMap<String, String> = raw
        .lines()
        .filter_map(|line| {
            let (k, v) = line.split_once(':')?;
            Some((k.trim().to_owned(), v.trim().to_owned()))
        })
        .collect();

    if map.is_empty() {
        return None;
    }

    let state = UpsState::parse(map.get("ups.status").map(|s| s.as_str()).unwrap_or(""));
    let model = map
        .get("device.model")
        .cloned()
        .unwrap_or_else(|| "UPS".to_owned());
    let battery_charge_pct = map
        .get("battery.charge")
        .and_then(|s| s.parse().ok())
        .unwrap_or(100);
    let battery_runtime_secs = map
        .get("battery.runtime")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let load_pct = map
        .get("ups.load")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let input_voltage = map
        .get("input.voltage")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0.0);
    let output_voltage = map
        .get("output.voltage")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0.0);

    Some(UpsInfo {
        model,
        state,
        battery_charge_pct,
        battery_runtime_secs,
        load_pct,
        input_voltage,
        output_voltage,
    })
}

// ── Health score and issue detection ─────────────────────────────────────────

pub(crate) fn score(snap: &UnraidSnapshot, thr: &Thresholds) -> (u8, Vec<HealthIssue>) {
    let mut issues = Vec::new();
    let mut deductions: i32 = 0;

    match snap.array.state {
        ArrayState::Degraded => {
            push(
                &mut issues,
                IssueLevel::Critical,
                "array_degraded",
                "Array is DEGRADED: disk missing or failed",
                30,
                &mut deductions,
            );
        }
        ArrayState::Error => {
            push(
                &mut issues,
                IssueLevel::Critical,
                "array_error",
                "Array in ERROR state",
                25,
                &mut deductions,
            );
        }
        ArrayState::Stopped => {
            push(
                &mut issues,
                IssueLevel::Warning,
                "array_stopped",
                "Array is stopped",
                10,
                &mut deductions,
            );
        }
        _ => {}
    }
    // Parity errors are no issue here, only shown with the array: the monitoring's rule
    // (UnraidParityErrors) reports them, for a limited time after the check.

    for disk in &snap.disks {
        if disk.status != DiskStatus::Ok
            && disk.status != DiskStatus::NotPresent
            && disk.status != DiskStatus::Disabled
        {
            push(
                &mut issues,
                IssueLevel::Critical,
                &format!("disk_status:{}", disk.device),
                &format!(
                    "Disk {} ({}) status: {}",
                    disk.slot,
                    disk.device,
                    disk.status.label()
                ),
                20,
                &mut deductions,
            );
        }

        if let Some(ref smart) = disk.smart {
            if !smart.passed {
                push(
                    &mut issues,
                    IssueLevel::Critical,
                    &format!("disk_smart_fail:{}", disk.device),
                    &format!("SMART FAILED on {} ({})", disk.slot, disk.device),
                    25,
                    &mut deductions,
                );
            } else if smart.reallocated_sectors >= thr.smart_realloc_warning {
                push(
                    &mut issues,
                    IssueLevel::Warning,
                    &format!("disk_realloc:{}", disk.device),
                    &format!(
                        "{} ({}) has {} reallocated sectors",
                        disk.slot, disk.device, smart.reallocated_sectors
                    ),
                    10,
                    &mut deductions,
                );
                with_value(&mut issues, smart.reallocated_sectors);
            }
            if smart.pending_sectors > 0 {
                push(
                    &mut issues,
                    IssueLevel::Warning,
                    &format!("disk_pending:{}", disk.device),
                    &format!(
                        "{} ({}) has {} pending sectors",
                        disk.slot, disk.device, smart.pending_sectors
                    ),
                    8,
                    &mut deductions,
                );
                with_value(&mut issues, smart.pending_sectors);
            }
        }

        if let Some(temp) = disk.temp_c {
            if temp >= thr.disk_temp_critical_c {
                push(
                    &mut issues,
                    IssueLevel::Critical,
                    &format!("disk_temp_crit:{}", disk.device),
                    &format!(
                        "{} ({}) temperature critical: {}°C",
                        disk.slot, disk.device, temp
                    ),
                    15,
                    &mut deductions,
                );
            } else if temp >= thr.disk_temp_warning_c {
                push(
                    &mut issues,
                    IssueLevel::Warning,
                    &format!("disk_temp_warn:{}", disk.device),
                    &format!(
                        "{} ({}) temperature elevated: {}°C",
                        disk.slot, disk.device, temp
                    ),
                    5,
                    &mut deductions,
                );
            }
        }

        if let Some(pct) = disk.used_pct() {
            if pct >= thr.storage_critical_pct {
                push(
                    &mut issues,
                    IssueLevel::Critical,
                    &format!("storage_crit:{}", disk.slot),
                    &format!("{} disk {}% full", disk.slot, pct),
                    10,
                    &mut deductions,
                );
            } else if pct >= thr.storage_warning_pct {
                push(
                    &mut issues,
                    IssueLevel::Warning,
                    &format!("storage_warn:{}", disk.slot),
                    &format!("{} disk {}% full", disk.slot, pct),
                    5,
                    &mut deductions,
                );
            }
        }
    }

    let mem_pct = snap.system.mem_pct();
    if mem_pct >= thr.memory_warning_pct {
        push(
            &mut issues,
            IssueLevel::Warning,
            "high_memory",
            &format!("Memory usage high: {}%", mem_pct),
            5,
            &mut deductions,
        );
    }

    // Of a stack switched off on purpose: no issue of any kind.
    for c in snap.docker.iter().filter(|c| !c.switched_off) {
        if c.not_running_problem(snap.taken_at) {
            push(
                &mut issues,
                IssueLevel::Warning,
                &format!("container_not_running:{}", c.name),
                &format!("Container {} not running (state: {})", c.name, c.state),
                3,
                &mut deductions,
            );
        }
        // Exited: when it failed, or a stack's container that is to run stands still; a
        // finished job or one outside the stacks stopped from outside stays quiet.
        if let Some(problem) = c.exit_problem(snap.taken_at) {
            push(
                &mut issues,
                IssueLevel::Warning,
                &format!("container_exited:{}", c.name),
                &problem,
                3,
                &mut deductions,
            );
        }
        // Running, but its healthcheck says it does not work: compose healthchecks carry the
        // heartbeats and readiness checks of the house stacks, which reached no one before.
        if c.is_unhealthy() {
            push(
                &mut issues,
                IssueLevel::Warning,
                &format!("container_unhealthy:{}", c.name),
                &format!("Container {} is unhealthy (its healthcheck fails)", c.name),
                3,
                &mut deductions,
            );
        }
        // Only while it keeps restarting: once up a day, the count is history.
        if c.restart_count >= thr.docker_restart_warning && c.restarted_recently(snap.taken_at) {
            push(
                &mut issues,
                IssueLevel::Warning,
                &format!("container_restarts:{}", c.name),
                &format!(
                    "Container {} has restarted {} times",
                    c.name, c.restart_count
                ),
                3,
                &mut deductions,
            );
        }
    }

    for b in &snap.backups {
        match b.status {
            BackupStatus::Missing => {
                push(
                    &mut issues,
                    IssueLevel::Critical,
                    &format!("backup_missing:{}", b.name),
                    &format!("Backup missing: {}", b.name),
                    15,
                    &mut deductions,
                );
            }
            BackupStatus::Stale => {
                let age_h = b.age_secs.map(|s| s / 3600).unwrap_or(0);
                push(
                    &mut issues,
                    IssueLevel::Warning,
                    &format!("backup_stale:{}", b.name),
                    &format!("Backup stale: {} ({}h ago)", b.name, age_h),
                    10,
                    &mut deductions,
                );
            }
            BackupStatus::Ok => {}
        }
    }

    if let Some(ref ups) = snap.ups {
        if ups.state.is_critical() {
            push(
                &mut issues,
                IssueLevel::Critical,
                "ups_low_battery",
                &format!(
                    "UPS battery critical: {}% ({}s runtime)",
                    ups.battery_charge_pct, ups.battery_runtime_secs
                ),
                30,
                &mut deductions,
            );
        } else if ups.state.is_warning() {
            push(
                &mut issues,
                IssueLevel::Warning,
                "ups_on_battery",
                &format!(
                    "UPS on battery: {}% charged ({}s runtime)",
                    ups.battery_charge_pct, ups.battery_runtime_secs
                ),
                20,
                &mut deductions,
            );
        }
    }

    let score = (100i32 - deductions).clamp(0, 100) as u8;
    (score, issues)
}

fn push(
    issues: &mut Vec<HealthIssue>,
    level: IssueLevel,
    code: &str,
    message: &str,
    deduction: u8,
    total: &mut i32,
) {
    *total += deduction as i32;
    issues.push(HealthIssue {
        level,
        code: code.to_owned(),
        message: message.to_owned(),
        deduction,
        value: None,
    });
}

/// The number the issue pushed last is about (more is worse).
fn with_value(issues: &mut [HealthIssue], value: u64) {
    if let Some(issue) = issues.last_mut() {
        issue.value = Some(value as f64);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parity_errors_come_from_the_last_check() {
        // Unraid 7.3's var.ini (2026-10-25): sbSyncErrs; sbNumErrors and mdResyncErr are gone.
        let var = parse_flat_ini("mdState=\"STARTED\"\nsbSyncErrs=\"5\"\nmdResync=\"0\"\n");
        assert_eq!(parse_array_status(&var).parity_errors, 5);
        let old = parse_flat_ini("mdState=\"STARTED\"\nsbNumErrors=\"3\"\n");
        assert_eq!(parse_array_status(&old).parity_errors, 3);
    }

    #[test]
    fn parity_errors_are_shown_with_the_array_but_are_no_issue() {
        let now = Utc.with_ymd_and_hms(2026, 10, 21, 10, 0, 0).unwrap();
        let mut snap = snapshot(Vec::new(), now);
        snap.array.parity_errors = 5;
        let (points, issues) = score(&snap, &Thresholds::default());
        assert!(issues.is_empty(), "{issues:?}");
        assert_eq!(points, 100);
        assert!(crate::reports::full_report(&snap).contains("Parity errors: 5"));
        assert!(crate::reports::parity_report(&snap).contains("Errors: 5"));
    }

    #[test]
    fn a_spun_down_disk_gives_no_smart_values() {
        // smartctl 7.5 --json -n standby on a disk in standby (exit status 2)
        let asleep = r#"{"smartctl":{"version":[7,5],"messages":[{"string":"Device is in STANDBY mode, exit(2)","severity":"information"}],"exit_status":2},"device":{"name":"/dev/sdb","type":"sat"}}"#;
        assert!(smartctl_in_standby(asleep));
        assert!(parse_smartctl(asleep).is_none());

        let awake = r#"{"smartctl":{"exit_status":0},"smart_status":{"passed":true},"power_on_time":{"hours":100},"ata_smart_attributes":{"table":[{"id":5,"raw":{"value":1728}}]}}"#;
        assert!(!smartctl_in_standby(awake));
        assert_eq!(parse_smartctl(awake).unwrap().reallocated_sectors, 1728);

        // No verdict (smartctl failed): no values, rather than a disk that reads as healthy.
        let failed = r#"{"smartctl":{"messages":[{"string":"Smartctl open device: /dev/sdz failed: No such device","severity":"error"}],"exit_status":2}}"#;
        assert!(!smartctl_in_standby(failed));
        assert!(parse_smartctl(failed).is_none());

        let ini = "[disk1]\nname=\"disk1\"\ndevice=\"sdb\"\nstatus=\"DISK_OK\"\ntemp=\"*\"\nspundown=\"1\"\n";
        let smart = HashMap::from([("sdb".to_owned(), asleep.to_owned())]);
        let disks = parse_disks(&parse_sectioned_ini(ini), &smart, "");
        assert!(disks[0].smart_standby);
        assert!(disks[0].smart.is_none());
    }

    #[test]
    fn restarts_count_only_while_the_last_start_is_recent() {
        let raw = r#"[
            {"Name": "/jitsi-openid", "RestartCount": 7, "Config": {"Image": "x"},
             "State": {"Status": "running", "StartedAt": "2026-10-17T09:30:02.351826561Z"}},
            {"Name": "/flappy", "RestartCount": 7, "Config": {"Image": "x"},
             "State": {"Status": "restarting", "StartedAt": "2026-10-21T08:00:00Z"}},
            {"Name": "/never", "RestartCount": 0, "Config": {"Image": "x"},
             "State": {"Status": "created", "StartedAt": "0001-01-01T00:00:00Z"}},
            {"Name": "/stale", "RestartCount": 0, "Config": {"Image": "x"},
             "State": {"Status": "running", "StartedAt": "2026-10-17T09:30:02Z", "Health": {"Status": "unhealthy"}}}
        ]"#;
        let docker = parse_docker(raw).unwrap();
        let now = Utc.with_ymd_and_hms(2026, 10, 21, 10, 0, 0).unwrap();
        assert_eq!(
            docker[0].started_at,
            Some(
                Utc.with_ymd_and_hms(2026, 10, 17, 9, 30, 2).unwrap()
                    + chrono::Duration::nanoseconds(351826561)
            )
        );
        assert!(!docker[0].restarted_recently(now));
        assert!(docker[1].restarted_recently(now));
        assert_eq!(docker[2].started_at, None);
        assert!(!docker[2].restarted_recently(now));
        // the healthcheck's verdict (none without one)
        assert_eq!(docker[0].health, None);
        assert!(!docker[0].is_unhealthy());
        assert!(docker[3].is_unhealthy());
        // Unknown start: assumed recent.
        let unknown = ContainerInfo {
            started_at: None,
            ..docker[0].clone()
        };
        assert!(unknown.restarted_recently(now));
    }

    /// A deploy recreating containers (2026-10-23: 21 warnings for one deploy): the new ones
    /// "created" until the ones they depend on are up, some under compose's temporary
    /// `<id>_<name>`, the old ones "removing". Quiet; created and never started for longer
    /// than the grace, or with no creation time: a warning, as before.
    #[test]
    fn a_deploy_replacing_containers_is_no_issue() {
        let raw = r#"[
            {"Name": "/6146eb635062_authentik-server", "Created": "2026-10-23T08:58:30Z", "Config": {"Image": "x"},
             "State": {"Status": "created", "StartedAt": "0001-01-01T00:00:00Z"}},
            {"Name": "/cloud-push", "Created": "2026-10-23T08:40:00Z", "Config": {"Image": "x"},
             "State": {"Status": "created", "StartedAt": "0001-01-01T00:00:00Z"}},
            {"Name": "/etherpad", "Created": "2026-10-20T08:00:00Z", "Config": {"Image": "x"},
             "State": {"Status": "removing", "StartedAt": "2026-10-20T08:00:01Z"}},
            {"Name": "/stuck", "Created": "2026-10-23T08:20:00Z", "Config": {"Image": "x"},
             "State": {"Status": "created", "StartedAt": "0001-01-01T00:00:00Z"}},
            {"Name": "/unknown", "Config": {"Image": "x"},
             "State": {"Status": "created", "StartedAt": "0001-01-01T00:00:00Z"}},
            {"Name": "/gone", "Created": "2026-10-23T08:59:00Z", "Config": {"Image": "x"},
             "State": {"Status": "dead", "StartedAt": "2026-10-23T08:59:01Z"}}
        ]"#;
        let docker = parse_docker(raw).unwrap();
        let now = Utc.with_ymd_and_hms(2026, 10, 23, 9, 0, 0).unwrap();
        assert_eq!(
            docker[0].created_at,
            Some(Utc.with_ymd_and_hms(2026, 10, 23, 8, 58, 30).unwrap())
        );
        let (_, issues) = score(&snapshot(docker, now), &Thresholds::default());
        let codes: Vec<&str> = issues.iter().map(|i| i.code.as_str()).collect();
        assert_eq!(
            codes,
            [
                "container_not_running:stuck",
                "container_not_running:unknown",
                "container_not_running:gone"
            ]
        );
    }

    /// A host with nothing wrong but its `docker` containers, at `now`.
    fn snapshot(docker: Vec<ContainerInfo>, now: DateTime<Utc>) -> UnraidSnapshot {
        UnraidSnapshot {
            taken_at: now,
            server_name: "tower".into(),
            array: ArrayStatus {
                state: ArrayState::Started,
                num_disks: 0,
                parity_errors: 0,
                sync_progress: None,
                sync_speed_kb: None,
                sync_action: None,
            },
            disks: Vec::new(),
            system: SystemInfo {
                hostname: "tower".into(),
                uptime_secs: 3600,
                cpu_pct: 1.0,
                mem_total_bytes: 100,
                mem_used_bytes: 10,
                swap_total_bytes: 0,
                swap_used_bytes: 0,
                load_1m: 0.0,
                load_5m: 0.0,
                load_15m: 0.0,
                cpu_temp_c: None,
                kernel_version: None,
                unraid_version: None,
            },
            docker,
            docker_read: true,
            backups: Vec::new(),
            ups: None,
            health_score: 100,
            issues: Vec::new(),
        }
    }

    const INSPECT: &str = include_str!("testdata/docker-inspect.json");

    #[test]
    fn inspect_gives_exit_code_restart_policy_and_stack() {
        let docker = parse_docker(INSPECT).unwrap();
        assert_eq!(docker.len(), 10);
        let wiki = &docker[0];
        assert_eq!(wiki.restart_policy.as_deref(), Some("unless-stopped"));
        assert_eq!(wiki.stack.as_deref(), Some("wiki"));
        let migrate = &docker[2];
        assert_eq!(migrate.exit_code, Some(1));
        assert_eq!(
            migrate.finished_at,
            Some(Utc.with_ymd_and_hms(2026, 10, 21, 8, 0, 3).unwrap())
        );
        // Labels null, policy "": no stack, Docker's default policy.
        assert_eq!(docker[4].stack, None);
        assert_eq!(docker[9].restart_policy.as_deref(), Some(""));
        assert_eq!(docker[9].finished_at, None);
        assert!(docker[5].oom_killed);
        assert_eq!(docker[0].error, None, "\"\" is no error");
        assert!(!docker[0].switched_off);
        // `[]`: no containers. Nothing printed (the daemon is down) or garbage: unread.
        assert_eq!(parse_docker("[]\n").unwrap().len(), 0);
        assert!(parse_docker("").is_none());
        assert!(parse_docker(" \n").is_none());
        assert!(parse_docker("Error response from daemon").is_none());
        assert!(parse_docker("{\"message\": \"x\"}").is_none());
    }

    /// health-collect (house-infra scripts/unraid/health-collect.sh, SEC-10) answers only the
    /// fields parse_docker reads, never Env, Cmd, Mounts or healthcheck output. Both files come
    /// from house-infra tests/health_collect (`inspect-full.json`, and the script's answer to it
    /// as `inspect-projected.json`; tests/test_health_collect.py there checks the copies).
    #[test]
    fn projected_inspect_parses_like_the_full_one() {
        let full = parse_docker(include_str!("testdata/docker-inspect-full.json")).unwrap();
        let projected =
            parse_docker(include_str!("testdata/docker-inspect-projected.json")).unwrap();
        assert_eq!(projected.len(), 5);
        assert_eq!(
            serde_json::to_value(&projected).unwrap(),
            serde_json::to_value(&full).unwrap()
        );
        let [vault, indexer, broken, bridge, plain] = &projected[..] else {
            unreachable!()
        };
        assert_eq!(vault.health.as_deref(), Some("healthy"));
        assert_eq!(vault.stack.as_deref(), Some("vault"));
        assert!(vault.started_at.is_some() && vault.created_at.is_some());
        assert!(indexer.oom_killed && indexer.health.is_none() && indexer.stack.is_none());
        assert_eq!(indexer.exit_code, Some(137));
        // its label house-infra.health.ignore is read no more (2026-12, run E6)
        assert!(!broken.switched_off && broken.started_at.is_none());
        assert_eq!(broken.restart_policy.as_deref(), Some(""));
        assert!(broken
            .error
            .as_deref()
            .unwrap()
            .contains("\"mount\" <src> & dst\nline two"));
        assert_eq!(bridge.health.as_deref(), Some("unhealthy"));
        assert_eq!(
            (bridge.stack.as_deref(), bridge.restart_count),
            (Some(""), 12)
        );
        assert_eq!(plain.name, "übung-café");
        assert!(!plain.switched_off && plain.stack.is_none());
    }

    #[test]
    fn exited_containers_are_reported_when_they_failed() {
        let now = Utc.with_ymd_and_hms(2026, 10, 21, 10, 0, 0).unwrap();
        let snap = snapshot(parse_docker(INSPECT).unwrap(), now);
        let (points, issues) = score(&snap, &Thresholds::default());
        let exited: Vec<(&str, &str)> = issues
            .iter()
            .filter(|i| i.code.starts_with("container_exited:"))
            .map(|i| (i.code.as_str(), i.message.as_str()))
            .collect();
        assert_eq!(
            exited,
            [
                (
                    "container_exited:db-migrate",
                    "Container db-migrate (stack wiki) failed: exit code 1"
                ),
                (
                    "container_exited:chat-bridge",
                    "Container chat-bridge (stack matrix) is down (exit code 0), although it is to run"
                ),
                (
                    "container_exited:indexer",
                    "Container indexer stopped: out of memory (exit code 137)"
                ),
                (
                    "container_exited:worker",
                    "Container worker (stack jobs) failed: exit code 2"
                ),
            ]
        );
        // The bridge of a stack, "unless-stopped", down with exit 0: a word (tuwunel after the
        // Docker restart of 2026-10-24). Quiet: the finished backup and setup jobs (exit 0),
        // the media server outside the stacks stopped from outside (SIGTERM), the web app
        // replaced a minute ago (a deploy).
        for quiet in [
            "backup-job",
            "one-shot-done",
            "media-server",
            "web-app",
            "wiki",
        ] {
            assert!(
                !issues
                    .iter()
                    .any(|i| i.code.ends_with(&format!(":{quiet}"))),
                "{quiet}: {issues:?}"
            );
        }
        // Created, never started: not running, as before; never counted as exited.
        assert!(issues
            .iter()
            .any(|i| i.code == "container_not_running:never-ran"));
        assert!(!issues
            .iter()
            .any(|i| i.code == "container_not_running:db-migrate"));
        // …and the worker's restarts before it gave up: six warnings in all.
        assert!(issues.iter().any(|i| i.code == "container_restarts:worker"));
        assert_eq!(issues.len(), 6, "{issues:?}");
        assert_eq!(points, 100 - 6 * 3);
        // The web app of a stack still down after the grace (exit 0): it is to run, a word.
        let later = now + chrono::Duration::minutes(EXITED_GRACE_MINUTES);
        let snap = snapshot(parse_docker(INSPECT).unwrap(), later);
        let (_, issues) = score(&snap, &Thresholds::default());
        assert!(issues.iter().any(|i| i.code == "container_exited:web-app"));
    }

    const INSPECT_STOPPED: &str = include_str!("testdata/docker-inspect-stopped.json");

    #[test]
    fn stack_containers_that_are_to_run_are_reported_when_they_stand_still() {
        let now = Utc.with_ymd_and_hms(2026, 10, 21, 10, 0, 0).unwrap();
        let docker = parse_docker(INSPECT_STOPPED).unwrap();
        assert_eq!(
            docker[3].error.as_deref(),
            Some(
                "error while creating mount source path '/mnt/user/example': \
                 mkdir /mnt/user/example: no such device"
            )
        );
        // the stack `legacy` is switched off on purpose (`[docker] disabled_stacks`)
        let mut docker = docker;
        switch_off(&mut docker, &["legacy".to_owned()]);
        assert!(docker[6].switched_off && docker[7].switched_off);
        assert!(!docker[5].switched_off);
        let snap = snapshot(docker, now);
        let (points, issues) = score(&snap, &Thresholds::default());
        let found: Vec<(&str, &str)> = issues
            .iter()
            .map(|i| (i.code.as_str(), i.message.as_str()))
            .collect();
        assert_eq!(
            found,
            [
                (
                    "container_exited:notes",
                    "Container notes (stack notes) is down (exit code 0), although it is to run"
                ),
                (
                    "container_exited:photos",
                    "Container photos (stack photos) is down (exit code 143), although it is to run"
                ),
                (
                    "container_exited:search",
                    "Container search (stack search) is down (exit code 137), although it is to run"
                ),
                (
                    "container_exited:files",
                    "Container files (stack files) failed: error while creating mount source \
                     path '/mnt/user/example': mkdir /mnt/user/example: no such device \
                     (exit code 128)"
                ),
                (
                    "container_exited:cache",
                    "Container cache (stack cache) stopped: out of memory (exit code 137)"
                ),
                (
                    "container_exited:importer",
                    "Container importer (stack jobs) failed: exit code 1"
                ),
            ]
        );
        assert_eq!(points, 100 - 6 * 3);
        // `docker compose stop` (exit 0), `docker stop` (143, and 137 after its timeout) of a
        // stack's containers with "always"/"unless-stopped": they are to run, a word each (since
        // 2026-10-24). Of a stack switched off on purpose: quiet even with exit code 1, or never
        // started.
        for quiet in ["legacy-tool", "sidecar"] {
            assert!(
                !issues
                    .iter()
                    .any(|i| i.code.ends_with(&format!(":{quiet}"))),
                "{quiet}: {issues:?}"
            );
        }
        let report = crate::reports::docker_report(&snap);
        assert!(report.contains("🔴 photos (exited, code 143)"), "{report}");
        assert!(report.contains("🔴 files (exited, code 128)"), "{report}");
        assert!(
            report.contains("⚪ legacy-tool (stack switched off)"),
            "{report}"
        );
    }

    #[test]
    fn reports_tell_failed_from_finished_containers() {
        let now = Utc.with_ymd_and_hms(2026, 10, 21, 10, 0, 0).unwrap();
        let mut snap = snapshot(parse_docker(INSPECT).unwrap(), now);
        let report = crate::reports::docker_report(&snap);
        assert!(
            report.contains("🔴 db-migrate (exited, code 1)"),
            "{report}"
        );
        assert!(
            report.contains("⚪ backup-job (exited, code 0)"),
            "{report}"
        );
        assert!(
            report.contains("⚪ media-server (exited, code 143)"),
            "{report}"
        );
        assert!(report.contains("🔴 never-ran (created)"), "{report}");
        let full = crate::reports::full_report(&snap);
        assert!(full.contains("🐳 **Docker** · 1/10 running"), "{full}");
        // The Docker daemon down: health-collect prints nothing. Unread, not "0/0 running".
        (snap.docker, snap.docker_read) = read_docker("");
        assert!(snap.docker.is_empty() && !snap.docker_read);
        assert!(!crate::reports::full_report(&snap).contains("0/0 running"));
        assert!(crate::reports::full_report(&snap).contains("could not be read"));
        assert!(crate::reports::docker_report(&snap).contains("could not be read"));
    }
}
