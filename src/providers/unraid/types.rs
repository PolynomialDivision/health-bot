use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

// ── Top-level snapshot ────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UnraidSnapshot {
    pub taken_at: DateTime<Utc>,
    pub server_name: String,
    pub array: ArrayStatus,
    pub disks: Vec<DiskInfo>,
    pub system: SystemInfo,
    pub docker: Vec<ContainerInfo>,
    /// False when `docker inspect` answered something unreadable: `docker` is then empty
    /// for want of data, not because nothing runs (the container alerts keep their state).
    #[serde(default = "yes")]
    pub docker_read: bool,
    pub backups: Vec<BackupInfo>,
    pub ups: Option<UpsInfo>,
    pub health_score: u8,
    pub issues: Vec<HealthIssue>,
}

fn yes() -> bool {
    true
}

// ── Array ─────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArrayStatus {
    pub state: ArrayState,
    pub num_disks: u32,
    pub parity_errors: u64,
    /// Active sync (parity check, rebuild): 0.0–100.0 percent.
    pub sync_progress: Option<f64>,
    pub sync_speed_kb: Option<u64>,
    /// Human-readable sync action label, e.g. "Parity check", "Parity rebuild".
    pub sync_action: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArrayState {
    Started,
    Stopped,
    Degraded,
    Syncing,
    Error,
    Unknown,
}

impl ArrayState {
    pub fn parse(s: &str) -> Self {
        match s.trim_matches('"') {
            "STARTED" => Self::Started,
            "STOPPED" => Self::Stopped,
            "SAFE+" => Self::Started, // array safe mode
            s if s.contains("DEGRADED") => Self::Degraded,
            s if s.contains("SYNC") || s.contains("CHECK") => Self::Syncing,
            s if s.contains("ERROR") => Self::Error,
            _ => Self::Unknown,
        }
    }

    pub fn label(&self) -> &'static str {
        match self {
            Self::Started => "Started",
            Self::Stopped => "Stopped",
            Self::Degraded => "DEGRADED",
            Self::Syncing => "Syncing",
            Self::Error => "ERROR",
            Self::Unknown => "Unknown",
        }
    }

    #[allow(dead_code)]
    pub fn is_healthy(&self) -> bool {
        matches!(self, Self::Started | Self::Syncing)
    }
}

// ── Disks ─────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiskInfo {
    /// Logical slot name: "parity", "parity2", "disk1", "cache", etc.
    pub slot: String,
    /// Kernel device: "sda", "sdb", etc.
    pub device: String,
    pub status: DiskStatus,
    pub temp_c: Option<i32>,
    pub size_bytes: u64,
    pub used_bytes: Option<u64>,
    pub free_bytes: Option<u64>,
    pub fs_type: Option<String>,
    pub smart: Option<SmartInfo>,
    /// SMART not read because the disk is spun down (smartctl -n standby): `smart` is None
    /// for want of data.
    #[serde(default)]
    pub smart_standby: bool,
}

impl DiskInfo {
    pub fn used_pct(&self) -> Option<u8> {
        match (self.used_bytes, self.size_bytes) {
            (Some(used), size) if size > 0 => Some((used * 100 / size) as u8),
            _ => None,
        }
    }

    pub fn is_parity(&self) -> bool {
        self.slot.starts_with("parity")
    }

    pub fn is_cache(&self) -> bool {
        self.slot.starts_with("cache")
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiskStatus {
    Ok,
    Invalid,
    NotPresent,
    Wrong,
    Missing,
    Disabled,
    Error,
    Unknown,
}

impl DiskStatus {
    pub fn parse(s: &str) -> Self {
        match s.trim_matches('"') {
            "DISK_OK" => Self::Ok,
            "DISK_INVALID" => Self::Invalid,
            "DISK_NP" => Self::NotPresent,
            "DISK_WRONG" => Self::Wrong,
            "DISK_NP_MISSING" => Self::Missing,
            "DISK_NP_DSBL" => Self::Disabled,
            s if s.contains("ERR") => Self::Error,
            _ => Self::Unknown,
        }
    }

    pub fn label(&self) -> &'static str {
        match self {
            Self::Ok => "OK",
            Self::Invalid => "INVALID",
            Self::NotPresent => "Not Present",
            Self::Wrong => "WRONG",
            Self::Missing => "MISSING",
            Self::Disabled => "Disabled",
            Self::Error => "ERROR",
            Self::Unknown => "Unknown",
        }
    }

    #[allow(dead_code)]
    pub fn is_healthy(&self) -> bool {
        matches!(self, Self::Ok | Self::NotPresent | Self::Disabled)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SmartInfo {
    pub passed: bool,
    pub reallocated_sectors: u64,
    pub pending_sectors: u64,
    pub uncorrectable: u64,
    pub reported_uncorrect: u64,
    pub power_on_hours: u64,
    pub temp_c: Option<i32>,
}

// ── System ────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SystemInfo {
    pub hostname: String,
    pub uptime_secs: u64,
    pub cpu_pct: f32,
    pub mem_total_bytes: u64,
    pub mem_used_bytes: u64,
    pub swap_total_bytes: u64,
    pub swap_used_bytes: u64,
    pub load_1m: f32,
    pub load_5m: f32,
    pub load_15m: f32,
    pub cpu_temp_c: Option<i32>,
    pub kernel_version: Option<String>,
    pub unraid_version: Option<String>,
}

impl SystemInfo {
    pub fn mem_pct(&self) -> u8 {
        if self.mem_total_bytes == 0 {
            return 0;
        }
        (self.mem_used_bytes * 100 / self.mem_total_bytes) as u8
    }

    pub fn swap_pct(&self) -> u8 {
        if self.swap_total_bytes == 0 {
            return 0;
        }
        (self.swap_used_bytes * 100 / self.swap_total_bytes) as u8
    }

    pub fn uptime_human(&self) -> String {
        let days = self.uptime_secs / 86400;
        let hours = (self.uptime_secs % 86400) / 3600;
        let mins = (self.uptime_secs % 3600) / 60;
        match (days, hours, mins) {
            (0, 0, m) => format!("{m}m"),
            (0, h, m) => format!("{h}h {m}m"),
            (d, h, _) => format!("{d}d {h}h"),
        }
    }
}

// ── Docker ────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContainerInfo {
    pub name: String,
    pub state: String,
    pub image: String,
    /// Restarts since the container was created: never goes down again.
    pub restart_count: u32,
    /// When it last started (each restart sets it).
    #[serde(default)]
    pub started_at: Option<DateTime<Utc>>,
    /// When the container was created (`Created`): a deploy creates it before it starts it.
    #[serde(default)]
    pub created_at: Option<DateTime<Utc>>,
    /// Its healthcheck's verdict (healthy, unhealthy, starting); None without a healthcheck.
    #[serde(default)]
    pub health: Option<String>,
    /// The exit code of its last run (meaningful once it has exited).
    #[serde(default)]
    pub exit_code: Option<i64>,
    /// Killed for want of memory (the kernel's OOM killer).
    #[serde(default)]
    pub oom_killed: bool,
    /// When its last run ended (None while it never ended).
    #[serde(default)]
    pub finished_at: Option<DateTime<Utc>>,
    /// Docker's restart policy: "no", "always", "unless-stopped", "on-failure" (None or ""
    /// is Docker's default, "no").
    #[serde(default)]
    pub restart_policy: Option<String>,
    /// The house-infra stack it belongs to (its label `house-infra.stack`).
    #[serde(default)]
    pub stack: Option<String>,
    /// Docker's own error for its last run (`State.Error`: it could not be started, a mount
    /// that failed); None or "" when there was none.
    #[serde(default)]
    pub error: Option<String>,
    /// Of a stack switched off on purpose (`[docker] disabled_stacks`): never an issue,
    /// whatever its state.
    #[serde(default)]
    pub switched_off: bool,
}

/// Restarts count while the container's last start is this recent; up that long since,
/// they are history (e.g. a dependency that was down during a deploy).
pub const RESTARTS_RECENT_HOURS: i64 = 24;

/// An exited container counts once it has been down this long: a deploy stops a container
/// and replaces it within seconds, and that is no news.
pub const EXITED_GRACE_MINUTES: i64 = 5;

/// A container created but never started counts once it is this old: a deploy creates the new
/// containers first and starts each once the ones it depends on are healthy, which takes
/// minutes (cloud waits for its setup).
pub const CREATED_GRACE_MINUTES: i64 = 30;

/// Exit codes of a process ended by a signal from outside: SIGTERM (`docker stop`, the
/// Unraid UI) and SIGKILL (`docker stop` after its timeout), unless the OOM killer sent it.
const STOPPED_FROM_OUTSIDE: [i64; 2] = [143, 137];

impl ContainerInfo {
    pub fn is_running(&self) -> bool {
        self.state == "running"
    }

    /// Not running, and worth a word. Not: exited (that is `exit_problem`), being removed (a
    /// deploy replacing it, seconds; one that cannot be removed ends up "dead"), or created in
    /// the last `CREATED_GRACE_MINUTES` (a deploy starts it once the ones it depends on are
    /// up; also under compose's temporary `<id>_<name>`). An unknown creation time counts.
    pub fn not_running_problem(&self, now: DateTime<Utc>) -> bool {
        match self.state.as_str() {
            "running" | "exited" | "removing" => false,
            "created" => !self.created_at.is_some_and(|at| {
                now.signed_duration_since(at) < chrono::Duration::minutes(CREATED_GRACE_MINUTES)
            }),
            _ => true,
        }
    }

    /// Running, but its own healthcheck fails (a stale heartbeat, a dependency it cannot reach).
    pub fn is_unhealthy(&self) -> bool {
        self.is_running() && self.health.as_deref() == Some("unhealthy")
    }

    /// Why an exited container is worth a word, or None. A real failure is: killed for memory,
    /// an error of Docker's own (`State.Error`), or an exit code other than 0, 137 and 143,
    /// whatever its restart policy. So is one of a house-infra stack (label
    /// `house-infra.stack`) that is to run ("always", "unless-stopped") and stands still,
    /// whatever its exit code: tuwunel stayed down after a restart of the Docker service with
    /// exit 0 (2026-10-24), and nobody heard of it. Quiet: a job that finished (exit 0), a
    /// container outside the stacks stopped from outside (SIGTERM/SIGKILL from `docker stop`,
    /// the Unraid UI), any that exited in the last `EXITED_GRACE_MINUTES` (a deploy replacing
    /// it), and one of a stack switched off on purpose (`[docker] disabled_stacks`).
    pub fn exit_problem(&self, now: DateTime<Utc>) -> Option<String> {
        if self.state != "exited" || self.switched_off {
            return None;
        }
        if self.finished_at.is_some_and(|at| {
            now.signed_duration_since(at) < chrono::Duration::minutes(EXITED_GRACE_MINUTES)
        }) {
            return None;
        }
        let code = self.exit_code.unwrap_or(0);
        let name = match &self.stack {
            Some(stack) if !stack.is_empty() => format!("{} (stack {stack})", self.name),
            _ => self.name.clone(),
        };
        if self.oom_killed {
            return Some(format!(
                "Container {name} stopped: out of memory (exit code {code})"
            ));
        }
        if let Some(error) = self
            .error
            .as_deref()
            .map(str::trim)
            .filter(|e| !e.is_empty())
        {
            return Some(format!(
                "Container {name} failed: {error} (exit code {code})"
            ));
        }
        if code != 0 && !STOPPED_FROM_OUTSIDE.contains(&code) {
            return Some(format!("Container {name} failed: exit code {code}"));
        }
        let in_stack = self.stack.as_deref().is_some_and(|s| !s.is_empty());
        let to_run = matches!(
            self.restart_policy.as_deref(),
            Some("always" | "unless-stopped")
        );
        if in_stack && to_run {
            return Some(format!(
                "Container {name} is down (exit code {code}), although it is to run"
            ));
        }
        None
    }

    /// Restarted, and the last start is recent (unknown: assumed recent).
    pub fn restarted_recently(&self, now: DateTime<Utc>) -> bool {
        self.restart_count > 0
            && self.started_at.is_none_or(|at| {
                now.signed_duration_since(at) < chrono::Duration::hours(RESTARTS_RECENT_HOURS)
            })
    }
}

// ── Backups ───────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BackupInfo {
    pub name: String,
    pub last_backup_at: Option<DateTime<Utc>>,
    pub age_secs: Option<u64>,
    pub status: BackupStatus,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BackupStatus {
    Ok,
    Stale,
    Missing,
}

// ── UPS ───────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpsInfo {
    pub model: String,
    pub state: UpsState,
    pub battery_charge_pct: u8,
    pub battery_runtime_secs: u64,
    pub load_pct: u8,
    pub input_voltage: f32,
    pub output_voltage: f32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UpsState {
    Online,
    OnBattery,
    LowBattery,
    Bypass,
    Unknown,
}

impl UpsState {
    pub fn parse(s: &str) -> Self {
        if s.contains("LB") {
            return Self::LowBattery;
        }
        if s.contains("OB") {
            return Self::OnBattery;
        }
        if s.contains("OL") {
            return Self::Online;
        }
        if s.contains("BYPASS") {
            return Self::Bypass;
        }
        Self::Unknown
    }

    pub fn label(&self) -> &'static str {
        match self {
            Self::Online => "Online",
            Self::OnBattery => "On Battery",
            Self::LowBattery => "LOW BATTERY",
            Self::Bypass => "Bypass",
            Self::Unknown => "Unknown",
        }
    }

    pub fn is_critical(&self) -> bool {
        matches!(self, Self::LowBattery)
    }

    pub fn is_warning(&self) -> bool {
        matches!(self, Self::OnBattery)
    }
}

// ── Health issues ─────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthIssue {
    pub level: IssueLevel,
    /// Stable key used for alert deduplication (e.g. "disk_smart_fail:sda").
    pub code: String,
    pub message: String,
    pub deduction: u8,
    /// The number it is about, where more is worse (a disk's reallocated or pending sectors,
    /// the parity errors): an acknowledged issue whose number rises is reported again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<f64>,
}

impl IssueLevel {
    /// Critical over warning over info.
    pub fn rank(&self) -> u8 {
        match self {
            Self::Critical => 2,
            Self::Warning => 1,
            Self::Info => 0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IssueLevel {
    Critical,
    Warning,
    Info,
}

impl IssueLevel {
    pub fn emoji(&self) -> &'static str {
        match self {
            Self::Critical => "🔴",
            Self::Warning => "🟡",
            Self::Info => "ℹ️",
        }
    }
}
