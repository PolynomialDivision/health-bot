use anyhow::Result;
use chrono::Weekday;
use serde::{Deserialize, Deserializer};

use mxbot_common::clock::Zone;
pub use mxbot_common::config::{MatrixConfig, SecurityConfig, TimeOfDay};

#[derive(Deserialize)]
pub struct Config {
    pub matrix: MatrixConfig,
    #[serde(default)]
    pub security: SecurityConfig,
    pub rooms: RoomsConfig,
    pub unraid: UnraidConfig,
    pub schedule: ScheduleConfig,
    #[serde(default)]
    pub thresholds: Thresholds,
    #[serde(default)]
    pub alerts: AlertsConfig,
    #[serde(default)]
    pub backups: Vec<BackupJobConfig>,
    /// Prometheus whose firing alerts are reported like the bot's own issues (none: off).
    #[serde(default)]
    pub prometheus: Option<PrometheusConfig>,
    #[serde(default)]
    pub links: LinksConfig,
    #[serde(default)]
    pub docker: DockerConfig,
}

/// The containers on the host.
#[derive(Deserialize, Default, Clone)]
pub struct DockerConfig {
    /// The house-infra stacks switched off on purpose (`deploy.enabled: false`): their
    /// containers (label `house-infra.stack`) are never an issue, whatever their state.
    #[serde(default)]
    pub disabled_stacks: Vec<String>,
}

/// Where the links under an alert go.
#[derive(Deserialize, Default)]
pub struct LinksConfig {
    /// Grafana's address (`https://grafana.example.org`): an alert's `dashboard` (a path
    /// `/d/…`) is linked under it. None: no links.
    #[serde(default)]
    pub grafana_url: Option<String>,
}

#[derive(Deserialize)]
pub struct PrometheusConfig {
    /// http://host:port of Prometheus on the house network (no TLS).
    pub url: String,
    #[serde(default = "default_prometheus_timeout")]
    pub timeout_secs: u64,
}

fn default_prometheus_timeout() -> u64 {
    10
}

impl Config {
    /// Validate config values that can't be checked by the type system alone.
    /// Call this after deserializing, before use.
    pub fn validate(&self) -> Result<()> {
        if self.schedule.poll_interval_secs == 0 {
            anyhow::bail!("[schedule] poll_interval_secs must be at least 1");
        }
        if let Some(url) = &self.links.grafana_url {
            let scheme = url.starts_with("https://") || url.starts_with("http://");
            if !scheme || url.chars().any(|c| c.is_whitespace() || c.is_control()) {
                anyhow::bail!("[links] grafana_url must be an http(s):// address, not {url:?}");
            }
        }
        for job in &self.backups {
            if !is_safe_backup_path(&job.path) {
                anyhow::bail!(
                    "Unsafe backup path {:?}. Use only alphanumeric, '/', '.', '-', '_' (no spaces or shell metacharacters)",
                    job.path
                );
            }
            if !is_safe_backup_pattern(&job.pattern) {
                anyhow::bail!(
                    "Unsafe backup pattern {:?}. Use only alphanumeric, '.', '-', '_', '*', '?', '[', ']'",
                    job.pattern
                );
            }
        }
        Ok(())
    }
}

fn is_safe_backup_path(path: &str) -> bool {
    !path.is_empty()
        && path.len() <= 200
        && path.starts_with('/')
        && path
            .chars()
            .all(|c| matches!(c, 'a'..='z' | 'A'..='Z' | '0'..='9' | '/' | '.' | '-' | '_'))
}

fn is_safe_backup_pattern(pattern: &str) -> bool {
    !pattern.is_empty()
        && pattern.len() <= 100
        && pattern.chars().all(|c| matches!(c, 'a'..='z' | 'A'..='Z' | '0'..='9' | '.' | '-' | '_' | '*' | '?' | '[' | ']'))
}

#[derive(Deserialize)]
pub struct RoomsConfig {
    /// Primary room for commands and scheduled reports.
    pub room_id: String,
    /// Override for critical/warning alerts. Defaults to room_id.
    pub alert_room_id: Option<String>,
}

impl RoomsConfig {
    pub fn effective_alert_room(&self) -> &str {
        self.alert_room_id.as_deref().unwrap_or(&self.room_id)
    }
}

#[derive(Deserialize)]
pub struct UnraidConfig {
    /// Display name for this server (used in report headers).
    #[serde(default = "default_server_name")]
    pub name: String,
    pub host: String,
    #[serde(default = "default_ssh_port")]
    pub port: u16,
    #[serde(default = "default_ssh_user")]
    pub username: String,
    /// Plain-text password. Prefer key_path for production.
    pub password: Option<String>,
    /// Path to an SSH private key file inside the container.
    pub key_path: Option<String>,
    /// Passphrase for the private key (if encrypted).
    pub key_passphrase: Option<String>,
    /// Connection + command timeout in seconds.
    #[serde(default = "default_ssh_timeout")]
    pub timeout_secs: u64,
    /// Expected SSH host key (base64, from: ssh-keyscan -t ed25519 HOST | awk '{print $3}').
    /// Prevents MITM attacks. Strongly recommended for production.
    pub known_host_key: Option<String>,
}

fn default_server_name() -> String {
    "Unraid".to_owned()
}
fn default_ssh_port() -> u16 {
    22
}
fn default_ssh_user() -> String {
    "root".to_owned()
}
fn default_ssh_timeout() -> u64 {
    30
}

#[derive(Deserialize)]
pub struct ScheduleConfig {
    /// "HH:MM" time for the daily health report (in `timezone`).
    pub daily_report_time: TimeOfDay,
    /// Day of week for the weekly summary (0 = Sunday, 6 = Saturday).
    #[serde(
        default = "default_weekly_day",
        deserialize_with = "weekday_from_sunday"
    )]
    pub weekly_summary_day: Weekday,
    /// IANA timezone (e.g. "Europe/Berlin"); without it `TZ`, else Europe/Berlin
    /// (`mxbot_common::clock::Zone::or_env`). An unknown name is refused.
    #[serde(default)]
    pub timezone: Option<Zone>,
    /// How often to poll Unraid for alert detection (seconds, at least 1).
    #[serde(default = "default_poll_interval")]
    pub poll_interval_secs: u64,
}

fn default_weekly_day() -> Weekday {
    Weekday::Sun
}
fn default_poll_interval() -> u64 {
    60
}

/// A weekday counted from Sunday (0) to Saturday (6); anything else is refused.
fn weekday_from_sunday<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Weekday, D::Error> {
    const FROM_SUNDAY: [Weekday; 7] = [
        Weekday::Sun,
        Weekday::Mon,
        Weekday::Tue,
        Weekday::Wed,
        Weekday::Thu,
        Weekday::Fri,
        Weekday::Sat,
    ];
    let day = i64::deserialize(deserializer)?;
    usize::try_from(day)
        .ok()
        .and_then(|d| FROM_SUNDAY.get(d).copied())
        .ok_or_else(|| {
            serde::de::Error::custom(format!(
                "invalid weekly_summary_day {day} (expected 0 = Sunday … 6 = Saturday)"
            ))
        })
}

#[derive(Deserialize, Clone)]
pub struct Thresholds {
    #[serde(default = "t_disk_warn")]
    pub disk_temp_warning_c: i32,
    #[serde(default = "t_disk_crit")]
    pub disk_temp_critical_c: i32,
    #[serde(default = "t_store_warn")]
    pub storage_warning_pct: u8,
    #[serde(default = "t_store_crit")]
    pub storage_critical_pct: u8,
    #[serde(default = "t_mem_warn")]
    pub memory_warning_pct: u8,
    #[serde(default = "t_backup")]
    #[allow(dead_code)]
    pub backup_stale_hours: u64,
    #[serde(default = "t_restarts")]
    pub docker_restart_warning: u32,
    #[serde(default = "t_realloc")]
    pub smart_realloc_warning: u64,
}

impl Default for Thresholds {
    fn default() -> Self {
        Self {
            disk_temp_warning_c: t_disk_warn(),
            disk_temp_critical_c: t_disk_crit(),
            storage_warning_pct: t_store_warn(),
            storage_critical_pct: t_store_crit(),
            memory_warning_pct: t_mem_warn(),
            backup_stale_hours: t_backup(),
            docker_restart_warning: t_restarts(),
            smart_realloc_warning: t_realloc(),
        }
    }
}

fn t_disk_warn() -> i32 {
    50
}
fn t_disk_crit() -> i32 {
    60
}
fn t_store_warn() -> u8 {
    85
}
fn t_store_crit() -> u8 {
    95
}
fn t_mem_warn() -> u8 {
    85
}
fn t_backup() -> u64 {
    25
}
fn t_restarts() -> u32 {
    5
}
fn t_realloc() -> u64 {
    100
}

#[derive(Deserialize)]
pub struct AlertsConfig {
    /// Minimum seconds between identical alerts (deduplication window).
    #[serde(default = "default_cooldown")]
    pub cooldown_secs: u64,
    /// An alert lives on one message: the alerts a round raises are one message, edited to
    /// "resolved after …" line by line, repeated in its thread. Off: each alert a message of
    /// its own, repeated as a new one, nothing when it is resolved (as before 2026-12).
    #[serde(default = "yes")]
    pub one_message: bool,
    /// 🔕 from an admin on an alert message acknowledges its alerts: no repeats, and no new
    /// message when one comes back, until it gets worse, for 30 days (`alerts::ACKNOWLEDGED_FOR`);
    /// the bot offers it as a button. Only with `one_message`.
    #[serde(default = "yes")]
    pub mute_reaction: bool,
    /// A critical alert, and one that was repeated, gets a short "✅ resolved after …" notice
    /// in its message's thread when it is resolved, besides the quiet edit. Only with
    /// `one_message`.
    #[serde(default = "yes")]
    pub resolved_notice: bool,
    /// No effect since the evaluation's run E6 (🔕 acknowledges, `mute_reaction`); read so that
    /// a config of the image before still loads. It was: 🔕 mutes a message's repeats until it
    /// is resolved, at most 7 days (decision D3); off: for 24 hours.
    #[serde(default)]
    #[allow(dead_code)]
    pub mute_until_resolved: bool,
}

impl AlertsConfig {
    /// Whether 🔕 acknowledges (it needs the alert message).
    pub fn mutes(&self) -> bool {
        self.one_message && self.mute_reaction
    }
}

impl Default for AlertsConfig {
    fn default() -> Self {
        Self {
            cooldown_secs: default_cooldown(),
            one_message: yes(),
            mute_reaction: yes(),
            resolved_notice: yes(),
            mute_until_resolved: false,
        }
    }
}

fn yes() -> bool {
    true
}

fn default_cooldown() -> u64 {
    3600
}

#[derive(Deserialize, Clone)]
pub struct BackupJobConfig {
    /// Human-readable name for reports.
    pub name: String,
    /// Directory path on the Unraid server to search.
    pub path: String,
    /// Shell glob pattern for backup files (e.g. "*.sql.gz").
    #[serde(default = "default_glob")]
    pub pattern: String,
    /// Alert if newest backup is older than this many hours.
    #[serde(default = "default_backup_age")]
    pub max_age_hours: u64,
}

fn default_glob() -> String {
    "*.sql.gz".to_owned()
}
fn default_backup_age() -> u64 {
    25
}

#[cfg(test)]
mod tests {
    use super::*;

    /// house-infra's rendered config (build/rendered/…/health-bot.config.toml; host key, room
    /// and user IDs replaced).
    const HOUSE_INFRA: &str = include_str!("../tests/fixtures/house-infra.config.toml");
    const EXAMPLE: &str = include_str!("../config.example.toml");

    fn with_schedule(schedule: &str) -> Result<Config, toml::de::Error> {
        let start = HOUSE_INFRA.find("[schedule]").unwrap();
        let end = start + HOUSE_INFRA[start..].find("\n[thresholds]").unwrap();
        toml::from_str(&format!(
            "{}[schedule]\n{schedule}\n{}",
            &HOUSE_INFRA[..start],
            &HOUSE_INFRA[end..]
        ))
    }

    #[test]
    fn house_infra_and_example_configs_load() {
        let config: Config = toml::from_str(HOUSE_INFRA).unwrap();
        config.validate().unwrap();
        let s = &config.schedule;
        assert_eq!(s.daily_report_time, TimeOfDay::new(8, 0));
        assert_eq!(s.weekly_summary_day, Weekday::Mon);
        assert_eq!(s.timezone, Some(Zone::DEFAULT));
        assert_eq!(config.backups.len(), 1);

        let example: Config = toml::from_str(EXAMPLE).unwrap();
        example.validate().unwrap();
        assert_eq!(example.schedule.weekly_summary_day, Weekday::Sun);
    }

    #[test]
    fn schedule_defaults_and_invalid_values() {
        let s = with_schedule("daily_report_time = \"07:30\"")
            .unwrap()
            .schedule;
        assert_eq!(s.weekly_summary_day, Weekday::Sun);
        // no key: the fleet's rule decides at the start (TZ, else Berlin)
        assert_eq!(s.timezone, None);
        assert_eq!(s.poll_interval_secs, 60);
        let day = |d: &str| {
            with_schedule(&format!(
                "daily_report_time = \"08:00\"\nweekly_summary_day = {d}"
            ))
        };
        assert_eq!(day("6").unwrap().schedule.weekly_summary_day, Weekday::Sat);

        // Each of these used to be a silent fallback (never a report, or UTC).
        assert!(day("7").is_err());
        assert!(day("-1").is_err());
        assert!(with_schedule("daily_report_time = \"8 Uhr\"").is_err());
        assert!(with_schedule("daily_report_time = \"24:00\"").is_err());
        assert!(
            with_schedule("daily_report_time = \"08:00\"\ntimezone = \"Europe/Berln\"").is_err()
        );
        let zero = with_schedule("daily_report_time = \"08:00\"\npoll_interval_secs = 0").unwrap();
        assert!(zero.validate().is_err());
    }

    #[test]
    fn an_alert_lives_on_one_message_and_mutes_unless_switched_off() {
        let config: Config = toml::from_str(HOUSE_INFRA).unwrap();
        assert!(config.alerts.one_message);
        assert!(config.alerts.mutes());
        let example: Config = toml::from_str(EXAMPLE).unwrap();
        assert!(example.alerts.one_message && example.alerts.mutes());
        let with = |alerts: &str| -> AlertsConfig {
            let config: Config = toml::from_str(
                &HOUSE_INFRA.replace("[alerts]\n", &format!("[alerts]\n{alerts}\n")),
            )
            .unwrap();
            config.alerts
        };
        let off = with("one_message = false");
        assert!(!off.one_message && !off.mutes());
        let no_mute = with("mute_reaction = false");
        assert!(no_mute.one_message && !no_mute.mutes());
        // the key of the image before still loads (it has no effect)
        assert!(with("mute_until_resolved = true").mutes());
        assert!(with("").resolved_notice && !with("resolved_notice = false").resolved_notice);
        assert_eq!(with("").cooldown_secs, 86400);
    }

    #[test]
    fn the_stacks_switched_off_on_purpose_are_named_by_house_infra() {
        let config: Config = toml::from_str(HOUSE_INFRA).unwrap();
        assert_eq!(config.docker.disabled_stacks, ["office"]);
        let example: Config = toml::from_str(EXAMPLE).unwrap();
        assert!(example.docker.disabled_stacks.is_empty());
    }

    #[test]
    fn the_grafana_address_is_optional_and_an_http_address() {
        let config: Config = toml::from_str(HOUSE_INFRA).unwrap();
        assert_eq!(
            config.links.grafana_url.as_deref(),
            Some("https://grafana.example.org")
        );
        let example: Config = toml::from_str(EXAMPLE).unwrap();
        assert_eq!(example.links.grafana_url, None);
        let with = |url: &str| -> Config {
            toml::from_str(&format!("{EXAMPLE}\n[links]\ngrafana_url = {url:?}\n")).unwrap()
        };
        assert!(with("https://grafana.example.org/").validate().is_ok());
        assert!(with("grafana.example.org").validate().is_err());
        assert!(with("javascript:alert(1)").validate().is_err());
        assert!(with("https://grafana.example.org/ x").validate().is_err());
    }

    // These values end up in a remote shell command, so the allow-lists
    // must reject anything with shell meaning.
    #[test]
    fn backup_paths_reject_shell_metacharacters() {
        assert!(is_safe_backup_path("/mnt/user/backup/mariadb"));
        assert!(!is_safe_backup_path("relative/path"));
        assert!(!is_safe_backup_path("/mnt/user/a b"));
        assert!(!is_safe_backup_path("/mnt/$(reboot)"));
        assert!(!is_safe_backup_path("/mnt;rm -rf /"));
        assert!(!is_safe_backup_path(""));
    }

    #[test]
    fn backup_patterns_allow_globs_only() {
        assert!(is_safe_backup_pattern("backup-*.tar.[gx]z"));
        assert!(is_safe_backup_pattern("last_backup_info"));
        assert!(!is_safe_backup_pattern("*.gz; reboot"));
        assert!(!is_safe_backup_pattern("a/b"));
        assert!(!is_safe_backup_pattern(""));
    }
}
