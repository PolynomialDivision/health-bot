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
    /// Alerts for one resident go to them as a private message (none: they are dropped).
    #[serde(default)]
    pub residents: Option<ResidentsConfig>,
    /// Alerts for the whole house go to the house room (none: they go to the admins as any
    /// other alert).
    #[serde(default)]
    pub house: Option<HouseConfig>,
}

/// `[house]`: Prometheus alerts with `audience="house"` go to the house room, one message per
/// incident, acknowledged with ✋ by anyone in it (src/house.rs). Needs `[prometheus]`.
#[derive(Deserialize, Clone, Debug)]
#[serde(deny_unknown_fields)]
pub struct HouseConfig {
    /// The house room (its room ID).
    pub room_id: String,
    /// How often Prometheus' alerts are read for the house (seconds).
    #[serde(default = "default_house_poll")]
    pub poll_secs: u64,
    /// A warning reminds in its thread this often while nobody acknowledged it.
    #[serde(default = "default_warning_reminder")]
    pub warning_reminder_minutes: u64,
    /// A ✋ on a warning holds this long.
    #[serde(default = "default_warning_ack")]
    pub warning_ack_minutes: u64,
    /// A critical incident reminds (with @room) this often while nobody acknowledged it.
    #[serde(default = "default_critical_reminder")]
    pub critical_reminder_minutes: u64,
    /// A ✋ on a critical incident holds this long.
    #[serde(default = "default_critical_ack")]
    pub critical_ack_minutes: u64,
    /// At most this many new warning incidents in an hour; the rest wait (critical ones never).
    #[serde(default = "default_max_new_warnings")]
    pub max_new_warnings_per_hour: u32,
    /// The environment variable with the dead-man switch's check URL (never in the file, never
    /// logged). None, or an empty variable: no ping.
    #[serde(default)]
    pub deadman_url_env: Option<String>,
    /// While one of these alerts (by `alertname`) fires, the dead-man switch gets no ping.
    #[serde(default)]
    pub deadman_block_alerts: Vec<String>,
}

fn default_house_poll() -> u64 {
    30
}
fn default_warning_reminder() -> u64 {
    12 * 60
}
fn default_warning_ack() -> u64 {
    12 * 60
}
fn default_critical_reminder() -> u64 {
    60
}
fn default_critical_ack() -> u64 {
    2 * 60
}
fn default_max_new_warnings() -> u32 {
    3
}

impl HouseConfig {
    /// How often an incident of this severity reminds while nobody acknowledged it.
    pub fn reminder(&self, critical: bool) -> chrono::Duration {
        let minutes = match critical {
            true => self.critical_reminder_minutes,
            false => self.warning_reminder_minutes,
        };
        chrono::Duration::minutes(minutes as i64)
    }

    /// How long a ✋ on an incident of this severity holds.
    pub fn acknowledged_for(&self, critical: bool) -> chrono::Duration {
        let minutes = match critical {
            true => self.critical_ack_minutes,
            false => self.warning_ack_minutes,
        };
        chrono::Duration::minutes(minutes as i64)
    }

    fn validate(&self) -> Result<()> {
        mxbot_common::rooms::parse_room_id("[house] room_id", &self.room_id)?;
        if !(5..=600).contains(&self.poll_secs) {
            anyhow::bail!("[house] poll_secs must be between 5 and 600");
        }
        let minutes = [
            self.warning_reminder_minutes,
            self.warning_ack_minutes,
            self.critical_reminder_minutes,
            self.critical_ack_minutes,
        ];
        // at most a year: chrono's durations stay far from their limits
        if minutes.iter().any(|m| !(1..=525_600).contains(m)) {
            anyhow::bail!("[house] the *_minutes must be between 1 and 525600");
        }
        if self.max_new_warnings_per_hour == 0 {
            anyhow::bail!("[house] max_new_warnings_per_hour must be at least 1");
        }
        if let Some(name) = &self.deadman_url_env {
            let valid = !name.is_empty()
                && name
                    .chars()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_');
            if !valid {
                anyhow::bail!(
                    "[house] deadman_url_env must name an environment variable (A-Z, 0-9, _), not {name:?}"
                );
            }
        }
        if self
            .deadman_block_alerts
            .iter()
            .any(|a| a.trim().is_empty())
        {
            anyhow::bail!("[house] deadman_block_alerts must not have an empty name");
        }
        Ok(())
    }
}

/// `[residents]`: Prometheus alerts with `audience="resident"` and `person` go to that person
/// in a private chat (src/residents.rs), found in the house directory.
#[derive(Deserialize, Clone, Debug)]
#[serde(deny_unknown_fields)]
pub struct ResidentsConfig {
    /// The house directory's base URL (`GET <url>/v1/snapshot`).
    pub directory_url: String,
    /// Environment variable with the bot's bearer token for it.
    #[serde(default = "default_directory_token_env")]
    pub directory_token_env: String,
    /// How long a read of the directory is used before it is read again.
    #[serde(default = "default_directory_refresh")]
    pub directory_refresh_minutes: u64,
    /// The oldest snapshot (its `generated_at`) a notice is sent from.
    #[serde(default = "default_directory_stale_after")]
    pub directory_stale_after_minutes: u64,
    /// At most one message per person and alert name in this many days; an alert that still
    /// fires after them gets a reminder.
    #[serde(default = "default_reminder_days")]
    pub reminder_days: u32,
    /// At most this many messages to residents, all together, in an hour; the rest wait.
    #[serde(default = "default_max_new_per_hour")]
    pub max_new_per_hour: u32,
    /// `[residents.links]`: the link of a notice whose alert brings none (`link`), by the
    /// alert's `group` annotation. Plain http(s) addresses.
    #[serde(default)]
    pub links: std::collections::BTreeMap<String, String>,
}

fn default_directory_token_env() -> String {
    "DIRECTORY_TOKEN".to_owned()
}
fn default_directory_refresh() -> u64 {
    15
}
fn default_directory_stale_after() -> u64 {
    60
}
fn default_reminder_days() -> u32 {
    14
}
fn default_max_new_per_hour() -> u32 {
    3
}

impl ResidentsConfig {
    /// The directory reader's settings, as the fleet's client takes them.
    pub fn reader(&self) -> mxbot_common::directory::DirectoryConfig {
        mxbot_common::directory::DirectoryConfig {
            url: self.directory_url.clone(),
            token_env: self.directory_token_env.clone(),
            refresh_minutes: self.directory_refresh_minutes,
            stale_after_minutes: self.directory_stale_after_minutes,
        }
    }

    pub fn reminder(&self) -> chrono::Duration {
        chrono::Duration::days(i64::from(self.reminder_days))
    }

    /// The configured link for an alert of `group` (`[residents.links]`).
    pub fn link_for(&self, group: Option<&str>) -> Option<&str> {
        self.links.get(group?).map(String::as_str)
    }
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
        if let Some(residents) = &self.residents {
            let url = &residents.directory_url;
            let scheme = url.starts_with("https://") || url.starts_with("http://");
            if !scheme || url.chars().any(|c| c.is_whitespace() || c.is_control()) {
                anyhow::bail!(
                    "[residents] directory_url must be an http(s):// address, not {url:?}"
                );
            }
            if residents.reminder_days == 0 || residents.max_new_per_hour == 0 {
                anyhow::bail!("[residents] reminder_days and max_new_per_hour must be at least 1");
            }
            for (group, url) in &residents.links {
                if !crate::prometheus::is_plain_link(url) {
                    anyhow::bail!(
                        "[residents.links] {group} must be a plain http(s):// address, not {url:?}"
                    );
                }
            }
        }
        if let Some(house) = &self.house {
            if self.prometheus.is_none() {
                anyhow::bail!("[house] needs [prometheus]: the house alerts are read from it");
            }
            house.validate()?;
            // the house room takes no commands: the admins' rooms must stay apart from it
            if [
                self.rooms.room_id.as_str(),
                self.rooms.effective_alert_room(),
            ]
            .contains(&house.room_id.as_str())
            {
                anyhow::bail!("[house] room_id must not be [rooms] room_id or alert_room_id");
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

    #[test]
    fn the_residents_section_is_optional_and_takes_its_token_from_the_environment() {
        let example: Config = toml::from_str(EXAMPLE).unwrap();
        assert!(example.residents.is_none());
        let on = EXAMPLE
            .replace("# [residents]", "[residents]")
            .replace("# directory_url ", "directory_url ");
        let config: Config = toml::from_str(&on).unwrap();
        config.validate().unwrap();
        let residents = config.residents.unwrap();
        assert_eq!(residents.directory_url, "http://directory.example:8080");
        assert_eq!(residents.directory_token_env, "DIRECTORY_TOKEN");
        assert_eq!(
            (residents.reminder_days, residents.max_new_per_hour),
            (14, 3)
        );
        let reader = residents.reader();
        assert_eq!(
            (reader.refresh_minutes, reader.stale_after_minutes),
            (15, 60)
        );
        let with = |more: &str| {
            toml::from_str::<Config>(
                &on.replace("[residents]\n", &format!("[residents]\n{more}\n")),
            )
        };
        // a token in the file is refused, not ignored
        assert!(with("directory_token = \"secret\"").is_err());
        assert!(with("max_new_per_hour = 0").unwrap().validate().is_err());
        assert!(with("reminder_days = 0").unwrap().validate().is_err());
    }

    #[test]
    fn the_house_section_is_optional_needs_prometheus_and_has_its_defaults() {
        let example: Config = toml::from_str(EXAMPLE).unwrap();
        assert!(example.house.is_none());
        let on = |more: &str| -> Result<Config, toml::de::Error> {
            toml::from_str(&format!(
                "{EXAMPLE}\n[prometheus]\nurl = \"http://prometheus:9090\"\n\n[house]\nroom_id = \"!house:example.org\"\n{more}\n"
            ))
        };
        let config = on("").unwrap();
        config.validate().unwrap();
        let house = config.house.unwrap();
        assert_eq!(house.poll_secs, 30);
        assert_eq!(house.reminder(false), chrono::Duration::hours(12));
        assert_eq!(house.acknowledged_for(false), chrono::Duration::hours(12));
        assert_eq!(house.reminder(true), chrono::Duration::hours(1));
        assert_eq!(house.acknowledged_for(true), chrono::Duration::hours(2));
        assert_eq!(house.max_new_warnings_per_hour, 3);
        assert_eq!(house.deadman_url_env, None);
        assert!(house.deadman_block_alerts.is_empty());
        // the example's commented keys are the keys
        let documented = EXAMPLE
            .lines()
            .skip_while(|l| *l != "# [house]")
            .skip(1)
            .take_while(|l| l.starts_with("# ") && l.contains(" = "))
            .map(|l| l.trim_start_matches("# ").to_owned())
            .collect::<Vec<_>>()
            .join("\n");
        let all: Config = toml::from_str(&format!(
            "{EXAMPLE}\n[prometheus]\nurl = \"http://p:9090\"\n\n[house]\n{documented}\n"
        ))
        .unwrap();
        all.validate().unwrap();
        assert_eq!(
            all.house.unwrap().deadman_url_env.as_deref(),
            Some("HOUSE_DEADMAN_URL")
        );
        // a URL in the file is refused, not ignored; so is a typo
        assert!(on("deadman_url = \"https://hc-ping.example/x\"").is_err());
        assert!(on("critical_reminder_minute = 5").is_err());
        for bad in [
            "poll_secs = 0",
            "critical_ack_minutes = 0",
            "max_new_warnings_per_hour = 0",
            "deadman_url_env = \"https://hc-ping.example/x\"",
            "deadman_block_alerts = [\"\"]",
        ] {
            assert!(on(bad).unwrap().validate().is_err(), "{bad}");
        }
        let bad_room = toml::from_str::<Config>(&format!(
            "{EXAMPLE}\n[prometheus]\nurl = \"http://p:9090\"\n\n[house]\nroom_id = \"house\"\n"
        ))
        .unwrap();
        assert!(bad_room.validate().is_err());
        let admin_room = toml::from_str::<Config>(&format!(
            "{EXAMPLE}\n[prometheus]\nurl = \"http://p:9090\"\n\n[house]\nroom_id = \"!your-health-room:your-server.com\"\n"
        ))
        .unwrap();
        assert!(admin_room.validate().is_err());
        let without_prometheus: Config = toml::from_str(&format!(
            "{EXAMPLE}\n[house]\nroom_id = \"!house:example.org\"\n"
        ))
        .unwrap();
        assert!(without_prometheus.validate().is_err());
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
