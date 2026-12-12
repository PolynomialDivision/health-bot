//! Firing Prometheus alerts as health issues. The house monitoring's alert rules (backups,
//! Nextcloud, the sites behind Caddy, certificates) reached no one: Prometheus has no
//! Alertmanager, and health-bot is the path to a person (house-infra ANSIBLE_REVIEW AR-03).
//! One plain HTTP GET of /api/v1/alerts on the house network, every poll; the alerts go through
//! the same deduplication and cooldown as the bot's own issues.

use std::time::Duration;

use anyhow::{bail, Context, Result};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use chrono::{DateTime, Utc};

use crate::{
    providers::unraid::types::{HealthIssue, IssueLevel},
    state::{Detail, Link},
};

/// A firing alert: the issue the state is keyed by (its code is the alert's identity) and the
/// annotations it is shown with.
#[derive(Debug, Clone)]
pub struct Alert {
    pub issue: HealthIssue,
    pub detail: Detail,
    /// `blinds`: the group prefixes whose alerts cannot be seen while this one fires.
    pub blinds: Vec<String>,
    /// Its value when it was evaluated.
    pub value: Option<f64>,
    /// Set for an alert that belongs to one resident: it goes to them, never into the room.
    pub resident: Option<Resident>,
    /// Set for an alert for the whole house (`audience="house"`): with `[house]` it goes to the
    /// house room (src/house.rs), never into the alert room.
    pub house: Option<House>,
}

/// What an alert with the label `audience="house"` says to the house (src/house.rs). Its kind,
/// subject, parent, `settle` and `activeAt` are in its [`Detail`].
#[derive(Debug, Clone, PartialEq)]
pub struct House {
    /// Its other labels but the severity, as in its code: a later stage of the same incident has
    /// the same.
    pub target: String,
    /// `severity="critical"` (anything else is a warning).
    pub critical: bool,
    /// `resident_en`: house messages are English only. Without it `resident_de`, else the
    /// summary.
    pub text: String,
    /// `link`: an http(s) address shown after the text.
    pub link: Option<String>,
}

impl House {
    /// The code of the alert of this incident's first stage, if this one names its `parent`.
    pub fn parent_code(&self, parent: &str) -> String {
        format!("prometheus:{parent}:{}", self.target)
    }
}

/// What an alert with the labels `audience="resident"` and `person` says to that person.
#[derive(Debug, Clone, PartialEq)]
pub struct Resident {
    /// The person's id in the house directory (`person`).
    pub person: String,
    /// The rule's name: a person gets one message per name in `[residents] reminder_days`.
    pub name: String,
    /// `resident_de` and `resident_en`, German first; without both, the summary.
    pub text: String,
    /// `link`: an http(s) address shown after the text.
    pub link: Option<String>,
}

/// The firing alerts of the Prometheus at `url` (http://host:port, no TLS: the house network),
/// their links made with `grafana_url`.
pub async fn firing(url: &str, timeout: Duration, grafana_url: Option<&str>) -> Result<Vec<Alert>> {
    let body = tokio::time::timeout(timeout, get(url, "/api/v1/alerts"))
        .await
        .context("Prometheus did not answer in time")??;
    let json: Value = serde_json::from_str(&body).context("Prometheus answered no JSON")?;
    if json["status"] != "success" {
        bail!("Prometheus answered status {}", json["status"]);
    }
    Ok(alerts_from(&json, grafana_url))
}

/// The always-firing rule that shows Prometheus evaluates its rules (house-infra
/// `monitoring.rules.yml`): never shown, its absence is news.
pub const WATCHDOG: &str = "Watchdog";
/// How old the Watchdog's evaluation may be (its value, when the rule is `vector(time())`).
pub const WATCHDOG_STALE_SECS: i64 = 300;

/// What the Watchdog said in one read.
#[derive(Debug, Clone, PartialEq)]
pub enum Watchdog {
    /// Present, and evaluated recently (or its value is no time: `vector(1)`).
    Fresh,
    /// Present, but its value (the evaluation's time) is this old.
    Stale(i64),
    Missing,
}

/// How long after Prometheus (re)started its alerts are not trusted to have ended: an alert with
/// a `for:` waits as pending again for up to 10 minutes (`--rules.alert.for-grace-period`).
pub const RESTART_HOLD_SECS: i64 = 15 * 60;

/// The Watchdog taken out of `alerts`, what it says at `now`, and since when it fires (when
/// Prometheus started evaluating: a rule without `for:` starts anew with Prometheus).
pub fn take_watchdog(
    alerts: &mut Vec<Alert>,
    now: DateTime<Utc>,
) -> (Watchdog, Option<DateTime<Utc>>) {
    let prefix = format!("prometheus:{WATCHDOG}:");
    let Some(at) = alerts
        .iter()
        .position(|a| a.issue.code.starts_with(&prefix))
    else {
        return (Watchdog::Missing, None);
    };
    let watchdog = alerts.remove(at);
    (state_of(&watchdog, now), watchdog.detail.since)
}

fn state_of(watchdog: &Alert, now: DateTime<Utc>) -> Watchdog {
    // a value that is a time (after 2001) is when the rule was evaluated
    match watchdog.value {
        Some(value) if value > 1e9 => {
            let age = now.timestamp() - value as i64;
            match age > WATCHDOG_STALE_SECS {
                true => Watchdog::Stale(age),
                false => Watchdog::Fresh,
            }
        }
        _ => Watchdog::Fresh,
    }
}

/// The issue when Prometheus answers but evaluates no rules: its Watchdog is missing (or old)
/// for longer than [`WATCHDOG_STALE_SECS`] after it was last seen.
pub fn not_evaluating(last_seen: DateTime<Utc>, now: DateTime<Utc>) -> HealthIssue {
    let minutes = (now - last_seen).num_minutes().max(0);
    HealthIssue {
        level: IssueLevel::Warning,
        code: "prometheus_not_evaluating".to_owned(),
        message: format!(
            "Prometheus answers but evaluates no rules: its Watchdog alert has been missing or old for {minutes} minutes. Its alerts are held as they were (none is shown as resolved) until it is back."
        ),
        deduction: 0,
        value: None,
    }
}

/// The issue when Prometheus cannot be asked: the monitoring itself is down or unreachable.
pub fn unreachable(error: &anyhow::Error) -> HealthIssue {
    HealthIssue {
        level: IssueLevel::Warning,
        code: "prometheus_unreachable".to_owned(),
        message: format!("Prometheus not reachable, its alerts are not seen: {error:#}"),
        deduction: 0,
        value: None,
    }
}

/// One issue per firing alert (pending ones wait for their `for:`). The code is stable per
/// alert and target, so the cooldown applies per alert; severity critical is critical, info
/// is info (never a message of its own), anything else a warning. The message is the rule's
/// summary, with its description.
#[cfg(test)]
pub fn issues_from_alerts(json: &Value) -> Vec<HealthIssue> {
    alerts_from(json, None)
        .into_iter()
        .map(|alert| alert.issue)
        .collect()
}

/// [`issues_from_alerts`] with each alert's annotations (plan 5.2), sorted by code.
pub fn alerts_from(json: &Value, grafana_url: Option<&str>) -> Vec<Alert> {
    let empty = Vec::new();
    let alerts = json["data"]["alerts"].as_array().unwrap_or(&empty);
    let mut out: Vec<Alert> = alerts
        .iter()
        .filter(|a| a["state"] == "firing")
        .map(|a| {
            let labels = &a["labels"];
            let name = labels["alertname"].as_str().unwrap_or("alert");
            // Every label but the severity: two alerts of one rule (the DHCP pools of two
            // networks) are two issues, each with its own cooldown.
            let mut keys: Vec<(&String, &Value)> = labels
                .as_object()
                .map(|m| m.iter().filter(|(k, _)| k.as_str() != "severity").collect())
                .unwrap_or_default();
            keys.sort_by(|a, b| a.0.cmp(b.0));
            let target = keys
                .iter()
                .filter(|(k, _)| k.as_str() != "alertname")
                .map(|(k, v)| format!("{k}={}", v.as_str().unwrap_or("")))
                .collect::<Vec<_>>()
                .join(",");
            let annotations = &a["annotations"];
            let summary = annotations["summary"].as_str().unwrap_or(name);
            let description = annotations["description"].as_str().unwrap_or("");
            let level = match labels["severity"].as_str() {
                Some("critical") => IssueLevel::Critical,
                Some("info") => IssueLevel::Info,
                _ => IssueLevel::Warning,
            };
            let issue = HealthIssue {
                level,
                code: format!("prometheus:{name}:{target}"),
                message: if description.is_empty() {
                    summary.to_owned()
                } else {
                    format!("{summary}: {description}")
                },
                deduction: 0,
                value: None,
            };
            let text = |key: &str| {
                annotations[key]
                    .as_str()
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .map(str::to_owned)
            };
            let since = a["activeAt"]
                .as_str()
                .and_then(|at| DateTime::parse_from_rfc3339(at).ok())
                .map(|at| at.with_timezone(&Utc));
            let link = match (grafana_url, text("dashboard")) {
                (Some(base), Some(path)) => {
                    dashboard_link(base, &path, text("dashboard_title").as_deref(), since)
                }
                _ => None,
            };
            let detail = Detail {
                subject: text("subject"),
                summary: summary.to_owned(),
                description: description.to_owned(),
                since,
                cause: text("suspected_cause"),
                action: text("action"),
                link,
                group: text("group"),
                parent: text("parent"),
                event: text("kind").as_deref() == Some("event"),
                kind: text("kind"),
                settle_secs: text("settle").and_then(|s| duration_secs(&s)),
            };
            let blinds = text("blinds")
                .map(|b| b.split_whitespace().map(str::to_owned).collect())
                .unwrap_or_default();
            let value = a["value"].as_str().and_then(|v| v.parse::<f64>().ok());
            let person = labels["person"].as_str().map(str::trim).unwrap_or("");
            let texts: Vec<String> = ["resident_de", "resident_en"]
                .into_iter()
                .filter_map(text)
                .collect();
            let resident_text = match texts.is_empty() {
                true => summary.to_owned(),
                false => texts.join("\n\n"),
            };
            let resident =
                (labels["audience"] == "resident" && !person.is_empty()).then(|| Resident {
                    person: person.to_owned(),
                    name: name.to_owned(),
                    text: resident_text.clone(),
                    link: text("link").filter(|url| is_plain_link(url)),
                });
            let house = (labels["audience"] == "house").then(|| House {
                target: target.clone(),
                critical: issue.level == IssueLevel::Critical,
                text: text("resident_en")
                    .or_else(|| text("resident_de"))
                    .unwrap_or_else(|| summary.to_owned()),
                link: text("link").filter(|url| is_plain_link(url)),
            });
            Alert {
                issue,
                detail,
                blinds,
                value,
                resident,
                house,
            }
        })
        .collect();
    out.sort_by(|a, b| a.issue.code.cmp(&b.issue.code));
    out.dedup_by(|a, b| a.issue.code == b.issue.code);
    out
}

/// The link to a Grafana dashboard: `base` (`[links] grafana_url`) and `path`, only a path into
/// a dashboard (`/d/…`, nothing that would leave `base`), with a time range from an hour before
/// `since` to now. Labelled `title`, else "Grafana".
pub fn dashboard_link(
    base: &str,
    path: &str,
    title: Option<&str>,
    since: Option<DateTime<Utc>>,
) -> Option<Link> {
    let safe = path.starts_with("/d/")
        && !path.contains("//")
        && !path.contains("..")
        && !path.chars().any(|c| {
            c.is_whitespace()
                || c.is_control()
                || matches!(c, '<' | '>' | '"' | '\\' | '(' | ')' | '[' | ']')
        });
    if !safe {
        return None;
    }
    let mut url = format!("{}{path}", base.trim_end_matches('/'));
    if let Some(since) = since {
        let from = (since - chrono::Duration::hours(1)).timestamp_millis();
        url.push(if path.contains('?') { '&' } else { '?' });
        url.push_str(&format!("from={from}&to=now"));
    }
    let title = title
        .map(|t| t.replace(['[', ']'], ""))
        .filter(|t| !t.trim().is_empty())
        .unwrap_or_else(|| "Grafana".to_owned());
    Some(Link { title, url })
}

/// Whether `url` is an http(s) address that can stand in a message as a link: nothing that
/// would end the link or leave it (a space, a bracket, a quote).
pub(crate) fn is_plain_link(url: &str) -> bool {
    (url.starts_with("https://") || url.starts_with("http://"))
        && !url.chars().any(|c| {
            c.is_whitespace()
                || c.is_control()
                || matches!(c, '<' | '>' | '"' | '\\' | '(' | ')' | '[' | ']')
        })
}

/// Seconds of a Prometheus duration (`30m`, `1h30m`, `90s`, `2d`); `None` if it is none.
pub fn duration_secs(text: &str) -> Option<i64> {
    let mut total = 0i64;
    let mut number = String::new();
    let mut any = false;
    for c in text.trim().chars() {
        if c.is_ascii_digit() {
            number.push(c);
            continue;
        }
        let unit = match c {
            's' => 1,
            'm' => 60,
            'h' => 3600,
            'd' => 86400,
            'w' => 7 * 86400,
            _ => return None,
        };
        total += number.parse::<i64>().ok()? * unit;
        number.clear();
        any = true;
    }
    (any && number.is_empty()).then_some(total)
}

/// A plain HTTP/1.0 GET (the answer then comes without chunked encoding) of `path` at `url`.
async fn get(url: &str, path: &str) -> Result<String> {
    let rest = url
        .strip_prefix("http://")
        .context("prometheus.url must start with http://")?;
    // host[:port][/path]: the path is the API's, a configured one is ignored; [v6]:port too
    let host_port = rest.split('/').next().unwrap_or("");
    let (host, port) = if let Some(v6) = host_port.strip_prefix('[') {
        let (h, after) = v6
            .split_once(']')
            .context("bad IPv6 address in prometheus.url")?;
        let port = after
            .strip_prefix(':')
            .map(str::parse::<u16>)
            .transpose()
            .context("bad port in prometheus.url")?;
        (h, port.unwrap_or(80))
    } else {
        match host_port.rsplit_once(':') {
            Some((h, p)) => (h, p.parse::<u16>().context("bad port in prometheus.url")?),
            None => (host_port, 80),
        }
    };
    let mut stream = TcpStream::connect((host, port))
        .await
        .with_context(|| format!("connect to {host}:{port}"))?;
    let request =
        format!("GET {path} HTTP/1.0\r\nHost: {host}\r\nAccept: application/json\r\n\r\n");
    stream.write_all(request.as_bytes()).await?;
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await?;
    let text = String::from_utf8_lossy(&raw);
    let (head, body) = text
        .split_once("\r\n\r\n")
        .context("Prometheus answered no HTTP response")?;
    let status = head.split_whitespace().nth(1).unwrap_or("");
    if status != "200" {
        bail!("Prometheus answered HTTP {status}");
    }
    Ok(body.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn firing_alerts_become_issues_pending_ones_wait() {
        let json: Value = serde_json::from_str(
            r#"{"status": "success", "data": {"alerts": [
                {"state": "firing", "labels": {"alertname": "ServiceDown", "severity": "critical",
                 "service": "authentik", "instance": "https://login.example.org/"},
                 "annotations": {"summary": "authentik antwortet nicht", "description": "seit 5 Minuten"}},
                {"state": "pending", "labels": {"alertname": "BackupStale", "severity": "critical"},
                 "annotations": {"summary": "x"}},
                {"state": "firing", "labels": {"alertname": "CertificateExpiringSoon", "severity": "warning",
                 "instance": "https://wiki.example.org/"}, "annotations": {"summary": "Zertifikat"}}
            ]}}"#,
        )
        .unwrap();
        let issues = issues_from_alerts(&json);
        assert_eq!(issues.len(), 2);
        assert_eq!(
            issues[0].code,
            "prometheus:CertificateExpiringSoon:instance=https://wiki.example.org/"
        );
        assert_eq!(issues[0].level, IssueLevel::Warning);
        assert_eq!(issues[0].message, "Zertifikat");
        assert_eq!(
            issues[1].code,
            "prometheus:ServiceDown:instance=https://login.example.org/,service=authentik"
        );
        assert_eq!(issues[1].level, IssueLevel::Critical);
        assert_eq!(
            issues[1].message,
            "authentik antwortet nicht: seit 5 Minuten"
        );
    }

    /// What the bot's state is keyed by: an alert's code, its level and its message, pinned on a
    /// fixture before the bot read anything but `summary` and `description`. Annotations
    /// (`subject`, `group`, `dashboard`, …), `activeAt` and `value` must never change a code:
    /// a changed code is a new alert, and the old one "resolves".
    #[test]
    fn the_identity_of_an_alert_stays_byte_for_byte() {
        let json: Value =
            serde_json::from_str(include_str!("../tests/fixtures/prometheus-alerts.json")).unwrap();
        let got: Vec<(String, IssueLevel, String)> = issues_from_alerts(&json)
            .into_iter()
            .map(|issue| (issue.code, issue.level, issue.message))
            .collect();
        let want = [
            (
                "prometheus:ApDown:site_name=default",
                IssueLevel::Critical,
                "1 access point is down: UniFi has counted 1 disconnected access point(s) for 5 minutes on default; see Devices in UniFi.",
            ),
            (
                "prometheus:ApUplinkDowngraded:ap_mac=00:00:5e:00:53:01,ap_name=ap-example",
                IssueLevel::Warning,
                "uplink at 100 Mbit/s instead of 1 Gbit/s: Every client of this access point shares that link. Connected to sw-example port 7.",
            ),
            ("prometheus:NoSummary:zone=", IssueLevel::Warning, "NoSummary"),
            (
                "prometheus:ServiceDown:instance=https://wiki.example.org/,service=wiki",
                IssueLevel::Critical,
                "wiki does not answer: for 5 minutes",
            ),
            (
                "prometheus:SwitchPortInErrors:ifAlias=uplink *ap* [7],ifDescr=,ifIndex=7,ifName=GigabitEthernet1/0/7,instance=192.0.2.10,job=switches_snmp,switch=sw-example",
                IssueLevel::Warning,
                "sw-example port GigabitEthernet1/0/7 receives damaged frames: Port GigabitEthernet1/0/7 of sw-example received 120 damaged frames in the last hour.",
            ),
            (
                "prometheus:SwitchRestarted:instance=192.0.2.10,job=switches_snmp,switch=sw-example",
                IssueLevel::Warning,
                "sw-example has restarted: sw-example has been up for 3m only.",
            ),
            (
                "prometheus:Watchdog:",
                // severity info (plan 5.2): its level, not its code, changed with the annotations
                IssueLevel::Info,
                "Prometheus evaluates its rules",
            ),
        ];
        let want: Vec<(String, IssueLevel, String)> = want
            .into_iter()
            .map(|(code, level, message)| (code.to_owned(), level, message.to_owned()))
            .collect();
        assert_eq!(got, want);
    }

    #[test]
    fn a_dashboard_is_linked_only_as_a_path_into_grafana() {
        let since = Some("2026-12-01T13:32:10Z".parse().unwrap());
        let link = |path: &str| dashboard_link("https://grafana.example.org/", path, None, since);
        assert_eq!(
            link("/d/house-router/router").unwrap().url,
            "https://grafana.example.org/d/house-router/router?from=1796128330000&to=now"
        );
        assert_eq!(
            dashboard_link(
                "https://g.example.org",
                "/d/x/y?var-a=b",
                Some("[A] title"),
                None
            ),
            Some(Link {
                title: "A title".to_owned(),
                url: "https://g.example.org/d/x/y?var-a=b".to_owned()
            })
        );
        for refused in [
            "https://evil.example.org/d/x",
            "d/x",
            "//evil.example.org/d/x",
            "/d//evil",
            "/d/../login",
            "/d/x y",
            "/d/x\"",
            "/d/x)",
            "/login",
        ] {
            assert_eq!(link(refused), None, "{refused}");
        }
    }

    #[test]
    fn settle_durations_are_read_as_prometheus_writes_them() {
        assert_eq!(duration_secs("30m"), Some(1800));
        assert_eq!(duration_secs("1h30m"), Some(5400));
        assert_eq!(duration_secs("90s"), Some(90));
        assert_eq!(duration_secs("2d"), Some(172800));
        for bad in ["", "30", "m", "soon", "500ms", "-5m"] {
            assert_eq!(duration_secs(bad), None, "{bad}");
        }
    }

    /// An alert is a resident's with both labels; its text is German, then English, else the
    /// summary; its link only a plain http(s) address.
    #[test]
    fn an_alert_for_a_resident_is_told_by_its_labels() {
        let json: Value = serde_json::from_str(
            r#"{"status": "success", "data": {"alerts": [
                {"state": "firing", "labels": {"alertname": "A", "audience": "resident", "person": "p1"},
                 "annotations": {"summary": "s", "resident_de": "Hallo.", "resident_en": "Hello.",
                                 "link": "https://help.example.org/backup"}},
                {"state": "firing", "labels": {"alertname": "B", "audience": "resident", "person": "p1"},
                 "annotations": {"summary": "only this", "link": "javascript:alert(1)"}},
                {"state": "firing", "labels": {"alertname": "C", "audience": "resident"},
                 "annotations": {"summary": "nobody named"}},
                {"state": "firing", "labels": {"alertname": "D", "person": "p1"},
                 "annotations": {"summary": "for the admins"}}
            ]}}"#,
        )
        .unwrap();
        let residents: Vec<Option<Resident>> = alerts_from(&json, None)
            .into_iter()
            .map(|alert| alert.resident)
            .collect();
        let resident = |name: &str, text: &str, link: Option<&str>| {
            Some(Resident {
                person: "p1".to_owned(),
                name: name.to_owned(),
                text: text.to_owned(),
                link: link.map(str::to_owned),
            })
        };
        assert_eq!(
            residents,
            [
                resident(
                    "A",
                    "Hallo.\n\nHello.",
                    Some("https://help.example.org/backup")
                ),
                resident("B", "only this", None),
                None,
                None,
            ]
        );
    }

    #[test]
    fn two_alerts_of_one_rule_stay_two() {
        let json: Value = serde_json::from_str(
            r#"{"status": "success", "data": {"alerts": [
                {"state": "firing", "labels": {"alertname": "PoolLow", "network": "lan"}, "annotations": {"summary": "lan"}},
                {"state": "firing", "labels": {"alertname": "PoolLow", "network": "guest"}, "annotations": {"summary": "guest"}}
            ]}}"#,
        )
        .unwrap();
        assert_eq!(issues_from_alerts(&json).len(), 2);
    }

    #[tokio::test]
    async fn a_local_prometheus_answer_is_read() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let _ = s.read(&mut buf).await.unwrap();
            let body = r#"{"status":"success","data":{"alerts":[{"state":"firing","labels":{"alertname":"TargetDown","job":"loki"},"annotations":{"summary":"loki"}}]}}"#;
            let answer = format!("HTTP/1.0 200 OK\r\nContent-Type: application/json\r\n\r\n{body}");
            s.write_all(answer.as_bytes()).await.unwrap();
        });
        let alerts = firing(
            &format!("http://127.0.0.1:{port}"),
            Duration::from_secs(5),
            None,
        )
        .await
        .unwrap();
        assert_eq!(alerts.len(), 1);
        assert_eq!(alerts[0].issue.code, "prometheus:TargetDown:job=loki");
    }
}
