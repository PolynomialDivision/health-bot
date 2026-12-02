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

use crate::providers::unraid::types::{HealthIssue, IssueLevel};

/// The firing alerts of the Prometheus at `url` (http://host:port, no TLS: the house network).
pub async fn firing(url: &str, timeout: Duration) -> Result<Vec<HealthIssue>> {
    let body = tokio::time::timeout(timeout, get(url, "/api/v1/alerts"))
        .await
        .context("Prometheus did not answer in time")??;
    let json: Value = serde_json::from_str(&body).context("Prometheus answered no JSON")?;
    if json["status"] != "success" {
        bail!("Prometheus answered status {}", json["status"]);
    }
    Ok(issues_from_alerts(&json))
}

/// The issue when Prometheus cannot be asked: the monitoring itself is down or unreachable.
pub fn unreachable(error: &anyhow::Error) -> HealthIssue {
    HealthIssue {
        level: IssueLevel::Warning,
        code: "prometheus_unreachable".to_owned(),
        message: format!("Prometheus not reachable, its alerts are not seen: {error:#}"),
        deduction: 0,
    }
}

/// One issue per firing alert (pending ones wait for their `for:`). The code is stable per
/// alert and target, so the cooldown applies per alert; severity critical is critical,
/// anything else a warning. The message is the rule's summary, with its description.
pub fn issues_from_alerts(json: &Value) -> Vec<HealthIssue> {
    let empty = Vec::new();
    let alerts = json["data"]["alerts"].as_array().unwrap_or(&empty);
    let mut out: Vec<HealthIssue> = alerts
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
            let summary = a["annotations"]["summary"].as_str().unwrap_or(name);
            let description = a["annotations"]["description"].as_str().unwrap_or("");
            let level = if labels["severity"] == "critical" {
                IssueLevel::Critical
            } else {
                IssueLevel::Warning
            };
            HealthIssue {
                level,
                code: format!("prometheus:{name}:{target}"),
                message: if description.is_empty() {
                    summary.to_owned()
                } else {
                    format!("{summary}: {description}")
                },
                deduction: 0,
            }
        })
        .collect();
    out.sort_by(|a, b| a.code.cmp(&b.code));
    out.dedup_by(|a, b| a.code == b.code);
    out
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
                IssueLevel::Warning,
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
        let issues = firing(&format!("http://127.0.0.1:{port}"), Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(issues.len(), 1);
        assert_eq!(issues[0].code, "prometheus:TargetDown:job=loki");
    }
}
