use mxbot_common::format::{Message, Text};

/// Markdown message rendered to HTML for Matrix clients; the `text` is the plain body, every
/// single newline a line break. Raw HTML in it (container names, disk labels, log lines) is
/// shown as text, never rendered. The report is the bot's own Markdown; it notifies nobody.
pub fn markdown(text: &str) -> Message {
    Message::markdown_with_breaks(Text::new().trusted_markup(text))
}

/// [`markdown`] made of pieces: what came from elsewhere (Prometheus) is shown as it is.
pub fn message(text: Text) -> Message {
    Message::markdown_with_breaks(text)
}

/// Format bytes as a human-readable string (KB/MB/GB/TB).
pub fn bytes_human(b: u64) -> String {
    const KB: u64 = 1024;
    const MB: u64 = KB * 1024;
    const GB: u64 = MB * 1024;
    const TB: u64 = GB * 1024;
    match b {
        b if b >= TB => format!("{:.1} TB", b as f64 / TB as f64),
        b if b >= GB => format!("{:.1} GB", b as f64 / GB as f64),
        b if b >= MB => format!("{:.0} MB", b as f64 / MB as f64),
        b if b >= KB => format!("{:.0} KB", b as f64 / KB as f64),
        b => format!("{b} B"),
    }
}

/// Format seconds as a human-readable duration.
pub fn duration_human(secs: u64) -> String {
    let days = secs / 86400;
    let hours = (secs % 86400) / 3600;
    let mins = (secs % 3600) / 60;
    match (days, hours, mins) {
        (0, 0, m) => format!("{m}m"),
        (0, h, m) => format!("{h}h {m}m"),
        (d, h, _) => format!("{d}d {h}h"),
    }
}

/// Score indicator emoji.
pub fn score_emoji(score: u8) -> &'static str {
    match score {
        95..=100 => "🟢",
        70..=94 => "🟡",
        _ => "🔴",
    }
}

/// Compact bar graph: "████░░░░░░ 42%"
pub fn usage_bar(pct: u8) -> String {
    const W: usize = 10;
    let filled = (pct as usize * W / 100).min(W);
    format!("{}{} {}%", "█".repeat(filled), "░".repeat(W - filled), pct)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn human_readable_sizes_and_durations() {
        assert_eq!(bytes_human(512), "512 B");
        assert_eq!(bytes_human(2048), "2 KB");
        assert_eq!(bytes_human(5 * 1024 * 1024 * 1024), "5.0 GB");
        assert_eq!(bytes_human(3 * 1024u64.pow(4) / 2), "1.5 TB");
        assert_eq!(duration_human(59 * 60), "59m");
        assert_eq!(duration_human(2 * 3600 + 5 * 60), "2h 5m");
        assert_eq!(duration_human(3 * 86400 + 4 * 3600), "3d 4h");
    }

    #[test]
    fn usage_bar_and_score_emoji() {
        assert_eq!(usage_bar(0), "░░░░░░░░░░ 0%");
        assert_eq!(usage_bar(42), "████░░░░░░ 42%");
        assert_eq!(usage_bar(100), "██████████ 100%");
        assert_eq!(score_emoji(100), "🟢");
        assert_eq!(score_emoji(80), "🟡");
        assert_eq!(score_emoji(10), "🔴");
    }

    #[test]
    fn markdown_keeps_plain_fallback_and_line_breaks() {
        let content = markdown("**Disk** ok\nsecond line").to_json(None);
        assert_eq!(content["msgtype"], "m.text");
        assert_eq!(content["body"], "**Disk** ok\nsecond line");
        let html = content["formatted_body"].as_str().unwrap();
        assert!(html.contains("<strong>Disk</strong>"));
        assert!(html.contains("<br"));
    }

    /// What a report or an alert sends.
    fn sent(text: &str) -> serde_json::Value {
        markdown(text).to_json(None)
    }

    #[test]
    fn what_a_report_sends() {
        assert_eq!(
            sent("**Disk** <sdb> ok\n~5 GB of ~3 GB"),
            serde_json::json!({"msgtype": "m.text", "body": "**Disk** <sdb> ok\n~5 GB of ~3 GB",
                               "format": "org.matrix.custom.html",
                               "formatted_body": "<p><strong>Disk</strong> &lt;sdb&gt; ok<br />\n~5 GB of ~3 GB</p>",
                               "m.mentions": {}})
        );
    }
}
