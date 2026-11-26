use matrix_sdk::ruma::events::room::message::RoomMessageEventContent;
use mxbot_common::matrix_sdk;

/// Markdown message rendered to HTML for Matrix clients; the `text` is the plain body, every
/// single newline a line break. Raw HTML in it (container names, disk labels, log lines) is
/// shown as text, never rendered.
pub fn markdown(text: &str) -> RoomMessageEventContent {
    mxbot_common::format::markdown_with_breaks(text)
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
    use matrix_sdk::ruma::events::room::message::MessageType;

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
        let content = markdown("**Disk** ok\nsecond line");
        let MessageType::Text(text) = content.msgtype else {
            panic!("expected text");
        };
        assert_eq!(text.body, "**Disk** ok\nsecond line");
        let html = text.formatted.unwrap().body;
        assert!(html.contains("<strong>Disk</strong>"));
        assert!(html.contains("<br"));
    }
}
