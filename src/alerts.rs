use matrix_sdk::ruma::OwnedRoomId;
use mxbot_common::{matrix_sdk, send::SendKey};
use tracing::{info, warn};

use crate::{
    context::BotContext,
    format,
    providers::unraid::types::{HealthIssue, IssueLevel},
};

/// Check active issues against the dedup state and send any new/recurred alerts.
/// `unknown`: codes this round could not see (a source that did not answer): their cooldown stays.
pub async fn process_alerts(
    ctx: &BotContext,
    issues: &[HealthIssue],
    server_name: &str,
    unknown: &(dyn Fn(&str) -> bool + Sync),
) {
    let cooldown = ctx.config.alerts.cooldown_secs;
    let active_codes: Vec<String> = issues.iter().map(|i| i.code.clone()).collect();

    // Clear state entries for issues that have resolved
    // Also when nothing is sent: what is gone since when survives a restart.
    let now = chrono::Utc::now();
    if let Err(e) = ctx
        .state
        .change(|state| state.clear_resolved_alerts(&active_codes, unknown, now))
        .await
    {
        warn!("Failed to save the alert state: {e}");
    }

    // Group by level for batching
    let criticals: Vec<&HealthIssue> = issues
        .iter()
        .filter(|i| i.level == IssueLevel::Critical)
        .collect();
    let warnings: Vec<&HealthIssue> = issues
        .iter()
        .filter(|i| i.level == IssueLevel::Warning)
        .collect();

    for issue in criticals.iter().chain(warnings.iter()) {
        let should_send = ctx
            .state
            .read(|state| state.should_send_alert(&issue.code, cooldown));
        if !should_send {
            continue;
        }

        info!(code = %issue.code, "Sending alert");

        let msg = format!(
            "{} **{}**: {}",
            issue.level.emoji(),
            server_name,
            issue.message,
        );

        let key = SendKey::fresh();
        if let Err(e) = send_to_room(ctx, &ctx.alert_room_id, &msg, &key).await {
            warn!(code = %issue.code, "Failed to send alert: {e}");
        } else {
            ctx.state
                .change(|state| state.record_alert(&issue.code))
                .await
                .ok();
        }
    }
}

/// Post `text` into `room_id` under `key` (a send repeated under the same key is the same
/// message to the homeserver).
pub async fn send_to_room(
    ctx: &BotContext,
    room_id: &OwnedRoomId,
    text: &str,
    key: &SendKey,
) -> anyhow::Result<()> {
    let room = ctx
        .client
        .get_room(room_id)
        .ok_or_else(|| anyhow::anyhow!("Room {room_id} not joined"))?;
    mxbot_common::send::post(&room, &format::markdown(text), key).await?;
    Ok(())
}
