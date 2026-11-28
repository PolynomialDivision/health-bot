use matrix_sdk::ruma::OwnedRoomId;
use mxbot_common::matrix_sdk;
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
    {
        let mut state = ctx.state.lock().await;
        state.clear_resolved_alerts(&active_codes, unknown, chrono::Utc::now());
        // Also when nothing is sent: what is gone since when survives a restart.
        if let Err(e) = state.save(&ctx.state_path).await {
            warn!("Failed to save the alert state: {e}");
        }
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
            .lock()
            .await
            .should_send_alert(&issue.code, cooldown);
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

        if let Err(e) = send_to_room(ctx, &ctx.alert_room_id, &msg).await {
            warn!(code = %issue.code, "Failed to send alert: {e}");
        } else {
            let mut state = ctx.state.lock().await;
            state.record_alert(&issue.code);
            state.save(&ctx.state_path).await.ok();
        }
    }
}

pub async fn send_to_room(
    ctx: &BotContext,
    room_id: &OwnedRoomId,
    text: &str,
) -> anyhow::Result<()> {
    let room = ctx
        .client
        .get_room(room_id)
        .ok_or_else(|| anyhow::anyhow!("Room {room_id} not joined"))?;
    let key = mxbot_common::send::SendKey::fresh();
    mxbot_common::send::post(&room, &format::markdown(text), &key).await?;
    Ok(())
}
