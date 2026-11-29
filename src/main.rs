use std::{sync::Arc, time::Duration};

use anyhow::{Context, Result};
use mxbot_common::{
    admin::Dispatch,
    matrix_sdk::{
        deserialized_responses::EncryptionInfo,
        ruma::events::room::message::{MessageType, OriginalSyncRoomMessageEvent},
        Room, RoomState,
    },
    supervise::supervise_ticking,
    Bot,
};
use tokio::sync::Mutex;
use tracing::{error, info};

mod alerts;
mod commands;
mod config;
mod context;
mod format;
mod prometheus;
mod providers;
mod reports;
mod scheduler;
mod state;

use config::Config;
use context::BotContext;
use providers::unraid::UnraidProvider;
use state::State;

#[tokio::main]
async fn main() -> Result<()> {
    mxbot_common::logging::init("health_bot");

    let config: Config =
        mxbot_common::config::load_toml(&mxbot_common::config::config_path_from_args())?;
    config.validate().context("Config validation failed")?;
    let config = Arc::new(config);

    let store_path = mxbot_common::config::store_path_from_env();
    tokio::fs::create_dir_all(&store_path).await?;

    // ── State ─────────────────────────────────────────────────────────────────
    let state_path = store_path.join("state.json");
    let state = Arc::new(Mutex::new(State::load(&state_path).await?));

    // ── Monitoring providers ──────────────────────────────────────────────────
    let unraid_provider = UnraidProvider::new(
        &config.unraid,
        config.backups.clone(),
        config.thresholds.clone(),
    )
    .context("Building Unraid provider")?;

    let providers: Arc<Vec<Box<dyn providers::Provider>>> =
        Arc::new(vec![Box::new(unraid_provider)]);

    // ── Config-derived values ─────────────────────────────────────────────────
    let room_id = mxbot_common::rooms::parse_room_id("[rooms] room_id", &config.rooms.room_id)?;
    let alert_room_id = mxbot_common::rooms::parse_room_id(
        "[rooms] alert_room_id",
        config.rooms.effective_alert_room(),
    )?;

    // ── Matrix client ─────────────────────────────────────────────────────────
    let bot = Bot::builder("health-bot", env!("CARGO_PKG_VERSION"))
        .store_path(&store_path)
        .admin_help("!health [summary|full|disks|parity|cache|backups|docker|system|ups|alerts]")
        .start(&config.matrix, &config.security)
        .await?;
    let client = bot.client.clone();

    let ctx = BotContext {
        config: Arc::clone(&config),
        state,
        state_path,
        room_id: room_id.clone(),
        alert_room_id,
        client: client.clone(),
        providers,
    };

    // ── Command handler ───────────────────────────────────────────────────────
    install_handler(&bot, &ctx);

    // ── Initial sync ──────────────────────────────────────────────────────────
    bot.initial_sync().await;
    info!("Initial sync complete, health-bot online");

    // ── Background scheduler ──────────────────────────────────────────────────
    // A round every poll interval (a collection over SSH can take minutes); three missed
    // rounds make the bot unhealthy.
    let within = Duration::from_secs(3 * (config.schedule.poll_interval_secs + 300));
    supervise_ticking("health scheduler", within, |alive| {
        scheduler::run(ctx, alive)
    });

    // ── Sync loop ─────────────────────────────────────────────────────────────
    bot.run().await
}

/// `!health` commands in any room the bot is in, after the admin console.
fn install_handler(bot: &Bot, ctx: &BotContext) {
    bot.client.add_event_handler({
        let ctx = ctx.clone();
        let bot = bot.clone();
        move |ev: OriginalSyncRoomMessageEvent, room: Room, encryption: Option<EncryptionInfo>| {
            let ctx = ctx.clone();
            let bot = bot.clone();
            async move {
                if ev.sender == bot.user_id || room.state() != RoomState::Joined {
                    return;
                }
                if bot.admin.handle(&room, &ev, encryption.as_ref()).await == Dispatch::Handled {
                    return;
                }

                let MessageType::Text(ref text) = ev.content.msgtype else {
                    return;
                };
                let is_admin = bot.is_admin(&ev.sender);
                let body = text.body.clone();
                // In a task of its own: a report collects from the server over SSH, and the
                // sync loop waits for its handlers.
                tokio::spawn(async move {
                    let reply = match commands::handle(&ctx, &ev.sender, is_admin, &body).await {
                        Ok(Some(r)) => r,
                        Ok(None) => return,
                        Err(e) => {
                            error!("Command error: {e}");
                            return;
                        }
                    };
                    let key = mxbot_common::send::SendKey::fresh();
                    if let Err(e) =
                        mxbot_common::send::post(&room, &format::markdown(&reply), &key).await
                    {
                        error!("Answering failed: {e}");
                    }
                });
            }
        }
    });
}

#[cfg(test)]
mod inbound_tests;
