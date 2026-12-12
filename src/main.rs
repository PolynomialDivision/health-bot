use std::{sync::Arc, time::Duration};

use anyhow::{Context, Result};
use mxbot_common::{
    dispatch::{Command, Event, InboundBuilder, Kind, Rooms},
    persist::{IfDamaged, JsonFile},
    supervise::{supervise, supervise_ticking},
    Bot,
};
use tracing::{error, info};

mod alerts;
mod commands;
mod config;
mod context;
mod format;
mod house;
mod prometheus;
mod providers;
mod reports;
mod residents;
mod scheduler;
mod state;

use config::Config;
use context::BotContext;
use providers::unraid::UnraidProvider;
use state::State;

#[tokio::main]
async fn main() -> Result<()> {
    mxbot_common::health::check_if_asked();
    mxbot_common::logging::init("health_bot");

    let config: Config =
        mxbot_common::config::load_toml(&mxbot_common::config::config_path_from_args())?;
    config.validate().context("Config validation failed")?;
    let zone = mxbot_common::clock::Zone::or_env(config.schedule.timezone)?;
    info!(timezone = %zone, "Reports in this zone");
    let config = Arc::new(config);

    let store_path = mxbot_common::config::store_path_from_env();
    tokio::fs::create_dir_all(&store_path).await?;

    // ── State ─────────────────────────────────────────────────────────────────
    // A damaged file is moved aside: the cooldowns start over.
    let state: JsonFile<State> =
        JsonFile::open(store_path.join("state.json"), IfDamaged::Quarantine).await?;

    // ── Monitoring providers ──────────────────────────────────────────────────
    let unraid_provider = UnraidProvider::new(
        &config.unraid,
        config.backups.clone(),
        config.thresholds.clone(),
        config.docker.disabled_stacks.clone(),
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
        .admin_help(
            "!health [summary|full|disks|parity|cache|backups|docker|system|ups|alerts|quiet]",
        )
        .start(&config.matrix, &config.security)
        .await?;
    let client = bot.client.clone();

    // ── Alert messages (posted, edited, repeated through their own outbox) ───
    let alert_messages = match config.alerts.one_message {
        true => Some(
            alerts::open(
                client.clone(),
                state.clone(),
                config.alerts.mutes(),
                zone,
                &store_path.join(alerts::OUTBOX_FILE),
            )
            .await?,
        ),
        false => None,
    };

    // ── House alerts (`[house]`): their own messages, outbox and loop ──────────
    let house = house::open(
        client.clone(),
        state.clone(),
        Arc::clone(&config),
        zone,
        Default::default(),
        alert_room_id.clone(),
        &store_path.join(house::OUTBOX_FILE),
        mxbot_common::outbox::Policy::default(),
    )
    .await?;

    let ctx = BotContext {
        config: Arc::clone(&config),
        state,
        zone,
        room_id: room_id.clone(),
        alert_room_id,
        client: client.clone(),
        bot: bot.clone(),
        alerts: alert_messages.clone(),
        providers,
        clock: Default::default(),
        residents: config
            .residents
            .as_ref()
            .map(|config| Arc::new(residents::Residents::open(config))),
    };
    // what had to wait for the homeserver (also from before a restart): when it is back
    if let Some(live) = alert_messages {
        supervise("alert messages", live.run());
    }
    if let Some(house) = &house {
        supervise("house messages", house.live().clone().run());
    }

    // ── Command handler ───────────────────────────────────────────────────────
    inbound(&bot, &ctx).start().await?;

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
    // the house alerts in a loop of their own: never waiting for the SSH snapshot
    if let Some(house) = house {
        let within = house::within(config.house.as_ref().expect("[house] is configured"));
        supervise_ticking("house alerts", within, |alive| house::run(house, alive));
    }

    // ── Sync loop ─────────────────────────────────────────────────────────────
    bot.run().await
}

/// `!health` commands in any room the bot is in but the house room (the admin console runs
/// in the pipeline).
fn inbound(bot: &Bot, ctx: &BotContext) -> InboundBuilder {
    let ctx = ctx.clone();
    // The house room only gets the house alerts: residents there run no command (`alerts`
    // would show the admins' muted ones), and get no answer either.
    let house_room = ctx.config.house.as_ref().and_then(|house| {
        mxbot_common::rooms::parse_room_id("[house] room_id", &house.room_id).ok()
    });
    bot.inbound()
        .commands(commands::COMMANDS)
        .rooms(Rooms::check_kind(move |event: Event, kind: Kind| {
            let delivery_only =
                kind == Kind::Command && house_room.as_deref() == Some(event.room.room_id());
            async move { !delivery_only }
        }))
        .on_command(move |event: Event, command: Command| {
            let ctx = ctx.clone();
            async move {
                // A report collects from the server over SSH: it runs in the room's queue, the
                // sync goes on meanwhile.
                let reply = match commands::handle(&ctx, commands::sub_of(&command.call)).await {
                    Ok(Some(r)) => r,
                    Ok(None) => return,
                    Err(e) => {
                        error!("Command error: {e}");
                        return;
                    }
                };
                let key = mxbot_common::send::SendKey::fresh();
                if let Err(e) =
                    mxbot_common::send::post(&event.room, &format::markdown(&reply), &key).await
                {
                    error!("Answering failed: {e}");
                }
            }
        })
}

#[cfg(test)]
mod alert_tests;
#[cfg(test)]
mod house_tests;
#[cfg(test)]
mod inbound_tests;
#[cfg(test)]
mod replay_tests;
#[cfg(test)]
mod resident_tests;
#[cfg(test)]
mod scheduler_tests;
