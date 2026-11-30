use mxbot_common::matrix_sdk;
use std::{path::PathBuf, sync::Arc};

use matrix_sdk::{ruma::OwnedRoomId, Client};
use tokio::sync::Mutex;

use mxbot_common::clock::Zone;

use crate::{config::Config, providers::Provider, state::State};

#[derive(Clone)]
pub struct BotContext {
    pub config: Arc<Config>,
    pub state: Arc<Mutex<State>>,
    pub state_path: PathBuf,
    /// Where the reports' times are (`Zone::or_env` of `[schedule] timezone`).
    pub zone: Zone,
    pub room_id: OwnedRoomId,
    pub alert_room_id: OwnedRoomId,
    pub client: Client,
    /// Registered monitoring providers (Phase 1: one Unraid provider).
    pub providers: Arc<Vec<Box<dyn Provider>>>,
}
