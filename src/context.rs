use mxbot_common::matrix_sdk;
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};

use matrix_sdk::{ruma::OwnedRoomId, Client};

use mxbot_common::{clock::Zone, live::Live, persist::JsonFile, Bot};

use crate::{alerts::AlertMessages, config::Config, providers::Provider, state::State};

#[derive(Clone)]
pub struct BotContext {
    pub config: Arc<Config>,
    pub state: JsonFile<State>,
    /// Where the reports' times are (`Zone::or_env` of `[schedule] timezone`).
    pub zone: Zone,
    pub room_id: OwnedRoomId,
    pub alert_room_id: OwnedRoomId,
    pub client: Client,
    /// Who may mute an alert (its admins).
    pub bot: Bot,
    /// The alert messages (`[alerts] one_message`); `None`: switched off.
    pub alerts: Option<Live<AlertMessages>>,
    /// Registered monitoring providers (Phase 1: one Unraid provider).
    pub providers: Arc<Vec<Box<dyn Provider>>>,
    /// What time it is for the alerts (the system's; a test's own in a replay).
    pub clock: Clock,
    /// The notices to residents (`[residents]`); `None`: alerts for residents are dropped.
    pub residents: Option<Arc<crate::residents::Residents>>,
}

/// The time the alerts are handled at: the system's, or one a test sets (a replay of a recorded
/// day, minute by minute).
#[derive(Clone, Default)]
pub struct Clock(Option<Arc<Mutex<DateTime<Utc>>>>);

impl Clock {
    pub fn now(&self) -> DateTime<Utc> {
        match &self.0 {
            Some(at) => *at.lock().unwrap_or_else(|e| e.into_inner()),
            None => Utc::now(),
        }
    }

    /// A clock that stands at `at` until it is set.
    #[cfg(test)]
    pub fn manual(at: DateTime<Utc>) -> Self {
        Self(Some(Arc::new(Mutex::new(at))))
    }

    /// Sets a [`Clock::manual`] to `at` (the system's clock is not set).
    #[cfg(test)]
    pub fn set(&self, at: DateTime<Utc>) {
        if let Some(now) = &self.0 {
            *now.lock().unwrap() = at;
        }
    }
}
