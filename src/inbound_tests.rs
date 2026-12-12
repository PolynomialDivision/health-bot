//! What reaches `!health` and what it answers, against the mock homeserver.

use super::*;
use mxbot_common::{
    matrix_sdk::ruma::{
        event_id, events::room::message::RoomMessageEventContentWithoutRelation,
        events::AnySyncTimelineEvent, serde::Raw, MilliSecondsSinceUnixEpoch, RoomId,
        TransactionId, UserId,
    },
    persist::{IfDamaged, JsonFile},
    testing::{deliver, events, security, Homeserver},
};

const HOUSE: &str = "!health:example.org";
const ELSEWHERE: &str = "!elsewhere:example.org";
const ADMIN_DM: &str = "!admin-dm:example.org";
const ADMIN: &str = "@admin:example.org";
const ALICE: &str = "@alice:example.org";
const HOUSE_ROOM: &str = "!house-alerts:example.org";

struct Health {
    server: Homeserver,
    bot: Bot,
    inbound: mxbot_common::dispatch::Inbound,
    store: std::path::PathBuf,
}

impl Drop for Health {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.store);
    }
}

fn room(id: &str) -> &RoomId {
    <&RoomId>::try_from(id).unwrap()
}

/// The bot in its room, another room and an admin's direct chat, receiving as `main` does
/// (no provider: the tests ask nothing that collects from the server).
async fn health_bot() -> Health {
    health_bot_with("").await
}

/// [`health_bot`] with `more` TOML after the example config, and in the house room too.
async fn health_bot_with(more: &str) -> Health {
    let server = Homeserver::new().await;
    let store = std::env::temp_dir().join(format!("health-inbound-{}", TransactionId::new()));
    let bot = server
        .start_bot(
            &store,
            &security(
                "admin_users = [\"@admin:example.org\"]\nallowed_rooms = \"all\"\n[admin_dm]\nrequire_encryption = false",
            ),
        )
        .await
        .unwrap();
    server.join(&bot, room(HOUSE)).await;
    server.join(&bot, room(ELSEWHERE)).await;
    server.join(&bot, room(HOUSE_ROOM)).await;
    server
        .admin_dm(&bot, room(ADMIN_DM), &UserId::parse(ADMIN).unwrap())
        .await;
    server.accept_sends().await;
    let config: Config = toml::from_str(&format!(
        "{}\n{more}",
        include_str!("../config.example.toml")
    ))
    .unwrap();
    config.validate().unwrap();
    let ctx = BotContext {
        config: Arc::new(config),
        state: JsonFile::open(store.join("state.json"), IfDamaged::Quarantine)
            .await
            .unwrap(),
        zone: mxbot_common::clock::Zone::DEFAULT,
        room_id: room(HOUSE).to_owned(),
        alert_room_id: room(HOUSE).to_owned(),
        client: bot.client.clone(),
        bot: bot.clone(),
        alerts: None,
        providers: Arc::new(Vec::new()),
        clock: Default::default(),
        residents: None,
    };
    let inbound = inbound(&bot, &ctx).start().await.unwrap();
    Health {
        server,
        bot,
        inbound,
        store,
    }
}

impl Health {
    /// `events` in `room`, one sync, handled.
    async fn deliver(&self, room_id: &str, events: Vec<Raw<AnySyncTimelineEvent>>) {
        deliver(
            self.server.server(),
            &self.bot.client,
            &self.inbound,
            room(room_id),
            events,
        )
        .await;
    }

    /// What the bot sent, as (room, first line), sorted (the order of one sync's answers is
    /// not what the test is about).
    async fn sent(&self) -> Vec<(String, String)> {
        let mut sent: Vec<_> = self
            .server
            .sent()
            .await
            .into_iter()
            .map(|sent| (sent.room.to_string(), sent.first_line().to_owned()))
            .collect();
        sent.sort();
        sent
    }
}

fn from(
    room_id: &str,
    sender: &str,
) -> mxbot_common::testing::sdk_test::event_factory::EventFactory {
    events(room(room_id), &UserId::parse(sender).unwrap())
}

fn line(room: &str, first: &str) -> (String, String) {
    (room.to_owned(), first.to_owned())
}

const HELP: &str = "🏥 **Health Bot**";
const NO_ALERTS: &str = "✅ No active alerts.";

#[tokio::test]
async fn what_health_answers_and_what_not() {
    let health = health_bot().await;
    let own = health.bot.user_id.to_string();
    let alice = from(HOUSE, ALICE);
    let two_days_ago = from(HOUSE, ALICE)
        .server_ts(u64::from(MilliSecondsSinceUnixEpoch::now().0) - 2 * 24 * 3600 * 1000);
    health
        .deliver(
            HOUSE,
            vec![
                alice
                    .text_msg("!health help")
                    .event_id(event_id!("$help"))
                    .into_raw_sync(),
                alice
                    .text_msg("!health alerts")
                    .event_id(event_id!("$alerts"))
                    .into_raw_sync(),
                alice
                    .text_msg("!health nonsense")
                    .event_id(event_id!("$unknown"))
                    .into_raw_sync(),
                alice
                    .text_msg("!health")
                    .event_id(event_id!("$summary"))
                    .into_raw_sync(),
                from(HOUSE, &own)
                    .text_msg("!health help")
                    .event_id(event_id!("$own"))
                    .into_raw_sync(),
                alice
                    .text_msg("* !health help")
                    .edit(
                        event_id!("$help"),
                        RoomMessageEventContentWithoutRelation::text_plain("!health help"),
                    )
                    .event_id(event_id!("$edit"))
                    .into_raw_sync(),
                alice
                    .text_msg("> <@bob:example.org> !health help\n\n!health help")
                    .event_id(event_id!("$reply"))
                    .into_raw_sync(),
                alice
                    .notice("!health help")
                    .event_id(event_id!("$notice"))
                    .into_raw_sync(),
                alice
                    .text_msg("!Health help")
                    .event_id(event_id!("$case"))
                    .into_raw_sync(),
                alice
                    .reaction(event_id!("$help"), "👍")
                    .event_id(event_id!("$tap"))
                    .into_raw_sync(),
                two_days_ago
                    .text_msg("!health alerts")
                    .event_id(event_id!("$old"))
                    .into_raw_sync(),
            ],
        )
        .await;
    assert_eq!(
        health.sent().await,
        [
            line(HOUSE, "⛔ Only admins can do that."),
            line(HOUSE, NO_ALERTS),
            line(HOUSE, NO_ALERTS),
            line(HOUSE, HELP),
            line(HOUSE, "🤔 I don't know 'nonsense'."),
        ]
    );

    // any room the bot is in, an admin's direct chat too
    health
        .deliver(
            ELSEWHERE,
            vec![from(ELSEWHERE, ALICE)
                .text_msg("!health alerts")
                .event_id(event_id!("$else"))
                .into_raw_sync()],
        )
        .await;
    health
        .deliver(
            ADMIN_DM,
            vec![
                from(ADMIN_DM, ADMIN)
                    .text_msg("!health alerts")
                    .event_id(event_id!("$dm"))
                    .into_raw_sync(),
                from(ADMIN_DM, ADMIN)
                    .text_msg("!admin status")
                    .event_id(event_id!("$console"))
                    .into_raw_sync(),
                from(ADMIN_DM, ALICE)
                    .text_msg("!health alerts")
                    .event_id(event_id!("$guest"))
                    .into_raw_sync(),
            ],
        )
        .await;
    let answers: Vec<_> = health
        .sent()
        .await
        .into_iter()
        .filter(|(room, _)| room != HOUSE)
        .collect();
    assert_eq!(
        answers,
        [
            line(ADMIN_DM, NO_ALERTS),
            line(ADMIN_DM, NO_ALERTS),
            line(ADMIN_DM, "🤖 test-bot 0.0.0"),
            line(ELSEWHERE, NO_ALERTS),
        ]
    );
}

#[tokio::test]
async fn a_command_the_server_sends_twice_is_answered_once() {
    let health = health_bot().await;
    let asked = || {
        from(HOUSE, ALICE)
            .text_msg("!health alerts")
            .event_id(event_id!("$asked"))
            .into_raw_sync()
    };
    health.deliver(HOUSE, vec![asked()]).await;
    health.deliver(HOUSE, vec![asked()]).await;
    assert_eq!(health.sent().await, [line(HOUSE, NO_ALERTS)]);
}

#[tokio::test]
async fn the_house_room_takes_no_command() {
    let health = health_bot_with(&format!(
        "[prometheus]\nurl = \"http://prometheus:9090\"\n\n[house]\nroom_id = \"{HOUSE_ROOM}\"\n"
    ))
    .await;
    let resident = from(HOUSE_ROOM, ALICE);
    let commands = [
        ("!health alerts", event_id!("$alerts")),
        ("!health help", event_id!("$help")),
        ("!health", event_id!("$summary")),
        ("!health nonsense", event_id!("$unknown")),
        ("!health quiet", event_id!("$refused")),
    ];
    let house: Vec<_> = commands
        .iter()
        .map(|(text, id)| resident.text_msg(*text).event_id(*id).into_raw_sync())
        .chain([from(HOUSE_ROOM, ADMIN)
            .text_msg("!health alerts")
            .event_id(event_id!("$admin"))
            .into_raw_sync()])
        .collect();
    health.deliver(HOUSE_ROOM, house).await;
    assert_eq!(health.sent().await, []);

    // the admin room as ever
    health
        .deliver(
            HOUSE,
            vec![from(HOUSE, ALICE)
                .text_msg("!health alerts")
                .event_id(event_id!("$asked"))
                .into_raw_sync()],
        )
        .await;
    assert_eq!(health.sent().await, [line(HOUSE, NO_ALERTS)]);
}
