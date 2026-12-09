//! Alerts for one resident: a private message to them instead of a line in the alert room.
//! Against the mock homeserver, with a Prometheus and a house directory that answer what the
//! test sets, and a clock the test moves.

use chrono::{DateTime, Duration, Utc};
use mxbot_common::{
    matrix_sdk::ruma::{RoomId, UserId},
    testing::{
        sdk_test::{event_factory::EventFactory, JoinedRoomBuilder, SyncResponseBuilder},
        wiremock::{
            matchers::{method, path_regex},
            Mock, ResponseTemplate,
        },
    },
};
use serde_json::{json, Value};

use crate::{
    alert_tests::{alert_bench, fixture_alert, what, FakePrometheus, Issues, What},
    context::Clock,
    residents::recipient,
    scheduler::Polls,
    scheduler_tests::{utc, Bench, HOUSE},
};

/// Tuesday 1 December 2026, 11:00 in Berlin: the day's reports are made.
const START: &str = "2026-12-01T10:00:00Z";

const ANNA: &str = "!anna:example.org";
const BEN: &str = "!ben:example.org";
const CEM: &str = "!cem:example.org";
const EVA: &str = "!eva:example.org";
const FINN: &str = "!finn:example.org";
/// Everyone's private chat with the bot: Anna's with the account she prefers and linked.
const CHATS: [(&str, &str); 5] = [
    (ANNA, "@anna:elsewhere.example"),
    (BEN, "@ben:example.org"),
    (CEM, "@cem:example.org"),
    (EVA, "@eva:example.org"),
    (FINN, "@finn:example.org"),
];

const STALE: &str = "DeviceBackupStale";
const NOTICE: &str = "Dein Gerät hat seit 7 Tagen kein Backup gemacht.\n\n\
    Your device has not made a backup for 7 days.\n\n\
    🔗 [https://help.example.org/backup](https://help.example.org/backup)";
const REMINDER: &str = "🔁 **Erinnerung · Reminder**\n\n\
    Dein Gerät hat seit 7 Tagen kein Backup gemacht.\n\n\
    Your device has not made a backup for 7 days.\n\n\
    🔗 [https://help.example.org/backup](https://help.example.org/backup)";
const RESOLVED: &str = "✅ **Erledigt · Resolved**\n\n\
    Dein Gerät hat seit 7 Tagen kein Backup gemacht.\n\n\
    Your device has not made a backup for 7 days.";
const WIKI: &str = "🔴 **NAS**: wiki does not answer: for 5 minutes";

/// A firing alert of the rule `name` for the resident `person`, of `kind`.
fn alert_for(person: &str, name: &str, kind: &str) -> Value {
    json!({
        "state": "firing", "activeAt": "2026-12-01T09:50:00Z", "value": "1e+00",
        "labels": {"alertname": name, "severity": "warning", "audience": "resident",
                   "person": person},
        "annotations": {
            "summary": "a device has no fresh backup", "kind": kind,
            "resident_de": "Dein Gerät hat seit 7 Tagen kein Backup gemacht.",
            "resident_en": "Your device has not made a backup for 7 days.",
            "link": "https://help.example.org/backup",
        },
    })
}

fn stale_for(person: &str) -> Value {
    alert_for(person, STALE, "fault")
}

/// The directory's snapshot in the bot's view, read at `generated_at`: Anna prefers a linked
/// account, Cem one he never linked, Dana is not active.
fn directory(generated_at: DateTime<Utc>) -> Value {
    let person = |name: &str, active: bool, linked: &[&str], preferred: Option<&str>| {
        json!({
            "id": format!("p-{name}"), "username": name, "active": active,
            "groups": ["residents"],
            "matrix": {"house": format!("@{name}:example.org"), "linked": linked,
                       "preferred": preferred},
        })
    };
    let elsewhere = "@anna:elsewhere.example";
    json!({
        "schema": 1, "generated_at": generated_at.to_rfc3339(), "provider": "test",
        "complete": true, "groups": ["residents"],
        "people": [
            person("anna", true, &[elsewhere], Some(elsewhere)),
            person("ben", true, &[], None),
            person("cem", true, &[], Some("@cem:elsewhere.example")),
            person("dana", false, &[], None),
            person("eva", true, &[], None),
            person("finn", true, &[], None),
        ],
    })
}

/// The bot is in each of `chats` (room, person's account), `m.direct` names them (one sync),
/// and the server says each is private.
async fn private_chats(bench: &Bench, chats: &[(&str, &str)]) {
    let mut builder = SyncResponseBuilder::new();
    let mut direct = EventFactory::new().direct();
    for (room, user) in chats {
        let room = <&RoomId>::try_from(*room).unwrap();
        builder.add_joined_room(JoinedRoomBuilder::new(room));
        direct = direct.add_user(UserId::parse(*user).unwrap(), room.to_owned());
    }
    builder.add_global_account_data(direct);
    let mut response = builder.build_json_sync_response();
    response["device_one_time_keys_count"] = json!({"signed_curve25519": 50});
    response["next_batch"] = "resident-chats".into();
    Mock::given(method("GET"))
        .and(path_regex(r"/sync$"))
        .respond_with(ResponseTemplate::new(200).set_body_json(response))
        .with_priority(1)
        .up_to_n_times(1)
        .mount(bench.server.server().server())
        .await;
    bench
        .bot
        .client
        .sync_once(Default::default())
        .await
        .unwrap();
    for (room, user) in chats {
        let room = <&RoomId>::try_from(*room).unwrap();
        bench
            .server
            .private_state(room, &UserId::parse(*user).unwrap())
            .await;
    }
}

/// The example config with `[residents]` and the test's Prometheus.
fn switched_on(prometheus: &FakePrometheus) -> impl FnOnce(String) -> String {
    let configure = prometheus.config();
    move |config: String| {
        let on = configure(config)
            .replace("# [residents]", "[residents]")
            .replace("# directory_url ", "directory_url ");
        assert!(on.contains("\n[residents]\ndirectory_url "));
        on
    }
}

/// The bot with `[residents]`, everyone's private chat, its clock at [`START`].
async fn residents() -> (Bench, FakePrometheus, Clock, Polls) {
    residents_with(&CHATS).await
}

/// [`residents`] with these private chats only.
async fn residents_with(chats: &[(&str, &str)]) -> (Bench, FakePrometheus, Clock, Polls) {
    let (bench, _, _) = alert_bench().await;
    private_chats(&bench, chats).await;
    let prometheus = FakePrometheus::start().await;
    let clock = Clock::manual(utc(START));
    let polls = bench
        .start_clocked(Issues::default(), switched_on(&prometheus), clock.clone())
        .await;
    (bench, prometheus, clock, polls)
}

/// One poll `minutes` after [`START`]; the directory's snapshot is from then.
async fn poll(bench: &Bench, polls: &mut Polls, clock: &Clock, minutes: i64) {
    let at = utc(START) + Duration::minutes(minutes);
    *bench.directory.lock().unwrap() = Some(directory(at).to_string());
    poll_as_it_is(bench, polls, clock, minutes).await;
}

/// [`poll`] with the directory as the test left it.
async fn poll_as_it_is(bench: &Bench, polls: &mut Polls, clock: &Clock, minutes: i64) {
    let at = utc(START) + Duration::minutes(minutes);
    clock.set(at);
    polls.round(at, &bench.alive).await;
}

const DAY: i64 = 24 * 60;

/// The messages and edits the bot sent into `room`, without the scheduled reports.
async fn sent_to(bench: &Bench, room: &str) -> Vec<What> {
    bench
        .server
        .sent()
        .await
        .iter()
        .filter(|sent| sent.room == room && sent.event_type == "m.room.message")
        .map(what)
        .filter(|(_, _, _, body)| !body.starts_with("🩺") && !body.starts_with("📊"))
        .collect()
}

fn post(body: &str) -> What {
    ("m.room.message".to_owned(), None, None, body.to_owned())
}

fn edit(of: &str, body: &str) -> What {
    (
        "m.room.message".to_owned(),
        Some("m.replace".to_owned()),
        Some(of.to_owned()),
        body.to_owned(),
    )
}

/// The event of the newest message to `person` about the rule `name`, as the state keeps it.
fn event_of(bench: &Bench, person: &str, name: &str) -> String {
    bench.saved()["resident_notices"][format!("{person}/{name}")]["event"]
        .as_str()
        .unwrap()
        .to_owned()
}

#[tokio::test]
async fn an_alert_for_a_resident_goes_to_them_in_private_and_never_into_the_alert_room() {
    let (bench, prometheus, clock, mut polls) = residents().await;
    prometheus.firing_raw(vec![stale_for("p-anna"), fixture_alert("ServiceDown")]);
    poll(&bench, &mut polls, &clock, 0).await;
    // German first, then English, then the link; to the account she prefers
    assert_eq!(sent_to(&bench, ANNA).await, [post(NOTICE)]);
    let sent = bench.server.sent().await;
    let notice = sent.iter().find(|sent| sent.room == ANNA).unwrap();
    assert_eq!(notice.content["msgtype"], "m.text");
    let html = notice.content["formatted_body"].as_str().unwrap();
    assert!(
        html.contains("<a href=\"https://help.example.org/backup\">"),
        "{html}"
    );
    // the alert room has the other alert only, and so has the alerts' state
    assert_eq!(sent_to(&bench, HOUSE).await, [post(WIKI)]);
    let saved = bench.saved();
    let codes: Vec<&String> = saved["last_alert_sent"]
        .as_object()
        .unwrap()
        .keys()
        .collect();
    assert_eq!(codes.len(), 1, "{codes:?}");
    assert!(codes[0].starts_with("prometheus:ServiceDown:"));
    assert_eq!(
        saved["alert_messages"][0]["lines"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    // the next morning's report counts the alert room's alert, not hers
    poll(&bench, &mut polls, &clock, 21 * 60).await;
    let sent = bench.server.sent().await;
    let report = sent
        .iter()
        .find(|sent| sent.body().starts_with("🩺"))
        .unwrap();
    assert_eq!(report.room, HOUSE);
    assert!(
        report.body().contains("Prometheus reachable, 1 alert open"),
        "{}",
        report.body()
    );
    assert!(!report.body().contains("Backup"), "{}", report.body());
    assert!(bench.server.requests_to("/createRoom").await.is_empty());
}

/// Someone without a private chat: the register opens one for them, the notice waits there.
#[tokio::test]
async fn a_resident_without_a_private_chat_gets_one_opened() {
    const NEW: &str = "!new:example.org";
    let (bench, prometheus, clock, mut polls) = residents_with(&[]).await;
    Mock::given(method("POST"))
        .and(path_regex(r"/createRoom$"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"room_id": NEW})))
        .mount(bench.server.server().server())
        .await;
    prometheus.firing_raw(vec![stale_for("p-ben")]);
    poll(&bench, &mut polls, &clock, 0).await;
    poll(&bench, &mut polls, &clock, 1).await;
    assert_eq!(sent_to(&bench, NEW).await, [post(NOTICE)]);
    let asked = bench.server.requests_to("/createRoom").await;
    assert_eq!(asked.len(), 1);
    let request: Value = serde_json::from_slice(&asked[0].body).unwrap();
    assert_eq!(request["invite"], json!(["@ben:example.org"]));
    assert_eq!(request["is_direct"], true);
}

#[tokio::test]
async fn without_the_residents_section_such_an_alert_is_dropped() {
    let (bench, _, _) = alert_bench().await;
    private_chats(&bench, &CHATS).await;
    let prometheus = FakePrometheus::start().await;
    let clock = Clock::manual(utc(START));
    let mut polls = bench
        .start_clocked(Issues::default(), prometheus.config(), clock.clone())
        .await;
    prometheus.firing_raw(vec![stale_for("p-anna"), fixture_alert("ServiceDown")]);
    poll(&bench, &mut polls, &clock, 0).await;
    assert_eq!(sent_to(&bench, HOUSE).await, [post(WIKI)]);
    assert!(bench
        .server
        .sent()
        .await
        .iter()
        .all(|sent| sent.room == HOUSE));
    assert!(bench.saved().get("resident_notices").is_none());
}

#[test]
fn a_notice_goes_to_the_preferred_linked_account_else_the_house_account() {
    let body = directory(Utc::now()).to_string();
    let hour = std::time::Duration::from_secs(3600);
    let snapshot =
        mxbot_common::directory::parse(body.as_bytes(), hour, std::time::SystemTime::now())
            .unwrap();
    let to = |person: &str| recipient(&snapshot.people, person).map(|user| user.to_string());
    // preferred and linked (verified)
    assert_eq!(to("p-anna").as_deref(), Ok("@anna:elsewhere.example"));
    // nothing preferred
    assert_eq!(to("p-ben").as_deref(), Ok("@ben:example.org"));
    // preferred, but never linked: the house account
    assert_eq!(to("p-cem").as_deref(), Ok("@cem:example.org"));
    assert_eq!(to("p-dana"), Err("not active"));
    assert_eq!(to("p-nobody"), Err("not in the directory"));
}

#[tokio::test]
async fn one_message_in_fourteen_days_edited_when_resolved_and_a_reminder_after_them() {
    let (bench, prometheus, clock, mut polls) = residents().await;
    prometheus.firing_raw(vec![stale_for("p-ben")]);
    poll(&bench, &mut polls, &clock, 0).await;
    poll(&bench, &mut polls, &clock, 1).await;
    assert_eq!(sent_to(&bench, BEN).await, [post(NOTICE)]);
    let first = event_of(&bench, "p-ben", STALE);

    // gone: nothing within the grace, then its message is edited, quietly
    prometheus.firing_raw(vec![]);
    poll(&bench, &mut polls, &clock, 2).await;
    assert_eq!(sent_to(&bench, BEN).await.len(), 1);
    poll(&bench, &mut polls, &clock, 32).await;
    poll(&bench, &mut polls, &clock, 33).await;
    assert_eq!(sent_to(&bench, BEN).await[1..], [edit(&first, RESOLVED)]);
    let sent = bench.server.sent().await;
    let resolved = sent.iter().rfind(|sent| sent.room == BEN).unwrap();
    assert_eq!(resolved.content["m.mentions"], json!({}));

    // back after three days: no new message, the one there says what is again
    prometheus.firing_raw(vec![stale_for("p-ben")]);
    poll(&bench, &mut polls, &clock, 3 * DAY).await;
    assert_eq!(sent_to(&bench, BEN).await[2..], [edit(&first, NOTICE)]);

    // a restart changes nothing
    let mut polls = bench
        .start_clocked(Issues::default(), switched_on(&prometheus), clock.clone())
        .await;
    poll(&bench, &mut polls, &clock, 5 * DAY).await;
    poll(&bench, &mut polls, &clock, 14 * DAY - 1).await;
    assert_eq!(sent_to(&bench, BEN).await.len(), 3);

    // still firing after fourteen days: one reminder, a new message
    poll(&bench, &mut polls, &clock, 14 * DAY).await;
    poll(&bench, &mut polls, &clock, 14 * DAY + 1).await;
    assert_eq!(sent_to(&bench, BEN).await[3..], [post(REMINDER)]);
    let second = event_of(&bench, "p-ben", STALE);
    assert_ne!(second, first);

    // resolved: the reminder is edited
    prometheus.firing_raw(vec![]);
    poll(&bench, &mut polls, &clock, 14 * DAY + 2).await;
    poll(&bench, &mut polls, &clock, 14 * DAY + 32).await;
    assert_eq!(sent_to(&bench, BEN).await[4..], [edit(&second, RESOLVED)]);

    // fourteen days after the reminder it is forgotten: the alert coming back then is news
    poll(&bench, &mut polls, &clock, 29 * DAY).await;
    assert!(bench.saved().get("resident_notices").is_none());
    prometheus.firing_raw(vec![stale_for("p-ben")]);
    poll(&bench, &mut polls, &clock, 30 * DAY).await;
    assert_eq!(sent_to(&bench, BEN).await[5..], [post(NOTICE)]);
    assert!(bench.server.requests_to("/createRoom").await.is_empty());
}

#[tokio::test]
async fn an_event_for_a_resident_is_never_edited_to_resolved() {
    let (bench, prometheus, clock, mut polls) = residents().await;
    prometheus.firing_raw(vec![alert_for("p-eva", "DeviceAdded", "event")]);
    poll(&bench, &mut polls, &clock, 0).await;
    assert_eq!(sent_to(&bench, EVA).await, [post(NOTICE)]);
    prometheus.firing_raw(vec![]);
    poll(&bench, &mut polls, &clock, 1).await;
    poll(&bench, &mut polls, &clock, 40).await;
    // the same event within a day is no second message; two days later it is news again, and
    // no reminder
    prometheus.firing_raw(vec![alert_for("p-eva", "DeviceAdded", "event")]);
    poll(&bench, &mut polls, &clock, DAY / 2).await;
    assert_eq!(sent_to(&bench, EVA).await, [post(NOTICE)]);
    prometheus.firing_raw(vec![]);
    poll(&bench, &mut polls, &clock, DAY).await;
    prometheus.firing_raw(vec![alert_for("p-eva", "DeviceAdded", "event")]);
    poll(&bench, &mut polls, &clock, 2 * DAY).await;
    assert_eq!(sent_to(&bench, EVA).await, [post(NOTICE), post(NOTICE)]);
}

#[tokio::test]
async fn more_than_three_notices_in_an_hour_wait_and_the_alert_room_is_told_once() {
    let (bench, prometheus, clock, mut polls) = residents().await;
    let everyone = ["p-anna", "p-ben", "p-cem", "p-eva", "p-finn"];
    let all = |name: &str| -> Vec<Value> {
        everyone
            .iter()
            .map(|person| alert_for(person, name, "fault"))
            .collect()
    };
    prometheus.firing_raw(all(STALE));
    poll(&bench, &mut polls, &clock, 0).await;
    poll(&bench, &mut polls, &clock, 1).await;
    poll(&bench, &mut polls, &clock, 59).await;
    assert_eq!(per_chat(&bench).await, [1, 1, 1, 0, 0]);
    let held = "✋ **2 resident notices held back**: more than 3 in an hour, check the service (DeviceBackupStale)";
    assert_eq!(sent_to(&bench, HOUSE).await, [post(held)]);

    // an hour after the first three: the two that waited, and no word about it
    poll(&bench, &mut polls, &clock, 60).await;
    poll(&bench, &mut polls, &clock, 61).await;
    assert_eq!(per_chat(&bench).await, [1, 1, 1, 1, 1]);
    assert_eq!(sent_to(&bench, HOUSE).await.len(), 1);

    // another rule fires for everyone: one more this hour, and one line for the four held
    let mut both = all(STALE);
    both.extend(all("DeviceBackupFull"));
    prometheus.firing_raw(both);
    poll(&bench, &mut polls, &clock, 62).await;
    poll(&bench, &mut polls, &clock, 63).await;
    assert_eq!(per_chat(&bench).await, [2, 1, 1, 1, 1]);
    let held = "✋ **4 resident notices held back**: more than 3 in an hour, check the service (DeviceBackupFull)";
    assert_eq!(sent_to(&bench, HOUSE).await[1..], [post(held)]);
}

/// How many messages each of [`CHATS`] got.
async fn per_chat(bench: &Bench) -> [usize; 5] {
    let mut counts = [0; 5];
    for (n, (room, _)) in CHATS.iter().enumerate() {
        counts[n] = sent_to(bench, room).await.len();
    }
    counts
}

/// The example config's `[residents.links]` switched on.
fn with_links(config: String) -> String {
    let on = config
        .replace("# [residents.links]", "[residents.links]")
        .replace("# device-backups ", "device-backups ");
    assert!(on.contains("\n[residents.links]\ndevice-backups "));
    on
}

/// An alert without a link of its own gets the one configured for its group; its own wins.
#[tokio::test]
async fn a_notice_without_a_link_gets_the_one_configured_for_its_group() {
    let (bench, _, _) = alert_bench().await;
    private_chats(&bench, &CHATS).await;
    let prometheus = FakePrometheus::start().await;
    let clock = Clock::manual(utc(START));
    let configure = switched_on(&prometheus);
    let mut polls = bench
        .start_clocked(
            Issues::default(),
            move |config| with_links(configure(config)),
            clock.clone(),
        )
        .await;
    let alert = |person: &str, group: Option<&str>, link: bool| {
        let mut alert = stale_for(person);
        let annotations = alert["annotations"].as_object_mut().unwrap();
        if let Some(group) = group {
            annotations.insert("group".to_owned(), json!(group));
        }
        if !link {
            annotations.remove("link");
        }
        alert
    };
    prometheus.firing_raw(vec![
        alert("p-ben", Some("device-backups"), false),
        alert("p-eva", Some("device-backups"), true),
        alert("p-finn", Some("other"), false),
    ]);
    poll(&bench, &mut polls, &clock, 0).await;
    let text = NOTICE.rsplit_once("\n\n").unwrap().0;
    let configured = format!("{text}\n\n🔗 [https://backups.example](https://backups.example)");
    assert_eq!(sent_to(&bench, BEN).await, [post(&configured)]);
    assert_eq!(sent_to(&bench, EVA).await, [post(NOTICE)]);
    assert_eq!(sent_to(&bench, FINN).await, [post(text)]);

    // only a plain http(s) address is taken, at the start
    let config = with_links(switched_on(&prometheus)(
        include_str!("../config.example.toml").to_owned(),
    ));
    let load = |config: &str| toml::from_str::<crate::config::Config>(config).unwrap();
    assert!(load(&config).validate().is_ok());
    let bad = config.replace("\"https://backups.example\"", "\"backups.example\"");
    assert!(load(&bad).validate().is_err());
}

/// Notices that wait for a directory that cannot be read: after more than an hour the alert
/// room is told, once; a later failure is told anew.
#[tokio::test]
async fn a_directory_unreadable_for_more_than_an_hour_is_told_to_the_alert_room_once() {
    let (bench, prometheus, clock, mut polls) = residents().await;
    prometheus.firing_raw(vec![stale_for("p-ben"), stale_for("p-eva")]);
    for minutes in [0, 30, 60] {
        poll_as_it_is(&bench, &mut polls, &clock, minutes).await;
    }
    assert!(bench.server.sent().await.is_empty());
    for minutes in [61, 62, 180] {
        poll_as_it_is(&bench, &mut polls, &clock, minutes).await;
    }
    let line = "⏳ **2 resident notices wait**: the house directory is not readable (the directory does not answer)";
    assert_eq!(sent_to(&bench, HOUSE).await, [post(line)]);
    assert!(bench
        .server
        .sent()
        .await
        .iter()
        .all(|sent| sent.room == HOUSE));

    // readable again: they get theirs, and nothing is kept about it
    poll(&bench, &mut polls, &clock, 181).await;
    assert_eq!(sent_to(&bench, BEN).await, [post(NOTICE)]);
    assert_eq!(sent_to(&bench, EVA).await, [post(NOTICE)]);
    assert!(bench.saved().get("resident_directory_unreadable").is_none());

    // unreadable again while another notice waits: told anew after its hour
    prometheus.firing_raw(vec![
        stale_for("p-ben"),
        stale_for("p-eva"),
        stale_for("p-finn"),
    ]);
    *bench.directory.lock().unwrap() = None;
    for minutes in [200, 260, 261, 262] {
        poll_as_it_is(&bench, &mut polls, &clock, minutes).await;
    }
    let line = "⏳ **1 resident notice waits**: the house directory is not readable (the directory does not answer)";
    assert_eq!(sent_to(&bench, HOUSE).await[1..], [post(line)]);
    assert!(sent_to(&bench, FINN).await.is_empty());
}

#[tokio::test]
async fn without_a_usable_directory_or_a_recipient_nothing_is_sent() {
    let (bench, prometheus, clock, mut polls) = residents().await;
    prometheus.firing_raw(vec![
        stale_for("p-ben"),
        stale_for("p-dana"),
        stale_for("p-nobody"),
    ]);
    let at = |minutes: i64| utc(START) + Duration::minutes(minutes);
    // it does not answer
    poll_as_it_is(&bench, &mut polls, &clock, 0).await;
    assert!(bench.server.sent().await.is_empty());
    // its snapshot is two hours old
    *bench.directory.lock().unwrap() = Some(directory(at(-119)).to_string());
    poll_as_it_is(&bench, &mut polls, &clock, 1).await;
    assert!(bench.server.sent().await.is_empty());
    // not complete; another schema; the view without Matrix accounts
    let broken = |change: &dyn Fn(&mut Value)| {
        let mut body = directory(at(2));
        change(&mut body);
        Some(body.to_string())
    };
    for body in [
        broken(&|body| body["complete"] = json!(false)),
        broken(&|body| body["schema"] = json!(2)),
        broken(&|body| {
            body["people"][1].as_object_mut().unwrap().remove("matrix");
        }),
    ] {
        *bench.directory.lock().unwrap() = body;
        poll_as_it_is(&bench, &mut polls, &clock, 2).await;
        assert!(bench.server.sent().await.is_empty());
    }
    assert!(bench.saved().get("resident_notices").is_none());
    // readable again: Ben gets his; who is not active or not in it gets nothing
    poll(&bench, &mut polls, &clock, 3).await;
    poll(&bench, &mut polls, &clock, 4).await;
    assert_eq!(sent_to(&bench, BEN).await, [post(NOTICE)]);
    assert!(bench
        .server
        .sent()
        .await
        .iter()
        .all(|sent| sent.room == BEN));
    assert!(bench.server.requests_to("/createRoom").await.is_empty());
}
