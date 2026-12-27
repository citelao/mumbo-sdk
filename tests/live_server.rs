//! Integration tests against a real Mumble server.
//!
//! They need a server so they're `#[ignore]`d by default. Start one with
//! `podman compose -f dev/mumble-server/compose.yaml up -d` (or `docker compose`),
//! then run `cargo test --test live_server -- --ignored`.
//!
//! Tests run in parallel against the one server, all in its root channel, so
//! each must ignore what other tests' users do: e.g. match on its own users'
//! sessions and on unique message text.
//!
//! Environment vars:
//!
//! - `MUMBLE_SERVER` (default: `localhost`)
//! - `MUMBLE_PORT` (default `64738`)
//! - `MUMBLE_PASSWORD` (default: `test`)
//! - `MUMBLE_SUPERUSER_PASSWORD` (default: `superuser`)

use mumbo_sdk::ServerToClientMessage;
use mumbo_sdk::client::{Connection, ConnectionOptions, SelfDeafStatus, SelfMuteStatus, connect};
use mumbo_sdk::raw::permission_denied::DenyType;
use mumbo_sdk::state::{ConnectionStatus, MumbleEvent, MumbleState, Removal, TextMessage};
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;
use tokio::sync::broadcast::error::RecvError;
use tokio::time::timeout;

/// Long enough for a slow CI runner, short enough that a missing message
/// fails fast.
const TIMEOUT: Duration = Duration::from_secs(5);

/// A `Connection` that disconnects when dropped, even if the test panics.
struct TestConnection(Connection);

impl Deref for TestConnection {
    type Target = Connection;
    fn deref(&self) -> &Connection {
        &self.0
    }
}

impl DerefMut for TestConnection {
    fn deref_mut(&mut self) -> &mut Connection {
        &mut self.0
    }
}

impl Drop for TestConnection {
    fn drop(&mut self) {
        self.0.client.disconnect();
    }
}

fn connection_options(username: String, password: String) -> ConnectionOptions {
    // Defaults match dev/mumble-server/compose.yaml.
    ConnectionOptions {
        server: std::env::var("MUMBLE_SERVER").unwrap_or("localhost".into()),
        port: Some(
            std::env::var("MUMBLE_PORT")
                .map(|p| p.parse().expect("MUMBLE_PORT must be a port number"))
                .unwrap_or(64738),
        ),
        password: Some(password),
        username: Some(username),
        client_release: None,
    }
}

/// Joins as the server's admin, who can kick. There is only one, and joining
/// again kicks the earlier session, so only one test may use it.
async fn join_as_admin() -> TestConnection {
    let password = std::env::var("MUMBLE_SUPERUSER_PASSWORD").unwrap_or("superuser".into());
    TestConnection(
        connect(connection_options("SuperUser".into(), password))
            .await
            .unwrap_or_else(|e| panic!("SuperUser couldn't connect: {e}")),
    )
}

/// Waits for an event matching `check`.
async fn until_event<T>(
    connection: &mut Connection,
    waiting_for: &str,
    mut check: impl FnMut(MumbleEvent) -> Option<T>,
) -> T {
    let found = timeout(TIMEOUT, async {
        loop {
            let event = connection
                .events
                .recv()
                .await
                .expect("the connection closed");
            if let Some(found) = check(event) {
                return found;
            }
        }
    })
    .await;
    found.unwrap_or_else(|_| panic!("timed out waiting for {waiting_for}"))
}

/// Joins the server as a new user. `role` only makes the name readable in the
/// server's logs.
async fn join(role: &str) -> TestConnection {
    // Unique names: a duplicate name kicks the earlier session.
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let username = format!(
        "sdk-test-{role}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    let password = std::env::var("MUMBLE_PASSWORD").unwrap_or("test".into());
    let options = connection_options(username.clone(), password);
    TestConnection(
        connect(options)
            .await
            .unwrap_or_else(|e| panic!("{username} couldn't connect: {e}")),
    )
}

fn my_session(connection: &Connection) -> u32 {
    let state = connection.client.state();
    let state = state.lock().unwrap();
    state
        .current_user_session
        .expect("connected, so we have a session")
}

/// Waits until `check` finds what it's looking for in `connection`'s state,
/// re-checking each time the state changes.
async fn until<T>(
    connection: &mut Connection,
    waiting_for: &str,
    mut check: impl FnMut(&MumbleState) -> Option<T>,
) -> T {
    let state = connection.client.state();
    let found = timeout(TIMEOUT, async {
        loop {
            if let Some(found) = check(&state.lock().unwrap()) {
                return found;
            }
            connection
                .events
                .recv()
                .await
                .expect("the connection closed");
        }
    })
    .await;
    found.unwrap_or_else(|_| panic!("timed out waiting for {waiting_for}"))
}

/// Waits for a message from the server matching `check`, e.g. one the state
/// doesn't keep, like `PermissionDenied`.
async fn until_message<T>(
    connection: &mut Connection,
    waiting_for: &str,
    mut check: impl FnMut(ServerToClientMessage) -> Option<T>,
) -> T {
    let found = timeout(TIMEOUT, async {
        loop {
            match connection.debug.recv().await {
                Ok(message) => {
                    if let Some(found) = check(message) {
                        return found;
                    }
                }
                // Audio from other tests can fill the buffer; what we want is
                // still to come, since we only drop what's already arrived.
                Err(RecvError::Lagged(_)) => {}
                Err(RecvError::Closed) => panic!("the connection closed"),
            }
        }
    })
    .await;
    found.unwrap_or_else(|_| panic!("timed out waiting for {waiting_for}"))
}

/// Text no other test (or run) will send.
fn unique_text(label: &str) -> String {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    format!(
        "{label} {}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

fn received(state: &MumbleState, from: u32, content: &str) -> bool {
    state.chat_messages().iter().any(|m| {
        matches!(m, TextMessage::ChatTextMessage(m) if m.actor == Some(from) && m.content == content)
    })
}

#[tokio::test]
#[ignore = "needs a live Mumble server; see the top of this file"]
async fn connecting_syncs_the_server_state() {
    let mut me = join("syncer").await;

    let state = me.client.state();
    {
        let state = state.lock().unwrap();
        assert_eq!(state.connection_status(), &ConnectionStatus::Connected);
        let user = state.current_user().expect("we're in the user list");
        assert!(user.name.starts_with("sdk-test-syncer-"), "{user:?}");
        assert!(user.is_me);
        assert!(
            state.channels.contains_key(&user.channel_id),
            "we're in a channel we know about: {state:?}"
        );
        assert!(state.channels.contains_key(&0), "the root channel exists");
    }

    // The server sends its config just after the handshake.
    until(&mut me, "the server's message limits", |s| {
        s.message_length.zip(s.image_message_length)
    })
    .await;
}

#[tokio::test]
#[ignore = "needs a live Mumble server; see the top of this file"]
async fn users_see_each_other_join_and_leave() {
    let mut stayer = join("stayer").await;
    let leaver = join("leaver").await;
    let leaver_session = my_session(&leaver);

    until_event(&mut stayer, "the other user to join", |e| match e {
        MumbleEvent::UserJoined { user } if user.session == leaver_session => Some(()),
        _ => None,
    })
    .await;

    // Dropping disconnects.
    drop(leaver);

    let removal = until_event(&mut stayer, "the other user to leave", |e| match e {
        MumbleEvent::UserLeft { user, removal } if user.session == leaver_session => Some(removal),
        _ => None,
    })
    .await;
    assert_eq!(removal, None, "they left by themselves");
    assert!(
        !stayer
            .client
            .state()
            .lock()
            .unwrap()
            .users
            .contains_key(&leaver_session)
    );
}

#[tokio::test]
#[ignore = "needs a live Mumble server; see the top of this file"]
async fn users_already_on_the_server_have_not_joined() {
    let earlier = join("earlier").await;
    let earlier_session = my_session(&earlier);
    let mut later = join("later").await;

    assert!(
        later
            .client
            .state()
            .lock()
            .unwrap()
            .users
            .contains_key(&earlier_session),
        "the earlier user was listed in the handshake"
    );

    // Something to wait for that comes after the handshake.
    let text = unique_text("after the handshake");
    earlier
        .client
        .send_channel_message(text.clone(), Some(0))
        .unwrap();
    let state = later.client.state();
    until_event(&mut later, "the message", |e| match e {
        MumbleEvent::UserJoined { user } if user.session == earlier_session => {
            panic!("{user:?} was already here")
        }
        MumbleEvent::ChatMessage => {
            received(&state.lock().unwrap(), earlier_session, &text).then_some(())
        }
        _ => None,
    })
    .await;
}

/// Kicks `victim` as `admin` and returns how `watcher` saw them removed.
async fn kick_and_watch(
    admin: &TestConnection,
    watcher: &mut TestConnection,
    victim: &TestConnection,
    reason: Option<&str>,
) -> Option<Removal> {
    let victim_session = my_session(victim);
    admin
        .client
        .kick(victim_session, reason.map(str::to_string))
        .unwrap();
    let removal = until_event(watcher, "the kicked user to leave", |e| match e {
        MumbleEvent::UserLeft { user, removal } if user.session == victim_session => Some(removal),
        _ => None,
    })
    .await;
    // Murmur removes a kicked user a second time once their connection closes.
    until_message(watcher, "the second removal", |m| match m {
        ServerToClientMessage::UserRemove(m)
            if m.session == victim_session && m.actor.is_none() =>
        {
            Some(())
        }
        _ => None,
    })
    .await;
    removal
}

// The only test that may use `join_as_admin`.
#[tokio::test]
#[ignore = "needs a live Mumble server; see the top of this file"]
async fn kicked_users_are_reported_to_others() {
    let admin = join_as_admin().await;
    let admin_session = my_session(&admin);
    let mut watcher = join("kick-watcher").await;

    let victim = join("kicked-with-reason").await;
    let removal = kick_and_watch(&admin, &mut watcher, &victim, Some("go away")).await;
    assert_eq!(
        removal,
        Some(Removal {
            actor: Some(admin_session),
            reason: Some("go away".into()),
            banned: false,
        })
    );

    let victim = join("kicked-without-reason").await;
    let removal = kick_and_watch(&admin, &mut watcher, &victim, None).await;
    assert_eq!(
        removal,
        Some(Removal {
            actor: Some(admin_session),
            reason: None,
            banned: false,
        })
    );

    // The second removals have arrived, but are expected, so aren't errors.
    let text = unique_text("after the kicks");
    admin.client.send_channel_message(text, Some(0)).unwrap();
    until_event(&mut watcher, "the message after the kicks", |e| match e {
        MumbleEvent::MessageError { reason } => panic!("{reason}"),
        MumbleEvent::ChatMessage => Some(()),
        _ => None,
    })
    .await;
}

#[tokio::test]
#[ignore = "needs a live Mumble server; see the top of this file"]
async fn channel_messages_reach_other_users() {
    let sender = join("sender").await;
    let mut listener = join("listener").await;
    let sender_session = my_session(&sender);

    let text = unique_text("hello, channel");
    sender
        .client
        .send_channel_message(text.clone(), None)
        .unwrap();
    until(&mut listener, "the channel message", |s| {
        received(s, sender_session, &text).then_some(())
    })
    .await;
}

#[tokio::test]
#[ignore = "needs a live Mumble server; see the top of this file"]
async fn direct_messages_reach_only_their_recipient() {
    let sender = join("dm-sender").await;
    let mut recipient = join("dm-recipient").await;
    let mut bystander = join("dm-bystander").await;
    let sender_session = my_session(&sender);

    let secret = unique_text("psst");
    sender
        .client
        .send_user_message(secret.clone(), vec![my_session(&recipient)])
        .unwrap();
    // The server relays one sender's messages in order, so once the bystander
    // has this later one, it would already have the DM if it was sent there.
    let after = unique_text("sent after the DM");
    sender
        .client
        .send_channel_message(after.clone(), None)
        .unwrap();

    until(&mut recipient, "the DM", |s| {
        received(s, sender_session, &secret).then_some(())
    })
    .await;
    until(&mut bystander, "the channel message", |s| {
        received(s, sender_session, &after).then_some(())
    })
    .await;
    let state = bystander.client.state();
    assert!(!received(&state.lock().unwrap(), sender_session, &secret));
}

#[tokio::test]
#[ignore = "needs a live Mumble server; see the top of this file"]
async fn self_mute_is_confirmed_and_seen_by_others() {
    let mut muter = join("muter").await;
    let mut listener = join("mute-listener").await;
    let muter_session = my_session(&muter);

    muter.client.set_self_mute(true).unwrap();
    assert_eq!(muter.client.self_mute_status(), SelfMuteStatus::Muting);
    until(&mut muter, "the server to confirm the mute", |s| {
        s.current_user()?.self_mute.then_some(())
    })
    .await;
    assert_eq!(muter.client.self_mute_status(), SelfMuteStatus::Muted);
    until(&mut listener, "the other user to see the mute", |s| {
        s.users.get(&muter_session)?.self_mute.then_some(())
    })
    .await;

    muter.client.set_self_mute(false).unwrap();
    assert_eq!(muter.client.self_mute_status(), SelfMuteStatus::Unmuting);
    until(&mut muter, "the server to confirm the unmute", |s| {
        (!s.current_user()?.self_mute).then_some(())
    })
    .await;
    assert_eq!(muter.client.self_mute_status(), SelfMuteStatus::Unmuted);
    until(&mut listener, "the other user to see the unmute", |s| {
        (!s.users.get(&muter_session)?.self_mute).then_some(())
    })
    .await;
}

/// Murmur treats deafening as muting too, and reports both to everyone.
#[tokio::test]
#[ignore = "needs a live Mumble server; see the top of this file"]
async fn self_deafen_also_mutes_and_is_seen_by_others() {
    let mut deafener = join("deafener").await;
    let mut listener = join("deafen-listener").await;
    let deafener_session = my_session(&deafener);

    deafener.client.set_self_deaf(true).unwrap();
    assert!(deafener.client.is_self_deafened());
    assert_eq!(
        deafener.client.self_deaf_status(),
        SelfDeafStatus::Deafening
    );
    assert_eq!(deafener.client.self_mute_status(), SelfMuteStatus::Muting);
    until(&mut deafener, "the server to confirm the deafen", |s| {
        let me = s.current_user()?;
        (me.self_deaf && me.self_mute).then_some(())
    })
    .await;
    assert_eq!(deafener.client.self_deaf_status(), SelfDeafStatus::Deafened);
    assert_eq!(deafener.client.self_mute_status(), SelfMuteStatus::Muted);
    until(&mut listener, "the other user to see the deafen", |s| {
        let user = s.users.get(&deafener_session)?;
        (user.self_deaf && user.self_mute).then_some(())
    })
    .await;

    deafener.client.set_self_deaf(false).unwrap();
    assert_eq!(
        deafener.client.self_deaf_status(),
        SelfDeafStatus::Undeafening
    );
    until(&mut deafener, "the server to confirm the undeafen", |s| {
        (!s.current_user()?.self_deaf).then_some(())
    })
    .await;
    assert_eq!(
        deafener.client.self_deaf_status(),
        SelfDeafStatus::Undeafened
    );
}

/// When we join, Murmur lists deafened users as deafened only, leaving out
/// the mute it implies:
/// https://github.com/mumble-voip/mumble/blob/v1.5.735/src/murmur/Messages.cpp#L512-L515
#[tokio::test]
#[ignore = "needs a live Mumble server; see the top of this file"]
async fn users_deafened_before_we_join_are_muted_too() {
    let mut deafener = join("early-deafener").await;
    let deafener_session = my_session(&deafener);
    deafener.client.set_self_deaf(true).unwrap();
    until(&mut deafener, "the server to confirm the deafen", |s| {
        s.current_user()?.self_deaf.then_some(())
    })
    .await;

    let joiner = join("late-joiner").await;
    let state = joiner.client.state();
    let user = state.lock().unwrap().users[&deafener_session].clone();
    assert!(user.self_deaf, "{user:?}");
    assert!(user.self_mute, "deafened users are muted too: {user:?}");
}

#[tokio::test]
#[ignore = "needs a live Mumble server; see the top of this file"]
async fn deafened_users_hear_no_voice() {
    let talker = join("deafened-talker").await;
    let mut listener = join("deafened-listener").await;
    let mut witness = join("deafened-witness").await;
    let talker_session = my_session(&talker);

    listener.client.set_self_deaf(true).unwrap();
    until(&mut listener, "the server to confirm the deafen", |s| {
        s.current_user()?.self_deaf.then_some(())
    })
    .await;
    talker.client.send_audio(&fake_opus(1), 0, false).unwrap();

    // Voice (over UDP) and our undeafen (over TCP) are handled on different
    // server threads, so undeafening now could beat the first packet. Once
    // the witness has it, the server has already routed it past us.
    let first = next_packet_from(&mut witness, talker_session).await;
    assert_eq!(first.opus_data, fake_opus(1));

    // Packets are relayed in order, so if the server had sent us the first
    // one, it would arrive before this.
    listener.client.set_self_deaf(false).unwrap();
    until(&mut listener, "the server to confirm the undeafen", |s| {
        (!s.current_user()?.self_deaf).then_some(())
    })
    .await;
    talker.client.send_audio(&fake_opus(2), 1, false).unwrap();
    let next = next_packet_from(&mut listener, talker_session).await;
    assert_eq!(next.opus_data, fake_opus(2));
}

/// Murmur undeafens anyone who unmutes, so our own record must follow.
#[tokio::test]
#[ignore = "needs a live Mumble server; see the top of this file"]
async fn unmuting_also_undeafens() {
    let mut me = join("unmute-undeafener").await;

    me.client.set_self_deaf(true).unwrap();
    until(&mut me, "the server to confirm the deafen", |s| {
        s.current_user()?.self_deaf.then_some(())
    })
    .await;

    me.client.set_self_mute(false).unwrap();
    assert!(!me.client.is_self_deafened());
    until(
        &mut me,
        "the server to confirm the unmute and undeafen",
        |s| {
            let me = s.current_user()?;
            (!me.self_deaf && !me.self_mute).then_some(())
        },
    )
    .await;
}

/// Like the official client, undeafening restores the mute from before.
async fn check_undeafening_restores_mute(role: &str, muted_before: bool) {
    let mut me = join(role).await;
    if muted_before {
        me.client.set_self_mute(true).unwrap();
    }
    me.client.set_self_deaf(true).unwrap();
    until(&mut me, "the server to confirm the deafen", |s| {
        s.current_user()?.self_deaf.then_some(())
    })
    .await;

    me.client.set_self_deaf(false).unwrap();
    assert_eq!(me.client.is_self_muted(), muted_before);
    until(&mut me, "the server to confirm the undeafen", |s| {
        let me = s.current_user()?;
        (!me.self_deaf && me.self_mute == muted_before).then_some(())
    })
    .await;
}

// Murmur silently drops our own `UserState` changes past a burst of 5 (then
// 1/s), so each case gets a fresh user rather than toggling one repeatedly.
#[tokio::test]
#[ignore = "needs a live Mumble server; see the top of this file"]
async fn undeafening_unmutes_if_we_were_unmuted_before() {
    check_undeafening_restores_mute("undeafen-unmuter", false).await;
}

#[tokio::test]
#[ignore = "needs a live Mumble server; see the top of this file"]
async fn undeafening_stays_muted_if_we_were_muted_before() {
    check_undeafening_restores_mute("undeafen-muter", true).await;
}

/// Receives the next voice packet `sender` sent to `listener`.
async fn next_packet_from(listener: &mut Connection, sender: u32) -> mumbo_sdk::raw_udp::Audio {
    let packet = timeout(TIMEOUT, async {
        loop {
            let packet = listener.audio.recv().await.expect("the connection closed");
            if packet.sender_session == sender {
                return packet;
            }
        }
    })
    .await;
    packet.expect("timed out waiting for a voice packet")
}

/// The server relays Opus packets without decoding them, so any bytes will do.
fn fake_opus(i: u8) -> Vec<u8> {
    vec![i; 20]
}

#[tokio::test]
#[ignore = "needs a live Mumble server; see the top of this file"]
async fn voice_reaches_other_users_in_the_channel() {
    let talker = join("talker").await;
    let mut listener = join("voice-listener").await;
    let talker_session = my_session(&talker);

    for i in 0..3 {
        talker
            .client
            .send_audio(&fake_opus(i), i.into(), false)
            .unwrap();
    }
    for i in 0..3 {
        let packet = next_packet_from(&mut listener, talker_session).await;
        assert_eq!(packet.opus_data, fake_opus(i));
        assert_eq!(packet.frame_number, u64::from(i));
        assert!(!packet.is_terminator);
    }
    until(&mut listener, "the talker to be speaking", |s| {
        s.users.get(&talker_session)?.is_speaking.then_some(())
    })
    .await;

    talker.client.send_audio(&fake_opus(3), 3, true).unwrap();
    let last = next_packet_from(&mut listener, talker_session).await;
    assert!(last.is_terminator);
    until(&mut listener, "the talker to stop speaking", |s| {
        (!s.users.get(&talker_session)?.is_speaking).then_some(())
    })
    .await;
}

/// Voice starts on the TCP tunnel and moves to UDP once a ping has made the
/// round trip, which proves the keys and encryption work in both directions.
#[tokio::test]
#[ignore = "needs a live Mumble server; see the top of this file"]
async fn voice_moves_to_udp() {
    let talker = join("udp-talker").await;
    let mut listener = join("udp-listener").await;
    let talker_session = my_session(&talker);

    timeout(TIMEOUT, async {
        while !(talker.client.is_voice_over_udp() && listener.client.is_voice_over_udp()) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "timed out waiting for voice over UDP: talker {}, listener {}",
            talker.client.is_voice_over_udp(),
            listener.client.is_voice_over_udp()
        )
    });

    for i in 0..3 {
        talker
            .client
            .send_audio(&fake_opus(i), i.into(), i == 2)
            .unwrap();
    }
    for i in 0..3 {
        let packet = next_packet_from(&mut listener, talker_session).await;
        assert_eq!(packet.opus_data, fake_opus(i));
    }
    assert!(talker.client.is_voice_over_udp());
    assert!(listener.client.is_voice_over_udp());
}

#[tokio::test]
#[ignore = "needs a live Mumble server; see the top of this file"]
async fn muted_users_send_no_voice() {
    let mut talker = join("muted-talker").await;
    let mut listener = join("muted-listener").await;
    let talker_session = my_session(&talker);

    talker.client.set_self_mute(true).unwrap();
    until(&mut talker, "the server to confirm the mute", |s| {
        s.current_user()?.self_mute.then_some(())
    })
    .await;
    talker.client.send_audio(&fake_opus(1), 0, false).unwrap();

    // Packets are relayed in order, so if the muted one had been sent, it
    // would arrive before this.
    talker.client.set_self_mute(false).unwrap();
    // The unmute travels over TCP and voice over UDP, so voice packets sent
    // just after the unmute might still be dropped by the server.
    until(&mut talker, "the server to confirm the unmute", |s| {
        (!s.current_user()?.self_mute).then_some(())
    })
    .await;
    talker.client.send_audio(&fake_opus(2), 2, false).unwrap();
    let next = next_packet_from(&mut listener, talker_session).await;
    assert_eq!(next.opus_data, fake_opus(2));
}

/// Murmur drops even the terminator packet of a muted user. `state.rs` relies
/// on this to decide when to stop showing a muted user as speaking.
#[tokio::test]
#[ignore = "needs a live Mumble server; see the top of this file"]
async fn muted_users_terminator_packets_are_dropped() {
    let mut talker = join("terminator-talker").await;
    let mut listener = join("terminator-listener").await;
    let talker_session = my_session(&talker);

    talker.client.send_audio(&fake_opus(1), 0, false).unwrap();
    let first = next_packet_from(&mut listener, talker_session).await;
    assert_eq!(first.opus_data, fake_opus(1));

    talker.client.set_self_mute(true).unwrap();
    until(&mut talker, "the server to confirm the mute", |s| {
        s.current_user()?.self_mute.then_some(())
    })
    .await;
    talker.client.send_audio(&fake_opus(2), 1, true).unwrap();

    // Packets are relayed in order, so if the terminator had been sent, it
    // would arrive before this.
    talker.client.set_self_mute(false).unwrap();
    until(&mut talker, "the server to confirm the unmute", |s| {
        (!s.current_user()?.self_mute).then_some(())
    })
    .await;
    talker.client.send_audio(&fake_opus(3), 2, false).unwrap();
    let next = next_packet_from(&mut listener, talker_session).await;
    assert_eq!(next.opus_data, fake_opus(3));
}

/// Murmur drops all voice from a muted user, including the packet that ends
/// their burst, so listeners must stop showing them as speaking anyway.
#[tokio::test]
#[ignore = "needs a live Mumble server; see the top of this file"]
async fn muting_mid_burst_stops_listeners_seeing_the_talker_speak() {
    let talker = join("mid-burst-talker").await;
    let mut listener = join("mid-burst-listener").await;
    let talker_session = my_session(&talker);

    talker.client.send_audio(&fake_opus(1), 0, false).unwrap();
    until(&mut listener, "the talker to be speaking", |s| {
        s.users.get(&talker_session)?.is_speaking.then_some(())
    })
    .await;

    talker.client.set_self_mute(true).unwrap();
    talker.client.send_audio(&fake_opus(2), 2, true).unwrap();
    until(&mut listener, "the talker to stop speaking", |s| {
        (!s.users.get(&talker_session)?.is_speaking).then_some(())
    })
    .await;
}

/// Once deafened, we won't receive the talker's terminator, so we must stop
/// showing them as speaking anyway.
#[tokio::test]
#[ignore = "needs a live Mumble server; see the top of this file"]
async fn deafening_mid_speech_stops_showing_the_talker_as_speaking() {
    let talker = join("talker").await;
    let mut listener = join("listener").await;
    let talker_session = my_session(&talker);

    talker.client.send_audio(&fake_opus(0), 0, false).unwrap();
    until(&mut listener, "the talker to be speaking", |s| {
        s.users.get(&talker_session)?.is_speaking.then_some(())
    })
    .await;

    listener.client.set_self_deaf(true).unwrap();
    until(&mut listener, "the talker to stop speaking", |s| {
        (!s.users.get(&talker_session)?.is_speaking).then_some(())
    })
    .await;
}

/// Murmur re-parses messages over `message_length` as XML, to measure them
/// without their images, and rejects them if that fails. See
/// `MumbleClient::send_channel_message`.
#[tokio::test]
#[ignore = "needs a live Mumble server; see the top of this file"]
async fn long_messages_must_be_well_formed_xml() {
    let mut sender = join("xml-sender").await;
    let mut listener = join("xml-listener").await;
    let sender_session = my_session(&sender);

    let limit = until(&mut sender, "the server's message limit", |s| {
        s.message_length
    })
    .await;
    // The server doesn't decode the image, so any base64 will do.
    let image = format!("data:image/png;base64,{}", "A".repeat(limit as usize));
    let label = unique_text("an image");

    let malformed = format!(r#"{label}<br><img src="{image}">"#);
    sender.client.send_channel_message(malformed, None).unwrap();
    until_message(
        &mut sender,
        "the malformed message to be denied",
        |m| match m {
            ServerToClientMessage::PermissionDenied(denied) => {
                (denied.r#type() == DenyType::TextTooLong).then_some(())
            }
            _ => None,
        },
    )
    .await;

    let well_formed = format!(r#"{label}<br /><img src="{image}" />"#);
    sender
        .client
        .send_channel_message(well_formed.clone(), None)
        .unwrap();
    until(&mut listener, "the well-formed message", |s| {
        received(s, sender_session, &well_formed).then_some(())
    })
    .await;
}
