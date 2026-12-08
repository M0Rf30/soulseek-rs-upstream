//! What a subscriber hears, as the client's state changes underneath it.

use super::*;
use crate::client::ClientEvent;
use crate::types::UploadInfo;

fn drain(events: &Receiver<ClientEvent>) -> Vec<ClientEvent> {
    events.try_iter().collect()
}

#[test]
fn private_messages_and_room_events_are_pushed_and_still_polled() {
    let client = Client::new("me", "pw");
    let events = client.subscribe();
    {
        let mut ctx = client.context.write().unwrap();
        ctx.push_private_message(UserMessage::new(
            7,
            0,
            "alice".to_string(),
            "hi".to_string(),
            true,
        ));
        ctx.apply_room_event(RoomEvent::TickerAdded {
            room: "lounge".to_string(),
            username: "bob".to_string(),
            ticker: "brb".to_string(),
        });
    }

    let heard = drain(&events);
    assert!(matches!(
        &heard[0],
        ClientEvent::PrivateMessage(m) if m.id() == 7 && m.message() == "hi"
    ));
    assert!(matches!(
        &heard[1],
        ClientEvent::Room(RoomEvent::TickerAdded { ticker, .. }) if ticker == "brb"
    ));
    let mut ctx = client.context.write().unwrap();
    assert_eq!(ctx.take_private_messages().len(), 1);
    assert_eq!(ctx.take_room_events().len(), 1);
}

#[test]
fn user_status_and_stats_are_pushed_only_for_users_we_follow() {
    let mut ctx = ClientContext::new();
    let events = ctx.events.subscribe();
    ctx.apply_user_status("stranger".to_string(), 2, false);
    assert!(drain(&events).is_empty());

    ctx.expect_user_info("alice");
    ctx.apply_user_status("alice".to_string(), 1, true);
    ctx.apply_user_stats("alice".to_string(), 10, 20, 30);
    let heard = drain(&events);
    assert!(matches!(
        &heard[0],
        ClientEvent::UserStatus { username, presence }
            if username == "alice"
                && presence.status == crate::types::UserStatus::Away
                && presence.privileged
    ));
    assert!(matches!(
        &heard[1],
        ClientEvent::UserStats { stats, .. } if stats.shared_files == 20
    ));
}

#[test]
fn a_watch_reply_announces_status_and_statistics() {
    let mut ctx = ClientContext::new();
    let events = ctx.events.subscribe();
    ctx.add_watched_user("alice");
    ctx.apply_watched_user(
        "alice".to_string(),
        true,
        Some(2),
        Some(1024),
        Some(20),
        Some(3),
    );
    let heard = drain(&events);
    assert_eq!(heard.len(), 2);
    assert!(matches!(heard[0], ClientEvent::UserStatus { .. }));
    assert!(matches!(heard[1], ClientEvent::UserStats { .. }));
}

#[test]
fn download_state_changes_are_pushed_in_order() {
    let mut ctx = ClientContext::new();
    let events = ctx.events.subscribe();
    let (sender, _status) = mpsc::channel();
    ctx.add_download(download(
        "bob",
        "a.mp3",
        1,
        DownloadStatus::Queued,
        sender,
    ));

    ctx.downloads.update_queue_position("bob", "a.mp3", 3);
    ctx.downloads.claim_for_peer(1, "bob").unwrap();
    ctx.downloads.update_status(
        "bob",
        1,
        DownloadStatus::InProgress {
            bytes_downloaded: 50,
            total_bytes: 100,
            speed_bytes_per_sec: 9.0,
        },
    );
    ctx.downloads
        .update_status("bob", 1, DownloadStatus::Completed);

    let steps: Vec<String> = drain(&events)
        .into_iter()
        .map(|event| match event {
            ClientEvent::Download { status, .. } => match status {
                DownloadStatus::Queued => "queued".to_string(),
                DownloadStatus::InProgress {
                    bytes_downloaded, ..
                } => format!("in-progress {bytes_downloaded}"),
                DownloadStatus::Completed => "completed".to_string(),
                other => format!("{other:?}"),
            },
            ClientEvent::DownloadQueuePosition { place, .. } => {
                format!("place {place}")
            }
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(
        steps,
        [
            "queued",
            "place 3",
            "in-progress 0",
            "in-progress 50",
            "completed"
        ]
    );
}

#[test]
fn failing_and_cancelling_queued_downloads_are_pushed() {
    let mut ctx = ClientContext::new();
    let (sender, _status) = mpsc::channel();
    ctx.add_download(download(
        "bob",
        "a.mp3",
        1,
        DownloadStatus::Queued,
        sender.clone(),
    ));
    ctx.add_download(download(
        "bob",
        "b.mp3",
        2,
        DownloadStatus::Queued,
        sender.clone(),
    ));
    ctx.add_download(download(
        "amy",
        "c.mp3",
        3,
        DownloadStatus::Queued,
        sender,
    ));
    let events = ctx.events.subscribe();

    ctx.downloads.cancel_by_file("amy", "c.mp3");
    ctx.downloads.fail_queued("bob", "gone");
    let heard = drain(&events);
    assert_eq!(heard.len(), 3);
    assert!(matches!(
        &heard[0],
        ClientEvent::Download { status: DownloadStatus::Cancelled, filename, .. }
            if filename == "c.mp3"
    ));
    assert!(heard[1..].iter().all(|event| matches!(
        event,
        ClientEvent::Download { status: DownloadStatus::Failed(Some(reason)), .. }
            if reason == "gone"
    )));
}

#[test]
fn queued_and_cancelled_uploads_are_pushed() {
    let mut ctx = ClientContext::new();
    let events = ctx.events.subscribe();
    ctx.enqueue_upload("bob", "music\\a.mp3", "/tmp/a.mp3".into(), 10, 0);
    ctx.upload_slots = 0;
    let _ = ctx.pump_uploads(|| 1);
    ctx.cancel_upload("bob", "music\\a.mp3");

    let statuses: Vec<UploadStatus> = drain(&events)
        .into_iter()
        .map(|event| match event {
            ClientEvent::Upload(UploadInfo { status, .. }) => status,
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(statuses, [UploadStatus::Queued(1), UploadStatus::Cancelled]);
}

#[test]
fn a_search_response_is_pushed_once_and_a_full_search_goes_quiet() {
    let mut ctx = ClientContext::new();
    ctx.register_search("aphex", 1);
    let events = ctx.events.subscribe();
    let ClientContext {
        searches,
        events: hub,
        ..
    } = &mut ctx;
    // The dispatch loop's step, as it runs there.
    let search = searches.get_mut("aphex").unwrap();
    for _ in 0..crate::types::MAX_SEARCH_RESPONSES + 5 {
        if search.accept(peer_files(1)) {
            hub.emit(|| ClientEvent::SearchResponse {
                query: "aphex".to_string(),
                result: peer_files(1),
            });
        }
    }
    assert_eq!(drain(&events).len(), crate::types::MAX_SEARCH_RESPONSES);
}

#[test]
fn an_answer_nobody_asked_for_is_not_announced() {
    let mut ctx = ClientContext::new();
    let events = ctx.events.subscribe();
    ctx.store_browse_result("eve".to_string(), crate::SharesListing::default());
    ctx.store_folder_contents("eve".to_string(), "x".to_string(), Vec::new());
    ctx.store_peer_info(
        "eve".to_string(),
        crate::message::peer::PeerInfo::default(),
    );
    assert!(drain(&events).is_empty());

    ctx.mark_browse_pending("amy");
    ctx.expect_folder_contents("amy", "music");
    ctx.expect_peer_info("amy");
    ctx.store_browse_result("amy".to_string(), crate::SharesListing::default());
    ctx.store_folder_contents(
        "amy".to_string(),
        "music".to_string(),
        Vec::new(),
    );
    ctx.store_peer_info(
        "amy".to_string(),
        crate::message::peer::PeerInfo::default(),
    );
    let heard = drain(&events);
    assert!(matches!(heard[0], ClientEvent::Browse { .. }));
    assert!(matches!(heard[1], ClientEvent::FolderContents { .. }));
    assert!(matches!(heard[2], ClientEvent::PeerInfo { .. }));
}

#[test]
fn losing_the_session_is_pushed_once() {
    let client = Client::new("me", "pw");
    let events = client.subscribe();
    client.session.record(SessionLoss::Displaced);
    client.session.record(SessionLoss::Disconnected);
    let heard = drain(&events);
    assert_eq!(heard.len(), 1, "the first loss is the one worth reporting");
    assert!(matches!(
        heard[0],
        ClientEvent::SessionLost(SessionLoss::Displaced)
    ));
}

#[test]
fn two_subscribers_each_hear_everything() {
    let client = Client::new("me", "pw");
    let first = client.subscribe();
    let second = client.subscribe();
    client.session.record(SessionLoss::Disconnected);
    assert_eq!(drain(&first).len(), 1);
    assert_eq!(drain(&second).len(), 1);
}
