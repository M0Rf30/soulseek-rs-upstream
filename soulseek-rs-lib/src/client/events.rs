//! Push notifications: everything the client learns, delivered as it happens.
//!
//! The `take_*` and `get_*` accessors stay for callers that poll. A caller
//! that would rather be told calls [`Client::subscribe`] and reads the
//! returned channel; each subscriber gets its own copy of every event.

use crate::actor::server_actor::UserMessage;
use crate::message::peer::{PeerInfo, SharedDirectory};
use crate::types::{
    DownloadStatus, RoomEvent, SearchResult, SessionLoss, UploadInfo,
    UserPresence, UserStats,
};
use crate::utils::lock::MutexExt;
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};

/// Something that happened to the client, in the order it was noticed.
///
/// Non-exhaustive: new protocol coverage adds variants.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum ClientEvent {
    /// A private message arrived.
    PrivateMessage(UserMessage),
    /// Something happened in the chat-room subsystem: the room list, a join
    /// or leave, a message, a ticker board or one ticker changing.
    Room(RoomEvent),
    /// The server reported a user's presence, for a user we watch or asked
    /// about.
    UserStatus {
        username: String,
        presence: UserPresence,
    },
    /// The server reported a user's sharing statistics, for a user we watch
    /// or asked about.
    UserStats { username: String, stats: UserStats },
    /// A peer answered one of our searches. Only responses the search kept
    /// are announced, so a search that has reached its limits goes quiet.
    SearchResponse { query: String, result: SearchResult },
    /// A download changed state or made progress.
    Download {
        username: String,
        filename: String,
        token: u32,
        status: DownloadStatus,
    },
    /// A peer told us where our queued download sits in its queue.
    DownloadQueuePosition {
        username: String,
        filename: String,
        place: u32,
    },
    /// An upload was queued, started, finished, failed or cancelled.
    Upload(UploadInfo),
    /// A peer we asked returned its shared-file listing.
    Browse {
        username: String,
        directories: Vec<SharedDirectory>,
        /// Folders the peer shows but keeps locked to us.
        locked_directories: Vec<SharedDirectory>,
    },
    /// A peer we asked returned one folder of its shares.
    FolderContents {
        username: String,
        folder: String,
        directories: Vec<SharedDirectory>,
    },
    /// A peer we asked said what it says about itself.
    PeerInfo { username: String, info: PeerInfo },
    /// The server session ended: no further events will come until the
    /// client connects again.
    SessionLost(SessionLoss),
}

/// The subscribers of one client, shared by everything that has news.
///
/// Channels are unbounded, so a subscriber that stops reading holds every
/// event since; dropping the receiver is how it unsubscribes, and the next
/// event after that forgets it.
#[derive(Clone, Default)]
pub struct EventHub {
    subscribers: Arc<Mutex<Vec<Sender<ClientEvent>>>>,
}

impl std::fmt::Debug for EventHub {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EventHub").finish_non_exhaustive()
    }
}

impl EventHub {
    pub fn subscribe(&self) -> Receiver<ClientEvent> {
        let (sender, receiver) = mpsc::channel();
        if let Ok(mut subscribers) = self.subscribers.lock_safe() {
            subscribers.push(sender);
        }
        receiver
    }

    /// Whether anybody is subscribed. Lets a caller skip building what it
    /// would only hand to [`Self::emit`] when it has to give up ownership
    /// first.
    pub fn is_listening(&self) -> bool {
        self.subscribers
            .lock_safe()
            .is_ok_and(|subscribers| !subscribers.is_empty())
    }

    /// Deliver the event `make` builds to every subscriber. `make` is not
    /// called when nobody listens, so a hot path costs a lock and a length
    /// check.
    pub fn emit(&self, make: impl FnOnce() -> ClientEvent) {
        let Ok(mut subscribers) = self.subscribers.lock_safe() else {
            return;
        };
        if subscribers.is_empty() {
            return;
        }
        let event = make();
        subscribers.retain(|subscriber| subscriber.send(event.clone()).is_ok());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(n: u32) -> ClientEvent {
        ClientEvent::PrivateMessage(UserMessage::new(
            n,
            0,
            "alice".to_string(),
            format!("hello {n}"),
            true,
        ))
    }

    #[test]
    fn every_subscriber_gets_every_event_in_order() {
        let hub = EventHub::default();
        let first = hub.subscribe();
        let second = hub.subscribe();
        hub.emit(|| message(1));
        hub.emit(|| message(2));

        for receiver in [&first, &second] {
            let ids: Vec<u32> = receiver
                .try_iter()
                .map(|event| match event {
                    ClientEvent::PrivateMessage(m) => m.id(),
                    other => panic!("unexpected {other:?}"),
                })
                .collect();
            assert_eq!(ids, [1, 2]);
        }
    }

    #[test]
    fn a_dropped_subscriber_is_forgotten_and_the_rest_carry_on() {
        let hub = EventHub::default();
        let gone = hub.subscribe();
        let kept = hub.subscribe();
        drop(gone);
        hub.emit(|| message(1));
        assert_eq!(hub.subscribers.lock().unwrap().len(), 1);
        assert!(kept.try_recv().is_ok());
    }

    #[test]
    fn nothing_is_built_when_nobody_listens() {
        let hub = EventHub::default();
        hub.emit(|| unreachable!("no subscriber, no event"));
        drop(hub.subscribe());
        hub.emit(|| message(1));
        hub.emit(|| unreachable!("the last subscriber is gone"));
    }
}
