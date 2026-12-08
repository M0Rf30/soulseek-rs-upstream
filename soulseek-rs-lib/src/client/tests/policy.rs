//! The application's say over who may queue what, and in which order the
//! queue is worked.

use super::*;
use crate::upload_policy::{
    QueueOrder, RefuseReason, UploadDecision, UploadPolicy,
};
use std::net::IpAddr;
use std::sync::Mutex;

/// One request as the policy saw it: user, address, path, size.
type Ask = (String, Option<IpAddr>, String, u64);

/// Asks seen by the policy, and what it answers by user name.
struct Scripted {
    seen: Mutex<Vec<Ask>>,
}

impl UploadPolicy for Scripted {
    fn decide(
        &self,
        user: &str,
        ip: Option<IpAddr>,
        virtual_path: &str,
        size: u64,
    ) -> UploadDecision {
        self.seen.lock().unwrap().push((
            user.to_string(),
            ip,
            virtual_path.to_string(),
            size,
        ));
        match user {
            "banned" => UploadDecision::Refuse(RefuseReason::Banned),
            "vip" => UploadDecision::Accept {
                priority: 5,
                group: None,
            },
            _ => UploadDecision::Accept {
                priority: 0,
                group: None,
            },
        }
    }
}

/// A running operations loop over a client sharing one 4-byte file, with no
/// free upload slot so that whatever is accepted stays in the queue.
struct Fixture {
    client: Client,
    ops: Sender<ClientOperation>,
    file: String,
    dir: std::path::PathBuf,
}

impl Fixture {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir()
            .join(format!("soulseek-policy-{label}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("song.mp3"), b"data").unwrap();
        let shares = Shares::scan(&dir).unwrap();
        let file = shares.files()[0].virtual_path.clone();

        let client = Client::new("me", "pw");
        {
            let mut ctx = client.context.write().unwrap();
            ctx.shares = Arc::new(shares);
            ctx.upload_slots = 0;
        }
        let (ops, ops_rx) = mpsc::channel();
        Client::listen_to_client_operations(
            ops_rx,
            client.context.clone(),
            "me".to_string(),
        );
        Self {
            client,
            ops,
            file,
            dir,
        }
    }

    /// Send a QueueUpload and wait until the loop has handled it.
    fn ask(&self, user: &str, file: &str, ip: Option<IpAddr>) {
        self.ops
            .send(ClientOperation::QueueUpload {
                requester_key: user.to_string(),
                filename: file.to_string(),
                transfer_token: None,
                ip,
            })
            .unwrap();
        self.ops.send(ClientOperation::OwnPrivileges(1)).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while self.client.own_privilege_seconds() != Some(1) {
            assert!(Instant::now() < deadline, "ops loop never caught up");
            thread::sleep(Duration::from_millis(5));
        }
        self.client.context.write().unwrap().own_privileges = None;
    }

    fn place(&self, user: &str) -> Option<u32> {
        self.client
            .context
            .read()
            .unwrap()
            .place_in_queue(user, &self.file)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[test]
fn the_policy_sees_the_user_address_path_and_size_and_can_refuse() {
    let fixture = Fixture::new("decide");
    let policy = Arc::new(Scripted {
        seen: Mutex::default(),
    });
    fixture.client.set_upload_policy(policy.clone());
    let ip: IpAddr = "10.1.2.3".parse().unwrap();

    fixture.ask("banned", &fixture.file, Some(ip));
    assert_eq!(fixture.place("banned"), None, "a refusal queues nothing");

    fixture.ask("plain", &fixture.file, None);
    assert_eq!(fixture.place("plain"), Some(1));

    let seen = policy.seen.lock().unwrap();
    assert_eq!(
        seen[0],
        ("banned".to_string(), Some(ip), fixture.file.clone(), 4)
    );
    assert_eq!(seen[1].1, None);
}

#[test]
fn a_file_that_is_not_shared_is_refused_without_asking_the_policy() {
    let fixture = Fixture::new("unshared");
    let policy = Arc::new(Scripted {
        seen: Mutex::default(),
    });
    fixture.client.set_upload_policy(policy.clone());
    fixture.ask("plain", "nope\\gone.mp3", None);
    assert!(policy.seen.lock().unwrap().is_empty());
}

#[test]
fn an_accepted_request_is_served_by_priority_before_arrival() {
    let fixture = Fixture::new("priority");
    fixture.client.set_upload_policy(Arc::new(Scripted {
        seen: Mutex::default(),
    }));
    fixture.ask("plain", &fixture.file, None);
    fixture.ask("vip", &fixture.file, None);
    assert_eq!(fixture.place("vip"), Some(1), "priority jumps the queue");
    assert_eq!(fixture.place("plain"), Some(2));
}

#[test]
fn without_a_policy_everything_shared_is_accepted_and_clearing_restores_that() {
    let fixture = Fixture::new("none");
    fixture.client.set_upload_policy(Arc::new(Scripted {
        seen: Mutex::default(),
    }));
    fixture.ask("banned", &fixture.file, None);
    assert_eq!(fixture.place("banned"), None);
    fixture.client.clear_upload_policy();
    fixture.ask("banned", &fixture.file, None);
    assert_eq!(fixture.place("banned"), Some(1));
}

#[test]
fn round_robin_serves_the_user_served_least_recently_first() {
    let mut ctx = ClientContext::new();
    ctx.queue_order = QueueOrder::RoundRobin;
    ctx.upload_slots = 1;
    let mut next = 0;
    let mut token = || {
        next += 1;
        next
    };
    for file in ["a1", "a2", "a3"] {
        ctx.enqueue_upload("amy", file, "/tmp/x".into(), 1, 0);
    }
    ctx.enqueue_upload("bob", "b1", "/tmp/x".into(), 1, 0);
    ctx.enqueue_upload("cat", "c1", "/tmp/x".into(), 1, 0);

    let mut served = Vec::new();
    for _ in 0..5 {
        let (_, offers) = ctx.pump_uploads(&mut token);
        let offer = &offers[0];
        served.push(offer.requester_key.clone());
        // The transfer ends and frees the slot.
        ctx.uploads.remove(&offer.token);
    }
    assert_eq!(served, ["amy", "bob", "cat", "amy", "amy"]);
}

#[test]
fn fifo_lets_one_user_with_many_files_go_first() {
    let mut ctx = ClientContext::new();
    ctx.upload_slots = 1;
    let mut next = 0;
    let mut token = || {
        next += 1;
        next
    };
    for file in ["a1", "a2"] {
        ctx.enqueue_upload("amy", file, "/tmp/x".into(), 1, 0);
    }
    ctx.enqueue_upload("bob", "b1", "/tmp/x".into(), 1, 0);
    let mut served = Vec::new();
    for _ in 0..3 {
        let (_, offers) = ctx.pump_uploads(&mut token);
        served.push(offers[0].requester_key.clone());
        ctx.uploads.remove(&offers[0].token);
    }
    assert_eq!(served, ["amy", "amy", "bob"]);
}
