//! Who may queue what, decided by the application.
//!
//! The client serves any file in its shares to any peer that asks, as long as
//! a slot is free. An application that wants more say — ban a user, cap how
//! many files or megabytes one peer may have waiting, put a friend ahead of a
//! stranger — installs an [`UploadPolicy`] with
//! [`Client::set_upload_policy`](crate::Client::set_upload_policy).

use std::net::IpAddr;

/// Why an upload request was turned down, as the peer will read it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RefuseReason {
    /// The user is banned.
    Banned,
    /// The user already has as many files queued as they may.
    TooManyFiles,
    /// The user already has as many megabytes queued as they may.
    TooManyMegabytes,
    /// The file is not available to this user.
    NotShared,
    /// Any other reason, sent to the peer as written.
    Other(String),
}

impl RefuseReason {
    /// The text sent to the peer. The four named reasons use the wording
    /// other Soulseek clients show their users for them.
    #[must_use]
    pub fn text(&self) -> &str {
        match self {
            Self::Banned => "Banned",
            Self::TooManyFiles => "Too many files",
            Self::TooManyMegabytes => "Too many megabytes",
            Self::NotShared => "File not shared.",
            Self::Other(reason) => reason,
        }
    }
}

/// What to do with one upload request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UploadDecision {
    /// Queue it. Higher `priority` is served first; the privileged-user
    /// order and then arrival order break ties. Plain requests have
    /// priority 0.
    ///
    /// `group` names a group set with
    /// [`Client::set_upload_group`](crate::Client::set_upload_group): the
    /// upload then also falls under that group's slots, speed limit and
    /// queue order. `None`, or a name no group was set for, leaves it under
    /// the client-wide ones only.
    Accept {
        priority: i32,
        group: Option<String>,
    },
    /// Turn it down, telling the peer why.
    Refuse(RefuseReason),
}

/// The application's say over upload requests.
///
/// `decide` runs on the client's dispatch thread for every request, repeats
/// included, with no client lock held. It must return promptly and must not
/// call back into the [`Client`](crate::Client).
pub trait UploadPolicy: Send + Sync {
    /// Decide whether `user` may have `virtual_path`, a file of `size` bytes
    /// that is in the shares. `ip` is the address the peer's connection came
    /// from, when it is known.
    fn decide(
        &self,
        user: &str,
        ip: Option<IpAddr>,
        virtual_path: &str,
        size: u64,
    ) -> UploadDecision;
}

/// How waiting uploads are ordered within a priority and privilege tier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum QueueOrder {
    /// Whoever asked first is served first.
    #[default]
    Fifo,
    /// The user served least recently goes first, so one peer asking for a
    /// hundred files cannot hold everyone else behind them.
    RoundRobin,
}

/// Slots, speed and queue order of a group of uploads.
///
/// See [`UploadDecision::Accept`]. A field left `None` keeps the client-wide
/// setting; the group's uploads also count against the client-wide slots and
/// speed limit.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UploadGroup {
    /// Uploads to the group running at once.
    pub slots: Option<usize>,
    /// Bytes per second for all the group's uploads together.
    pub speed_limit: Option<u64>,
    /// How the group's waiting uploads are ordered among equals.
    pub order: Option<QueueOrder>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_reason_reads_the_way_peers_expect() {
        assert_eq!(RefuseReason::Banned.text(), "Banned");
        assert_eq!(RefuseReason::TooManyFiles.text(), "Too many files");
        assert_eq!(RefuseReason::TooManyMegabytes.text(), "Too many megabytes");
        assert_eq!(RefuseReason::NotShared.text(), "File not shared.");
        assert_eq!(RefuseReason::Other("go away".into()).text(), "go away");
    }
}
