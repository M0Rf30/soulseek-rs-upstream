//! What this client shares, and with whom.
//!
//! The client asks a [`ShareIndex`] every question a peer puts about our
//! files: a search, a browse, a folder, a download. [`Shares`] is the plain
//! index (everything is open to everybody); [`PermissionedShares`] keeps some
//! folders for buddies and shows them to everyone else as locked. An
//! application with its own database implements the trait instead.

use crate::message::peer::SharedDirectory;
pub use crate::message::peer::SharesListing;
use crate::shares::Shares;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::RwLock;

/// One search match.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SharedFileHit {
    /// Backslash-separated path as peers see it.
    pub virtual_path: String,
    pub size: u64,
    /// `(code, value)` audio attributes.
    pub attributes: Vec<(u32, u32)>,
    /// Shown to the asker but not theirs to download.
    pub locked: bool,
}

/// A shared file's place on disk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedFile {
    pub real_path: PathBuf,
    pub size: u64,
}

/// The files this client shares, as seen by one user at a time.
///
/// Called from the client's own threads: an implementation must be quick and
/// must not call back into the [`Client`](crate::Client).
pub trait ShareIndex: Send + Sync {
    /// Files matching `query` that `user` may see, at most `limit`. Files
    /// shown locked carry `locked: true`.
    fn search(
        &self,
        query: &str,
        user: &str,
        limit: usize,
    ) -> Vec<SharedFileHit>;

    /// Everything `user` may browse.
    fn browse_listing(&self, user: &str) -> SharesListing;

    /// What `user` may see of one folder, or `None` if there is no such
    /// folder for them.
    fn folder_contents(
        &self,
        user: &str,
        folder: &str,
    ) -> Option<SharesListing>;

    /// The file `user` may download under `virtual_path`. `None` for a file
    /// that is unknown, hidden, or locked to them.
    fn resolve(&self, user: &str, virtual_path: &str) -> Option<ResolvedFile>;

    /// `(folders, files)` announced to the server. An index that does not
    /// say reports nothing shared.
    fn counts(&self) -> (u32, u32) {
        (0, 0)
    }
}

impl ShareIndex for Shares {
    fn search(
        &self,
        query: &str,
        _user: &str,
        limit: usize,
    ) -> Vec<SharedFileHit> {
        Self::search(self, query)
            .into_iter()
            .take(limit)
            .map(|file| hit(file, false))
            .collect()
    }

    fn browse_listing(&self, _user: &str) -> SharesListing {
        SharesListing {
            directories: self.directories(),
            locked_directories: Vec::new(),
        }
    }

    fn folder_contents(
        &self,
        _user: &str,
        folder: &str,
    ) -> Option<SharesListing> {
        let directories: Vec<SharedDirectory> = self
            .directories()
            .into_iter()
            .filter(|dir| dir.name == folder)
            .collect();
        (!directories.is_empty()).then_some(SharesListing {
            directories,
            locked_directories: Vec::new(),
        })
    }

    fn resolve(&self, _user: &str, virtual_path: &str) -> Option<ResolvedFile> {
        self.get(virtual_path).map(|file| ResolvedFile {
            real_path: file.real_path.clone(),
            size: file.size,
        })
    }

    fn counts(&self) -> (u32, u32) {
        (self.folder_count(), self.file_count())
    }
}

fn hit(file: &crate::shares::SharedFile, locked: bool) -> SharedFileHit {
    SharedFileHit {
        virtual_path: file.virtual_path.clone(),
        size: file.size,
        attributes: file.attributes.clone(),
        locked,
    }
}

/// Who may open a share.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub enum Permission {
    /// Everybody.
    #[default]
    Public,
    /// Users marked as buddies, and above.
    Buddy,
    /// Users marked as trusted.
    Trusted,
}

/// What a user may do with one file.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Access {
    Open,
    Locked,
    Hidden,
}

/// Shares with a permission level per root folder. A user below a root's
/// level sees its files as locked, or not at all when `reveal_locked` is off.
#[derive(Debug)]
pub struct PermissionedShares {
    shares: Shares,
    /// Virtual root name (first path segment) to the level it needs.
    roots: HashMap<String, Permission>,
    reveal_locked: bool,
    users: RwLock<HashMap<String, Permission>>,
}

impl PermissionedShares {
    /// Scan `roots`, each with the level it needs. A root's virtual name is
    /// the one [`Shares::scan_many`] gives it.
    #[must_use]
    pub fn scan(roots: &[(PathBuf, Permission)], reveal_locked: bool) -> Self {
        let paths: Vec<PathBuf> =
            roots.iter().map(|(path, _)| path.clone()).collect();
        let (shares, names) = Shares::scan_named(&paths);
        let roots = names
            .into_iter()
            .zip(roots)
            .filter_map(|(name, (_, level))| Some((name?, *level)))
            .collect();
        Self {
            shares,
            roots,
            reveal_locked,
            users: RwLock::default(),
        }
    }

    /// Set the level `user` holds from now on. A user never set is public.
    pub fn set_user_permission(&self, user: &str, permission: Permission) {
        if let Ok(mut users) = self.users.write() {
            users.insert(user.to_string(), permission);
        }
    }

    fn level_of(&self, user: &str) -> Permission {
        self.users
            .read()
            .ok()
            .and_then(|users| users.get(user).copied())
            .unwrap_or_default()
    }

    fn access(&self, level: Permission, virtual_path: &str) -> Access {
        let root = virtual_path.split('\\').next().unwrap_or(virtual_path);
        let needed = self.roots.get(root).copied().unwrap_or_default();
        if level >= needed {
            Access::Open
        } else if self.reveal_locked {
            Access::Locked
        } else {
            Access::Hidden
        }
    }
}

impl ShareIndex for PermissionedShares {
    fn search(
        &self,
        query: &str,
        user: &str,
        limit: usize,
    ) -> Vec<SharedFileHit> {
        let level = self.level_of(user);
        self.shares
            .search(query)
            .into_iter()
            .filter_map(|file| match self.access(level, &file.virtual_path) {
                Access::Open => Some(hit(file, false)),
                Access::Locked => Some(hit(file, true)),
                Access::Hidden => None,
            })
            .take(limit)
            .collect()
    }

    fn browse_listing(&self, user: &str) -> SharesListing {
        let level = self.level_of(user);
        self.listing(level, self.shares.files().iter())
    }

    fn folder_contents(
        &self,
        user: &str,
        folder: &str,
    ) -> Option<SharesListing> {
        let level = self.level_of(user);
        let listing = self.listing(
            level,
            self.shares.files().iter().filter(|file| {
                file.virtual_path.rsplit_once('\\').map(|(dir, _)| dir)
                    == Some(folder)
            }),
        );
        (!listing.directories.is_empty()
            || !listing.locked_directories.is_empty())
        .then_some(listing)
    }

    fn resolve(&self, user: &str, virtual_path: &str) -> Option<ResolvedFile> {
        let file = self.shares.get(virtual_path)?;
        (self.access(self.level_of(user), virtual_path) == Access::Open).then(
            || ResolvedFile {
                real_path: file.real_path.clone(),
                size: file.size,
            },
        )
    }

    fn counts(&self) -> (u32, u32) {
        (self.shares.folder_count(), self.shares.file_count())
    }
}

impl PermissionedShares {
    fn listing<'a>(
        &self,
        level: Permission,
        files: impl Iterator<Item = &'a crate::shares::SharedFile>,
    ) -> SharesListing {
        let (mut open, mut locked) = (Vec::new(), Vec::new());
        for file in files {
            match self.access(level, &file.virtual_path) {
                Access::Open => open.push(file),
                Access::Locked => locked.push(file),
                Access::Hidden => {}
            }
        }
        SharesListing {
            directories: Shares::group(open),
            locked_directories: Shares::group(locked),
        }
    }
}

#[cfg(test)]
mod tests;
