use super::*;
use std::path::Path;

/// Two roots, one open and one for buddies, each holding one file.
struct Tree {
    base: PathBuf,
}

impl Tree {
    fn new(label: &str) -> Self {
        let base = std::env::temp_dir()
            .join(format!("soulseek-index-{label}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        for (root, file) in [("pub", "song.mp3"), ("priv", "rare.mp3")] {
            std::fs::create_dir_all(base.join(root)).unwrap();
            std::fs::write(base.join(root).join(file), b"data").unwrap();
        }
        Self { base }
    }

    fn index(&self, reveal_locked: bool) -> PermissionedShares {
        PermissionedShares::scan(
            &[
                (self.base.join("pub"), Permission::Public),
                (self.base.join("priv"), Permission::Buddy),
            ],
            reveal_locked,
        )
    }
}

impl Drop for Tree {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.base);
    }
}

fn names(hits: &[SharedFileHit]) -> Vec<(&str, bool)> {
    let mut found: Vec<_> = hits
        .iter()
        .map(|hit| (hit.virtual_path.as_str(), hit.locked))
        .collect();
    found.sort_unstable();
    found
}

#[test]
fn a_stranger_finds_a_buddy_folder_locked_and_a_buddy_finds_it_open() {
    let tree = Tree::new("search");
    let index = tree.index(true);
    index.set_user_permission("pal", Permission::Buddy);

    assert_eq!(
        names(&index.search("mp3", "stranger", 10)),
        [("priv\\rare.mp3", true), ("pub\\song.mp3", false)]
    );
    assert_eq!(
        names(&index.search("mp3", "pal", 10)),
        [("priv\\rare.mp3", false), ("pub\\song.mp3", false)]
    );
}

#[test]
fn without_reveal_a_stranger_does_not_learn_the_buddy_folder_exists() {
    let tree = Tree::new("hidden");
    let index = tree.index(false);
    assert_eq!(
        names(&index.search("mp3", "stranger", 10)),
        [("pub\\song.mp3", false)]
    );
    let listing = index.browse_listing("stranger");
    assert!(listing.locked_directories.is_empty());
    assert_eq!(listing.directories.len(), 1);
    assert!(index.folder_contents("stranger", "priv").is_none());
}

#[test]
fn the_search_limit_counts_what_is_returned() {
    let tree = Tree::new("limit");
    assert_eq!(tree.index(true).search("mp3", "x", 1).len(), 1);
    assert!(tree.index(true).search("mp3", "x", 0).is_empty());
}

#[test]
fn a_locked_file_cannot_be_downloaded_until_the_user_is_promoted() {
    let tree = Tree::new("resolve");
    let index = tree.index(true);
    assert!(index.resolve("pal", "priv\\rare.mp3").is_none());
    assert!(index.resolve("pal", "pub\\song.mp3").is_some());
    index.set_user_permission("pal", Permission::Buddy);
    let file = index.resolve("pal", "priv\\rare.mp3").expect("now open");
    assert_eq!(file.size, 4);
    assert!(Path::new(&file.real_path).ends_with("priv/rare.mp3"));
    index.set_user_permission("pal", Permission::Public);
    assert!(index.resolve("pal", "priv\\rare.mp3").is_none());
}

#[test]
fn a_trusted_user_holds_every_lower_level() {
    let tree = Tree::new("trusted");
    let index = tree.index(true);
    index.set_user_permission("boss", Permission::Trusted);
    assert!(index.resolve("boss", "priv\\rare.mp3").is_some());
}

#[test]
fn browse_and_folder_split_open_from_locked() {
    let tree = Tree::new("browse");
    let index = tree.index(true);
    let listing = index.browse_listing("stranger");
    assert_eq!(listing.directories.len(), 1);
    assert_eq!(listing.directories[0].name, "pub");
    assert_eq!(listing.locked_directories.len(), 1);
    assert_eq!(listing.locked_directories[0].name, "priv");

    let folder = index.folder_contents("stranger", "priv").unwrap();
    assert!(folder.directories.is_empty());
    assert_eq!(folder.locked_directories[0].files[0].name, "rare.mp3");
    assert!(index.folder_contents("stranger", "nope").is_none());
    assert_eq!(index.counts(), (2, 2));
}

#[test]
fn the_plain_index_shows_everything_to_everybody() {
    let tree = Tree::new("plain");
    let shares = Shares::scan_many(&[tree.base.join("pub")]);
    assert_eq!(ShareIndex::search(&shares, "mp3", "anyone", 10).len(), 1);
    assert!(shares.resolve("anyone", "pub\\song.mp3").is_some());
    assert!(
        shares
            .browse_listing("anyone")
            .locked_directories
            .is_empty()
    );
}
