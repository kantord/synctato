//! Tests for two guarantees: every store is a git repo, and `sync_remote`
//! follows the branch the remote uses.

use std::fs;
use std::path::Path;
use std::process::Command;

use git2::{BranchType, Repository};
use rstest::rstest;
use rusty_fork::rusty_fork_test;
use serde::{Deserialize, Serialize};
use tempfile::TempDir;

use crate::{Store, SyncEvent, SyncResult, TableRow, git};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Note {
    #[serde(default)]
    raw_id: String,
    title: String,
}

impl TableRow for Note {
    fn key(&self) -> String {
        self.raw_id.clone()
    }

    const TABLE_NAME: &'static str = "notes";
    const SHARD_CHARACTERS: usize = 0;
    const EXPECTED_CAPACITY: usize = 1000;
}

crate::schema!(Db { notes: Note });
crate::store!(Db { notes: Note });

const PLAIN_ROW: &str = "{\"id\":\"aa\",\"title\":\"old\"}\n";

/// Convert a filesystem path to a `file://` URL (three slashes on Windows).
fn file_url(path: &Path) -> String {
    let s = path.to_string_lossy().replace('\\', "/");
    if s.starts_with('/') {
        format!("file://{s}")
    } else {
        format!("file:///{s}")
    }
}

/// A store directory with a data file and no `.git`, as older versions left it.
fn plain_store() -> TempDir {
    let dir = TempDir::new().unwrap();
    let table = dir.path().join(Note::TABLE_NAME);
    fs::create_dir_all(&table).unwrap();
    fs::write(table.join("items_.jsonl"), PLAIN_ROW).unwrap();
    dir
}

/// An empty bare remote whose HEAD names `head`.
fn bare_remote(head: &str) -> TempDir {
    let dir = TempDir::new().unwrap();
    let mut opts = git2::RepositoryInitOptions::new();
    opts.initial_head(head);
    opts.bare(true);
    Repository::init_opts(dir.path(), &opts).unwrap();
    dir
}

fn open(dir: &Path) -> Store<Db> {
    Store::<Db>::open(dir).unwrap()
}

fn add(store: &mut Store<Db>, title: &str) {
    store
        .transact("add", |tx| {
            tx.notes.upsert(Note {
                raw_id: title.to_string(),
                title: title.to_string(),
            });
            Ok(())
        })
        .unwrap();
}

fn titles(store: &Store<Db>) -> Vec<String> {
    let mut titles: Vec<String> = store.notes().iter().map(|(_, n)| n.title.clone()).collect();
    titles.sort();
    titles
}

fn current_branch(dir: &Path) -> String {
    let repo = Repository::open(dir).unwrap();
    let head = repo.head().unwrap();
    assert!(head.is_branch(), "HEAD should be on a branch");
    head.shorthand().unwrap().to_string()
}

/// Rename the checked-out branch of the repo at `dir`.
fn rename_branch(dir: &Path, to: &str) {
    let repo = Repository::open(dir).unwrap();
    let from = current_branch(dir);
    repo.find_branch(&from, BranchType::Local)
        .unwrap()
        .rename(to, false)
        .unwrap();
}

fn set_origin(dir: &Path, remote: &Path) {
    Repository::open(dir)
        .unwrap()
        .remote("origin", &file_url(remote))
        .unwrap();
}

/// A new store on `branch`, holding `rows`, with `remote` as its origin.
fn store_on_branch(remote: &Path, branch: &str, rows: &[&str]) -> (TempDir, Store<Db>) {
    let dir = TempDir::new().unwrap();
    let mut store = open(dir.path());
    if branch != "main" {
        rename_branch(dir.path(), branch);
    }
    for row in rows {
        add(&mut store, row);
    }
    set_origin(dir.path(), remote);
    (dir, store)
}

/// Push `rows` to `branch` of `remote` from a separate store ("another machine").
fn seed_remote(remote: &Path, branch: &str, rows: &[&str]) {
    let (dir, _store) = store_on_branch(remote, branch, rows);
    git::push(dir.path()).unwrap();
}

fn remote_branches(remote: &Path) -> Vec<String> {
    let repo = Repository::open(remote).unwrap();
    let mut names: Vec<String> = repo
        .branches(Some(BranchType::Local))
        .unwrap()
        .map(|b| b.unwrap().0.name().unwrap().unwrap().to_string())
        .collect();
    names.sort();
    names
}

/// The rows a fresh clone of `branch` sees.
fn remote_titles(remote: &Path, branch: &str) -> Vec<String> {
    let dir = TempDir::new().unwrap();
    let output = Command::new("git")
        .args(["clone", "--branch", branch, &file_url(remote)])
        .arg(dir.path())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "clone failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    titles(&open(dir.path()))
}

fn sync(store: &mut Store<Db>) -> anyhow::Result<(SyncResult, Vec<&'static str>)> {
    let mut events = Vec::new();
    let result = store.sync_remote(|event| {
        events.push(match event {
            SyncEvent::Fetching => "fetching",
            SyncEvent::FetchDone => "fetch-done",
            SyncEvent::Pushing { first_push: true } => "first-pushing",
            SyncEvent::PushDone { first_push: true } => "first-push-done",
            SyncEvent::Pushing { first_push: false } => "pushing",
            SyncEvent::PushDone { first_push: false } => "push-done",
            SyncEvent::MergingRemote => "merging",
            SyncEvent::MergeDone { .. } => "merge-done",
        });
    })?;
    Ok((result, events))
}

fn assert_committed_and_clean(dir: &Path) {
    let repo = Repository::open(dir).unwrap();
    let tree = repo.head().unwrap().peel_to_tree().unwrap();
    assert!(
        tree.get_path(Path::new("notes/items_.jsonl")).is_ok(),
        "data file should be committed"
    );
    assert!(
        git::is_clean(&repo).unwrap(),
        "working tree should be clean"
    );
}

// --- Change 1: a store is always a git repo ---------------------------------

#[test]
fn open_makes_a_plain_store_a_repo_on_main() {
    let dir = plain_store();
    assert!(!dir.path().join(".git").exists());

    let store = open(dir.path());

    assert_eq!(current_branch(dir.path()), "main");
    assert_committed_and_clean(dir.path());
    assert_eq!(titles(&store), ["old"]);
}

#[test]
fn store_built_with_new_gets_a_repo_on_first_transact() {
    let dir = TempDir::new().unwrap();
    let schema = <Db as crate::Schema>::load(dir.path()).unwrap();
    let mut store = Store::new(schema, dir.path().to_path_buf());
    assert!(!dir.path().join(".git").exists());

    add(&mut store, "a");

    assert_eq!(current_branch(dir.path()), "main");
    assert_committed_and_clean(dir.path());
}

#[cfg(unix)]
rusty_fork_test! {
    // Forked: libgit2 reads the global config from HOME, which is process-wide.
    #[test]
    fn open_uses_main_even_when_init_default_branch_is_master() {
        let home = TempDir::new().unwrap();
        fs::write(
            home.path().join(".gitconfig"),
            "[init]\n\tdefaultBranch = master\n",
        )
        .unwrap();
        // SAFETY: this test runs alone in a forked process, before any thread starts.
        unsafe {
            std::env::set_var("HOME", home.path());
            std::env::set_var("XDG_CONFIG_HOME", home.path().join(".config"));
        }
        let dir = plain_store();

        open(dir.path());

        assert_eq!(current_branch(dir.path()), "main");
        assert_committed_and_clean(dir.path());
    }
}

fn init_store_commits(dir: &Path) -> usize {
    let repo = Repository::open(dir).unwrap();
    let mut walk = repo.revwalk().unwrap();
    walk.push_head().unwrap();
    walk.map(|oid| repo.find_commit(oid.unwrap()).unwrap())
        .filter(|commit| commit.message().unwrap() == "init store")
        .count()
}

#[test]
fn open_of_an_existing_repo_does_not_wait_for_the_store_lock() {
    let dir = plain_store();
    let store = open(dir.path());
    let lock = store.lock().unwrap();

    let (opened_tx, opened_rx) = std::sync::mpsc::channel();
    let path = dir.path().to_path_buf();
    let opener = std::thread::spawn(move || {
        let result = Store::<Db>::open(&path).map(|_| ());
        let _ = opened_tx.send(());
        result
    });

    // The lock is released only after this, so a timeout means `open` waited for it.
    let opened_while_locked = opened_rx.recv_timeout(std::time::Duration::from_secs(10));
    drop(lock);

    opener.join().unwrap().unwrap();
    assert!(
        opened_while_locked.is_ok(),
        "Store::open blocked on the store lock"
    );
}

#[test]
fn open_of_an_existing_repo_creates_no_lock_file() {
    let dir = plain_store();
    open(dir.path());
    let lock_file = dir.path().join(".lock");
    let _ = fs::remove_file(&lock_file);

    open(dir.path());

    assert!(!lock_file.exists());
}

#[test]
fn concurrent_first_opens_of_a_plain_store_init_it_once() {
    // Repeated, so that the two opens do overlap in some rounds.
    for _ in 0..20 {
        let dir = plain_store();
        let barrier = std::sync::Barrier::new(2);

        std::thread::scope(|scope| {
            let openers = [(); 2].map(|_| {
                scope.spawn(|| {
                    barrier.wait();
                    Store::<Db>::open(dir.path()).map(|_| ())
                })
            });
            for opener in openers {
                opener.join().unwrap().unwrap();
            }
        });

        assert_eq!(current_branch(dir.path()), "main");
        assert_eq!(init_store_commits(dir.path()), 1);
        assert_eq!(
            Repository::open(dir.path())
                .unwrap()
                .head()
                .unwrap()
                .peel_to_commit()
                .unwrap()
                .parent_count(),
            0
        );
        assert_committed_and_clean(dir.path());
    }
}

/// A plain store where `git init` ran but nothing was committed: what a crash
/// between init and the first commit leaves, or a `git init` by hand.
fn half_initialised_store(branch: &str) -> TempDir {
    let dir = plain_store();
    let mut opts = git2::RepositoryInitOptions::new();
    opts.initial_head(branch);
    Repository::init_opts(dir.path(), &opts).unwrap();
    dir
}

#[test]
fn open_finishes_a_half_initialised_repo_and_keeps_its_branch() {
    let dir = half_initialised_store("trunk");

    let mut store = open(dir.path());

    assert_eq!(current_branch(dir.path()), "trunk");
    assert_eq!(init_store_commits(dir.path()), 1);
    assert_committed_and_clean(dir.path());
    assert!(dir.path().join(".gitattributes").exists());

    add(&mut store, "new");
    assert_eq!(titles(&store), ["new", "old"]);
    assert_committed_and_clean(dir.path());
}

#[test]
fn transact_finishes_a_half_initialised_repo() {
    let dir = half_initialised_store("trunk");
    let schema = <Db as crate::Schema>::load(dir.path()).unwrap();
    let mut store = Store::new(schema, dir.path().to_path_buf());

    add(&mut store, "new");

    assert_eq!(current_branch(dir.path()), "trunk");
    assert_eq!(init_store_commits(dir.path()), 1);
    assert_committed_and_clean(dir.path());
}

// --- Change 2: sync fetches first --------------------------------------------

#[test]
fn sync_pushes_an_opened_store_to_an_empty_remote() {
    let remote = bare_remote("main");
    let dir = plain_store();
    let mut store = open(dir.path());
    set_origin(dir.path(), remote.path());

    let (result, events) = sync(&mut store).unwrap();

    assert!(matches!(result, SyncResult::Synced));
    assert_eq!(
        events,
        ["fetching", "fetch-done", "first-pushing", "first-push-done"]
    );
    assert_eq!(remote_titles(remote.path(), "main"), ["old"]);
}

#[test]
fn sync_merges_unrelated_histories_on_the_same_branch() {
    let remote = bare_remote("main");
    seed_remote(remote.path(), "main", &["theirs"]);
    let (dir, mut store) = store_on_branch(remote.path(), "main", &["ours"]);

    let (result, _) = sync(&mut store).unwrap();

    assert!(matches!(result, SyncResult::Synced));
    assert_eq!(titles(&store), ["ours", "theirs"]);
    assert_eq!(remote_titles(remote.path(), "main"), ["ours", "theirs"]);
    let repo = Repository::open(dir.path()).unwrap();
    let head = repo.head().unwrap().peel_to_commit().unwrap();
    assert_eq!(head.parent_count(), 2, "merge commit should have 2 parents");
}

#[test]
fn fetch_prunes_branches_deleted_on_the_remote() {
    let remote = bare_remote("main");
    seed_remote(remote.path(), "main", &["a"]);
    seed_remote(remote.path(), "old", &["b"]);
    let (dir, _store) = store_on_branch(remote.path(), "main", &[]);
    git::fetch(dir.path()).unwrap();
    let repo = Repository::open(dir.path()).unwrap();
    assert!(repo.find_reference("refs/remotes/origin/old").is_ok());

    Repository::open(remote.path())
        .unwrap()
        .find_branch("old", BranchType::Local)
        .unwrap()
        .delete()
        .unwrap();
    git::fetch(dir.path()).unwrap();

    assert!(repo.find_reference("refs/remotes/origin/old").is_err());
}

// --- Change 3: follow the remote's default branch ----------------------------

#[rstest]
#[case::local_master_remote_main("master", "main")]
#[case::local_main_remote_master("main", "master")]
#[case::local_main_remote_trunk("main", "trunk")]
fn sync_adopts_the_only_remote_branch(#[case] local: &str, #[case] remote_branch: &str) {
    let remote = bare_remote(remote_branch);
    seed_remote(remote.path(), remote_branch, &["theirs"]);
    let (dir, mut store) = store_on_branch(remote.path(), local, &["ours"]);

    let (result, _) = sync(&mut store).unwrap();

    assert!(matches!(result, SyncResult::Synced));
    assert_eq!(current_branch(dir.path()), remote_branch);
    assert_eq!(remote_branches(remote.path()), [remote_branch]);
    assert_eq!(titles(&store), ["ours", "theirs"]);
    assert_eq!(
        remote_titles(remote.path(), remote_branch),
        ["ours", "theirs"]
    );
}

/// A remote split across `main` (its default) and `master`, and the local
/// store that pushed `master`.
fn split_store() -> (TempDir, TempDir, Store<Db>) {
    let remote = bare_remote("main");
    let (dir, store) = store_on_branch(remote.path(), "master", &["on-master"]);
    git::push(dir.path()).unwrap();
    seed_remote(remote.path(), "main", &["on-main"]);
    (remote, dir, store)
}

#[test]
fn sync_moves_a_split_store_onto_the_remote_default_branch() {
    let (remote, dir, mut store) = split_store();

    let (result, _) = sync(&mut store).unwrap();

    assert!(matches!(result, SyncResult::Synced));
    assert_eq!(current_branch(dir.path()), "main");
    assert_eq!(titles(&store), ["on-main", "on-master"]);
    assert_eq!(
        remote_titles(remote.path(), "main"),
        ["on-main", "on-master"]
    );
    assert_eq!(remote_branches(remote.path()), ["main", "master"]);
    assert_eq!(remote_titles(remote.path(), "master"), ["on-master"]);
}

#[test]
fn sync_asks_the_remote_for_its_default_branch_and_caches_it() {
    let (_remote, dir, mut store) = split_store();
    let repo = Repository::open(dir.path()).unwrap();
    // Like git < 2.48: fetch does not create refs/remotes/origin/HEAD.
    repo.config()
        .unwrap()
        .set_str("remote.origin.followRemoteHEAD", "never")
        .unwrap();

    sync(&mut store).unwrap();

    assert_eq!(current_branch(dir.path()), "main");
    let cached = repo.find_reference("refs/remotes/origin/HEAD").unwrap();
    assert_eq!(
        cached.symbolic_target().unwrap(),
        Some("refs/remotes/origin/main")
    );
}

#[test]
fn sync_fails_when_the_branch_to_adopt_already_exists_locally() {
    let remote = bare_remote("main");
    seed_remote(remote.path(), "main", &["theirs"]);
    let (dir, mut store) = store_on_branch(remote.path(), "master", &["ours"]);
    let repo = Repository::open(dir.path()).unwrap();
    let head = repo.head().unwrap().peel_to_commit().unwrap();
    repo.branch("main", &head, false).unwrap();

    let err = sync(&mut store).err().expect("sync should fail");

    assert!(
        format!("{err:#}").contains("a local branch named 'main' already exists"),
        "unexpected error: {err:#}"
    );
    assert_eq!(current_branch(dir.path()), "master");
    assert_eq!(remote_branches(remote.path()), ["main"]);
}
