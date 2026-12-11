use std::collections::HashMap;
use std::path::Path;

use crate::{Row, TableRow, parse_rows};
use anyhow::{Context, bail};
use git2::{Repository, RepositoryOpenFlags, Signature};

/// The branch a newly created store starts on.
const STORE_BRANCH: &str = "main";

/// Open a git repo at exactly `path`, without searching parent directories.
fn open_exact(path: &Path) -> Result<Repository, git2::Error> {
    Repository::open_ext(
        path,
        RepositoryOpenFlags::NO_SEARCH,
        &[] as &[&std::ffi::OsStr],
    )
}

/// Open a git repo at exactly `path`, returning an error if none exists.
pub fn open_repo(path: &Path) -> anyhow::Result<Repository> {
    open_exact(path).context("failed to open git repository")
}

/// True when HEAD names a branch that has no commit yet.
fn head_is_unborn(repo: &Repository) -> bool {
    matches!(repo.head(), Err(e) if e.code() == git2::ErrorCode::UnbornBranch)
}

/// Open the repo at exactly `path` if there is one. A "not found" error is
/// `None`; any other open error is returned.
fn open_existing(path: &Path) -> anyhow::Result<Option<Repository>> {
    match open_exact(path) {
        Ok(repo) => Ok(Some(repo)),
        Err(e) if e.code() == git2::ErrorCode::NotFound => Ok(None),
        Err(e) => Err(e).context("failed to open git repository"),
    }
}

/// True when [`open_or_init_repo`] has work to do at `path`: there is no repo,
/// or its first commit is missing. Reads only, so it needs no store lock.
pub(crate) fn needs_init(path: &Path) -> anyhow::Result<bool> {
    Ok(open_existing(path)?.is_none_or(|repo| head_is_unborn(&repo)))
}

/// Open the git repo at exactly `path`, creating it first if there is none.
///
/// A new repo starts on `main` whatever the user's `init.defaultBranch` is, so
/// that every store agrees on the branch name. Data files already in the
/// directory are committed, which is how a store from before "always a repo"
/// is migrated.
///
/// A repo with no commit yet (an init that died before its first commit, or a
/// `git init` by hand) gets that first commit too. Its branch name is kept.
///
/// The caller must hold the store lock.
pub(crate) fn open_or_init_repo(path: &Path) -> anyhow::Result<Repository> {
    let repo = match open_existing(path)? {
        Some(repo) => repo,
        None => {
            let mut opts = git2::RepositoryInitOptions::new();
            opts.initial_head(STORE_BRANCH);
            Repository::init_opts(path, &opts)
                .with_context(|| format!("failed to init git repo at {}", path.display()))?
        }
    };
    if head_is_unborn(&repo) {
        commit_initial_state(&repo)?;
    }
    Ok(repo)
}

/// Make the first commit of a store repo: `.gitattributes` plus any data files
/// already in the directory.
fn commit_initial_state(repo: &Repository) -> anyhow::Result<()> {
    // Prevent line-ending conversion on JSONL data files (cross-platform compat).
    let workdir = repo.workdir().context("bare repo not supported")?;
    let ga_path = workdir.join(".gitattributes");
    if !ga_path.exists() {
        std::fs::write(&ga_path, "*.jsonl -text\n").context("failed to write .gitattributes")?;
    }
    let mut index = repo.index().context("failed to open index")?;
    index
        .add_path(Path::new(".gitattributes"))
        .context("failed to stage .gitattributes")?;
    index.write().context("failed to write index")?;

    if !is_clean(repo)? {
        // auto_commit will stage data files; .gitattributes is already indexed.
        auto_commit(repo, "init store")?;
    } else {
        // No data files yet — commit just .gitattributes.
        let tree_oid = index.write_tree().context("failed to write tree")?;
        let sig = signature(repo)?;
        let tree = repo.find_tree(tree_oid)?;
        repo.commit(Some("HEAD"), &sig, &sig, "init store", &tree, &[])
            .context("failed to create initial commit")?;
    }
    Ok(())
}

fn is_data_file(path: &str) -> bool {
    path.contains('/') && path.ends_with(".jsonl")
}

pub(crate) fn is_clean(repo: &Repository) -> anyhow::Result<bool> {
    let statuses = repo.statuses(None).context("failed to get repo status")?;
    let dirty = statuses
        .iter()
        .any(|entry| entry.path().is_ok_and(is_data_file));
    Ok(!dirty)
}

/// Ensure a `.gitattributes` with `*.jsonl -text` exists and is committed.
///
/// On Windows, git defaults to `core.autocrlf=true` which converts LF→CRLF on
/// checkout.  Since synctato always writes LF, without `-text` the working tree
/// appears permanently dirty.  We also `--renormalize` so that any files already
/// committed under the old rules get fixed in one shot.
pub(crate) fn ensure_gitattributes(repo: &Repository) -> anyhow::Result<()> {
    let workdir = repo.workdir().context("bare repo not supported")?;
    let ga_path = workdir.join(".gitattributes");
    if ga_path.exists() {
        return Ok(());
    }

    std::fs::write(&ga_path, "*.jsonl -text\n").context("failed to write .gitattributes")?;

    // Stage .gitattributes itself.
    let mut index = repo.index().context("failed to open index")?;
    index
        .add_path(Path::new(".gitattributes"))
        .context("failed to stage .gitattributes")?;
    index.write().context("failed to write index")?;

    // Renormalize existing tracked files so their index entries match the new
    // attributes.  This is a no-op on a fresh repo.
    let _ = std::process::Command::new("git")
        .args([
            "-C",
            &workdir.to_string_lossy(),
            "add",
            "--renormalize",
            ".",
        ])
        .output();

    // Re-read the index after the CLI may have mutated it.
    let mut index = repo.index().context("failed to open index")?;
    let tree_oid = index.write_tree().context("failed to write tree")?;
    let tree = repo.find_tree(tree_oid)?;
    let sig = Signature::now("synctato", "synctato@localhost")?;

    let parent = match repo.head() {
        Ok(head) => Some(head.peel_to_commit().context("failed to peel HEAD")?),
        Err(_) => None,
    };
    let parents: Vec<&git2::Commit> = parent.iter().collect();
    repo.commit(
        Some("HEAD"),
        &sig,
        &sig,
        "configure .gitattributes",
        &tree,
        &parents,
    )
    .context("failed to commit .gitattributes")?;

    Ok(())
}

pub(crate) fn ensure_clean(repo: &Repository) -> anyhow::Result<()> {
    ensure_gitattributes(repo)?;
    if !is_clean(repo)? {
        bail!("store has uncommitted changes; commit or discard them before proceeding");
    }
    Ok(())
}

pub(crate) fn auto_commit(repo: &Repository, message: &str) -> anyhow::Result<()> {
    if is_clean(repo)? {
        return Ok(());
    }

    let mut index = repo.index().context("failed to open index")?;
    index
        .add_all(["*/items_*.jsonl"], git2::IndexAddOption::DEFAULT, None)
        .context("failed to stage files")?;
    // Also stage deletions: remove index entries whose files no longer exist on disk
    let workdir = repo.workdir().context("bare repo not supported")?;
    let stale: Vec<Vec<u8>> = index
        .iter()
        .filter(|entry| {
            let path = String::from_utf8_lossy(&entry.path);
            path.ends_with(".jsonl") && !workdir.join(path.as_ref()).exists()
        })
        .map(|entry| entry.path.clone())
        .collect();
    for path in stale {
        index.remove_path(Path::new(std::str::from_utf8(&path).unwrap_or("")))?;
    }
    index.write().context("failed to write index")?;

    let tree_oid = index.write_tree().context("failed to write tree")?;
    let tree = repo.find_tree(tree_oid).context("failed to find tree")?;

    let sig = signature(repo)?;

    let parent = match repo.head() {
        Ok(head) => Some(
            head.peel_to_commit()
                .context("failed to peel HEAD to commit")?,
        ),
        Err(_) => None,
    };

    let parents: Vec<&git2::Commit> = parent.iter().collect();
    repo.commit(Some("HEAD"), &sig, &sig, message, &tree, &parents)
        .context("failed to create commit")?;

    Ok(())
}

fn signature(repo: &Repository) -> anyhow::Result<Signature<'static>> {
    match repo.signature() {
        Ok(sig) => Ok(Signature::now(
            sig.name().unwrap_or("synctato"),
            sig.email().unwrap_or("synctato@localhost"),
        )?),
        Err(_) => Ok(Signature::now("synctato", "synctato@localhost")?),
    }
}

/// Find the remote tracking branch for origin (e.g. "refs/remotes/origin/main").
/// Tries the local HEAD branch name first, then falls back to common defaults.
fn find_remote_ref(repo: &Repository) -> Option<git2::Reference<'_>> {
    if let Ok(head) = repo.head()
        && let Ok(branch) = head.shorthand()
    {
        let refname = format!("refs/remotes/origin/{branch}");
        if let Ok(r) = repo.find_reference(&refname) {
            return Some(r);
        }
    }
    for name in ["main", "master"] {
        let refname = format!("refs/remotes/origin/{name}");
        if let Ok(r) = repo.find_reference(&refname) {
            return Some(r);
        }
    }
    None
}

pub(crate) fn has_remote_branch(repo: &Repository) -> bool {
    find_remote_ref(repo).is_some()
}

/// Decide which branch name the local branch should take to match the remote.
///
/// `remote` = branch names under refs/remotes/origin/ (excluding HEAD).
/// `default` = the remote's default branch, if known.
/// Returns the branch the local branch should be named, or None to leave it alone.
fn pick_remote_branch(local: &str, remote: &[String], default: Option<&str>) -> Option<String> {
    let exists = |name: &str| remote.iter().any(|r| r == name);
    match remote {
        [] => None,
        [only] => Some(only.clone()),
        _ => [default, Some(local)]
            .into_iter()
            .flatten()
            .find(|name| exists(name))
            .map(str::to_string),
    }
}

const ORIGIN_PREFIX: &str = "refs/remotes/origin/";
const ORIGIN_HEAD: &str = "refs/remotes/origin/HEAD";

/// The name of the checked-out branch, or None when HEAD is detached or unborn.
fn current_branch(repo: &Repository) -> Option<String> {
    let head = repo.head().ok()?;
    if !head.is_branch() {
        return None;
    }
    head.shorthand().ok().map(str::to_string)
}

/// Branch names under refs/remotes/origin/, excluding HEAD.
fn remote_branches(repo: &Repository) -> anyhow::Result<Vec<String>> {
    let mut refs = repo
        .references_glob(&format!("{ORIGIN_PREFIX}*"))
        .context("failed to list remote branches")?;
    let mut branches = Vec::new();
    for name in refs.names() {
        let name = name.context("failed to read remote branch name")?;
        if name != ORIGIN_HEAD
            && let Some(branch) = name.strip_prefix(ORIGIN_PREFIX)
        {
            branches.push(branch.to_string());
        }
    }
    Ok(branches)
}

/// The remote default branch cached in refs/remotes/origin/HEAD, if it still
/// names one of `remote`.
fn cached_remote_default(repo: &Repository, remote: &[String]) -> Option<String> {
    let head = repo.find_reference(ORIGIN_HEAD).ok()?;
    let branch = head.symbolic_target().ok()??.strip_prefix(ORIGIN_PREFIX)?;
    remote
        .iter()
        .any(|r| r == branch)
        .then(|| branch.to_string())
}

/// The remote's default branch: from the cache, else from `ask_remote`, whose
/// answer is cached so that later syncs need no network call.
fn remote_default(
    repo: &Repository,
    remote: &[String],
    ask_remote: impl FnOnce() -> anyhow::Result<Option<String>>,
) -> anyhow::Result<Option<String>> {
    if let Some(cached) = cached_remote_default(repo, remote) {
        return Ok(Some(cached));
    }
    let Some(asked) = ask_remote()? else {
        return Ok(None);
    };
    if !remote.contains(&asked) {
        return Ok(None);
    }
    repo.reference_symbolic(
        ORIGIN_HEAD,
        &format!("{ORIGIN_PREFIX}{asked}"),
        true,
        "synctato: cache the remote default branch",
    )
    .context("failed to cache the remote default branch")?;
    Ok(Some(asked))
}

/// Rename the checked-out branch to the one the remote uses, so that a push
/// lands on the branch other machines read.
///
/// `ask_remote` asks the remote for its default branch (a network call). It is
/// called only when the remote has several branches and the answer is not
/// cached in `refs/remotes/origin/HEAD`; the answer is then cached there.
pub(crate) fn adopt_remote_branch(
    repo: &Repository,
    ask_remote: impl FnOnce() -> anyhow::Result<Option<String>>,
) -> anyhow::Result<()> {
    let Some(local) = current_branch(repo) else {
        return Ok(());
    };
    let remote = remote_branches(repo)?;
    let default = match remote.len() {
        0 | 1 => None,
        _ => remote_default(repo, &remote, ask_remote)?,
    };
    let Some(target) = pick_remote_branch(&local, &remote, default.as_deref()) else {
        return Ok(());
    };
    if target == local {
        return Ok(());
    }
    if repo.find_branch(&target, git2::BranchType::Local).is_ok() {
        bail!(
            "cannot rename local branch '{local}' to '{target}' to match the remote: \
             a local branch named '{target}' already exists"
        );
    }
    repo.find_branch(&local, git2::BranchType::Local)
        .and_then(|mut branch| branch.rename(&target, false))
        .with_context(|| format!("failed to rename local branch '{local}' to '{target}'"))?;
    Ok(())
}

/// Returns true if HEAD and the remote tracking branch point to the same commit.
pub(crate) fn is_up_to_date(repo: &Repository) -> anyhow::Result<bool> {
    let head = repo
        .head()
        .context("no HEAD")?
        .peel_to_commit()
        .context("failed to peel HEAD")?;
    let remote_ref = match find_remote_ref(repo) {
        Some(r) => r,
        None => return Ok(false),
    };
    let remote = remote_ref
        .peel_to_commit()
        .context("failed to peel remote ref")?;
    Ok(head.id() == remote.id())
}

/// Returns true when the remote tracking branch is a strict ancestor of HEAD (local is ahead, just push).
pub(crate) fn is_remote_ancestor(repo: &Repository) -> anyhow::Result<bool> {
    let head = repo.head()?.peel_to_commit()?;
    let remote_ref = match find_remote_ref(repo) {
        Some(r) => r,
        None => return Ok(false),
    };
    let remote = remote_ref.peel_to_commit()?;
    if head.id() == remote.id() {
        return Ok(false);
    }
    Ok(repo
        .graph_descendant_of(head.id(), remote.id())
        .unwrap_or(false))
}

/// Record a merge commit using the local tree (git "ours" strategy).
///
/// The actual data merge (CRDT last-writer-wins) has already happened at
/// the application layer via `Table::merge_remote` before this is called.
/// This commit just unifies the git history so future pulls see both lineages.
pub(crate) fn merge_ours(repo: &Repository) -> anyhow::Result<()> {
    let remote_ref = match find_remote_ref(repo) {
        Some(r) => r,
        None => return Ok(()),
    };

    let head_commit = repo
        .head()
        .context("no HEAD")?
        .peel_to_commit()
        .context("failed to peel HEAD")?;
    let remote_commit = remote_ref
        .peel_to_commit()
        .context("failed to peel remote ref")?;

    if repo
        .graph_descendant_of(head_commit.id(), remote_commit.id())
        .unwrap_or(false)
    {
        return Ok(());
    }

    // Both sides produced identical data — fast-forward to the remote commit
    // instead of creating an empty merge commit.
    if head_commit.tree_id() == remote_commit.tree_id() {
        let head_ref = repo.head().context("no HEAD")?;
        let branch_name = head_ref.name().context("HEAD has no name")?;
        repo.reference(
            branch_name,
            remote_commit.id(),
            true,
            "fast-forward to remote",
        )?;
        return Ok(());
    }

    let sig = signature(repo)?;
    let tree = head_commit.tree().context("failed to get HEAD tree")?;

    repo.commit(
        Some("HEAD"),
        &sig,
        &sig,
        "merge remote (ours)",
        &tree,
        &[&head_commit, &remote_commit],
    )
    .context("failed to create merge commit")?;

    Ok(())
}

pub fn read_remote_table<T: TableRow>(
    repo: &Repository,
    table_name: &str,
) -> anyhow::Result<HashMap<String, Row<T>>> {
    let remote_ref = match find_remote_ref(repo) {
        Some(r) => r,
        None => return Ok(HashMap::new()),
    };

    let commit = remote_ref
        .peel_to_commit()
        .context("failed to peel remote ref to commit")?;
    let tree = commit.tree().context("failed to get remote tree")?;

    let subtree = match tree.get_name(table_name) {
        Some(entry) => entry
            .to_object(repo)
            .context("failed to resolve table dir")?
            .peel_to_tree()
            .context("table entry is not a directory")?,
        None => return Ok(HashMap::new()),
    };

    let mut all_rows = HashMap::new();
    for entry in subtree.iter() {
        let name = entry.name().unwrap_or("");
        if name.starts_with("items_") && name.ends_with(".jsonl") {
            let blob = entry
                .to_object(repo)
                .context("failed to resolve blob")?
                .peel_to_blob()
                .context("entry is not a blob")?;
            let content = std::str::from_utf8(blob.content())
                .with_context(|| format!("non-UTF8 content in {}/{}", table_name, name))?;
            let rows: HashMap<String, Row<T>> = parse_rows(content)
                .with_context(|| format!("failed to parse {}/{}", table_name, name))?;
            all_rows.extend(rows);
        }
    }

    Ok(all_rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::git::{fetch, push};
    use rstest::rstest;
    use serde::{Deserialize, Serialize};
    use std::fs;
    use std::process::Command;
    use tempfile::TempDir;

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct GitTestItem {
        #[serde(default)]
        raw_id: String,
        title: String,
    }

    impl TableRow for GitTestItem {
        fn key(&self) -> String {
            self.raw_id.clone()
        }
        const TABLE_NAME: &'static str = "test_table";
        const SHARD_CHARACTERS: usize = 0;
        const EXPECTED_CAPACITY: usize = 1000;
    }

    fn init_repo(path: &Path) -> Repository {
        let mut opts = git2::RepositoryInitOptions::new();
        opts.initial_head("main");
        let repo = Repository::init_opts(path, &opts).unwrap();
        // Write and stage .gitattributes so autocrlf doesn't cause phantom diffs
        // on Windows.  Staging it means the next auto_commit (or manual commit)
        // will include it, and clones will inherit the attribute.
        fs::write(path.join(".gitattributes"), "*.jsonl -text\n").unwrap();
        let mut index = repo.index().unwrap();
        index.add_path(Path::new(".gitattributes")).unwrap();
        index.write().unwrap();
        repo
    }

    fn init_bare_repo(path: &Path) -> Repository {
        let mut opts = git2::RepositoryInitOptions::new();
        opts.initial_head("main");
        opts.bare(true);
        Repository::init_opts(path, &opts).unwrap()
    }

    fn setup_git_config(repo: &Repository) {
        let mut config = repo.config().unwrap();
        config.set_str("user.name", "Test").unwrap();
        config.set_str("user.email", "test@test.com").unwrap();
    }

    /// Convert a filesystem path to a `file://` URL.
    /// On Windows, backslashes are replaced with forward slashes and absolute
    /// paths get the required three-slash prefix (`file:///C:/...`).
    fn file_url(path: &Path) -> String {
        let s = path.to_string_lossy().replace('\\', "/");
        if s.starts_with('/') {
            format!("file://{s}")
        } else {
            // Windows absolute path, e.g. C:/Users/...
            format!("file:///{s}")
        }
    }

    /// Write a data file into a table directory (the kind auto_commit should track).
    fn write_data(dir: &Path, table: &str, file: &str, content: &str) {
        let table_dir = dir.join(table);
        fs::create_dir_all(&table_dir).unwrap();
        fs::write(table_dir.join(file), content).unwrap();
    }

    #[test]
    fn test_open_or_init_fresh_dir() {
        let dir = TempDir::new().unwrap();
        let repo = open_or_init_repo(dir.path()).unwrap();
        assert!(!repo.is_bare());
    }

    #[test]
    fn test_open_or_init_existing_repo() {
        let dir = TempDir::new().unwrap();
        init_repo(dir.path());
        let repo = open_or_init_repo(dir.path()).unwrap();
        assert!(!repo.is_bare());
    }

    #[test]
    fn test_open_or_init_commits_existing_data() {
        let dir = TempDir::new().unwrap();
        write_data(dir.path(), "feeds", "items_.jsonl", "{\"id\":\"a\"}\n");
        let repo = open_or_init_repo(dir.path()).unwrap();
        setup_git_config(&repo);
        assert!(repo.head().is_ok());
        assert!(is_clean(&repo).unwrap());
    }

    #[test]
    fn test_is_clean_on_clean_repo() {
        let dir = TempDir::new().unwrap();
        let repo = init_repo(dir.path());
        setup_git_config(&repo);
        write_data(dir.path(), "feeds", "items_.jsonl", "{\"id\":\"a\"}\n");
        auto_commit(&repo, "initial").unwrap();
        assert!(is_clean(&repo).unwrap());
    }

    #[test]
    fn test_is_clean_with_modified_data_file() {
        let dir = TempDir::new().unwrap();
        let repo = init_repo(dir.path());
        setup_git_config(&repo);
        write_data(dir.path(), "feeds", "items_.jsonl", "{\"id\":\"a\"}\n");
        auto_commit(&repo, "initial").unwrap();
        write_data(dir.path(), "feeds", "items_.jsonl", "{\"id\":\"b\"}\n");
        assert!(!is_clean(&repo).unwrap());
    }

    #[test]
    fn test_is_clean_with_new_data_file() {
        let dir = TempDir::new().unwrap();
        let repo = init_repo(dir.path());
        setup_git_config(&repo);
        write_data(dir.path(), "feeds", "items_.jsonl", "{\"id\":\"a\"}\n");
        auto_commit(&repo, "initial").unwrap();
        write_data(dir.path(), "posts", "items_a.jsonl", "{\"id\":\"p\"}\n");
        assert!(!is_clean(&repo).unwrap());
    }

    #[test]
    fn test_is_clean_ignores_lock_files() {
        let dir = TempDir::new().unwrap();
        let repo = init_repo(dir.path());
        setup_git_config(&repo);
        write_data(dir.path(), "feeds", "items_.jsonl", "{\"id\":\"a\"}\n");
        auto_commit(&repo, "initial").unwrap();
        fs::write(dir.path().join("feeds").join(".lock"), "").unwrap();
        assert!(is_clean(&repo).unwrap());
    }

    #[test]
    fn test_is_clean_ignores_unrelated_files() {
        let dir = TempDir::new().unwrap();
        let repo = init_repo(dir.path());
        setup_git_config(&repo);
        write_data(dir.path(), "feeds", "items_.jsonl", "{\"id\":\"a\"}\n");
        auto_commit(&repo, "initial").unwrap();
        fs::write(dir.path().join("random.txt"), "whatever").unwrap();
        assert!(is_clean(&repo).unwrap());
    }

    #[test]
    fn test_ensure_clean_on_clean_repo() {
        let dir = TempDir::new().unwrap();
        let repo = init_repo(dir.path());
        setup_git_config(&repo);
        write_data(dir.path(), "feeds", "items_.jsonl", "{\"id\":\"a\"}\n");
        auto_commit(&repo, "initial").unwrap();
        assert!(ensure_clean(&repo).is_ok());
    }

    #[test]
    fn test_ensure_clean_on_dirty_repo() {
        let dir = TempDir::new().unwrap();
        let repo = init_repo(dir.path());
        setup_git_config(&repo);
        write_data(dir.path(), "feeds", "items_.jsonl", "{\"id\":\"a\"}\n");
        auto_commit(&repo, "initial").unwrap();
        write_data(dir.path(), "feeds", "items_.jsonl", "{\"id\":\"b\"}\n");
        let err = ensure_clean(&repo).unwrap_err();
        assert!(
            format!("{err}").contains("uncommitted"),
            "error should mention uncommitted changes: {err}"
        );
    }

    #[test]
    fn test_auto_commit_with_changes() {
        let dir = TempDir::new().unwrap();
        let repo = init_repo(dir.path());
        setup_git_config(&repo);
        write_data(dir.path(), "feeds", "items_.jsonl", "{\"id\":\"a\"}\n");
        auto_commit(&repo, "test commit").unwrap();
        assert!(is_clean(&repo).unwrap());

        let head = repo.head().unwrap().peel_to_commit().unwrap();
        assert_eq!(head.message().unwrap(), "test commit");
    }

    #[test]
    fn test_auto_commit_no_changes() {
        let dir = TempDir::new().unwrap();
        let repo = init_repo(dir.path());
        setup_git_config(&repo);
        write_data(dir.path(), "feeds", "items_.jsonl", "{\"id\":\"a\"}\n");
        auto_commit(&repo, "first").unwrap();

        let head1 = repo.head().unwrap().peel_to_commit().unwrap().id();
        auto_commit(&repo, "second").unwrap();
        let head2 = repo.head().unwrap().peel_to_commit().unwrap().id();

        assert_eq!(head1, head2, "no new commit when nothing changed");
    }

    #[test]
    fn test_auto_commit_does_not_stage_lock_files() {
        let dir = TempDir::new().unwrap();
        let repo = init_repo(dir.path());
        setup_git_config(&repo);

        let table_dir = dir.path().join("feeds");
        fs::create_dir_all(&table_dir).unwrap();
        fs::write(
            table_dir.join("items_.jsonl"),
            "{\"id\":\"aa\",\"url\":\"https://example.com\"}\n",
        )
        .unwrap();
        fs::write(table_dir.join(".lock"), "").unwrap();

        auto_commit(&repo, "add data").unwrap();

        let head = repo.head().unwrap().peel_to_commit().unwrap();
        let tree = head.tree().unwrap();
        let feeds_tree = tree
            .get_name("feeds")
            .unwrap()
            .to_object(&repo)
            .unwrap()
            .peel_to_tree()
            .unwrap();
        assert!(
            feeds_tree.get_name(".lock").is_none(),
            ".lock file should not be committed"
        );
        assert!(
            feeds_tree.get_name("items_.jsonl").is_some(),
            "data file should be committed"
        );
    }

    #[test]
    fn test_auto_commit_does_not_stage_unrelated_files() {
        let dir = TempDir::new().unwrap();
        let repo = init_repo(dir.path());
        setup_git_config(&repo);

        let table_dir = dir.path().join("feeds");
        fs::create_dir_all(&table_dir).unwrap();
        fs::write(
            table_dir.join("items_.jsonl"),
            "{\"id\":\"aa\",\"url\":\"https://example.com\"}\n",
        )
        .unwrap();
        fs::write(dir.path().join("random.txt"), "should not be committed").unwrap();

        auto_commit(&repo, "add data").unwrap();

        let head = repo.head().unwrap().peel_to_commit().unwrap();
        let tree = head.tree().unwrap();
        assert!(
            tree.get_name("random.txt").is_none(),
            "unrelated files should not be committed"
        );
        assert!(
            tree.get_name("feeds").is_some(),
            "table directory should be committed"
        );
    }

    fn names(names: &[&str]) -> Vec<String> {
        names.iter().map(|n| n.to_string()).collect()
    }

    #[rstest]
    #[case::empty_remote("main", &[], None, None)]
    #[case::only_branch_wins("master", &["main"], None, Some("main"))]
    #[case::only_branch_is_local("main", &["main"], None, Some("main"))]
    #[case::several_default_wins("master", &["main", "master"], Some("main"), Some("main"))]
    #[case::several_unknown_default_falls_back_to_local(
        "master",
        &["main", "master"],
        Some("gone"),
        Some("master")
    )]
    #[case::several_no_default_falls_back_to_local(
        "master",
        &["main", "master"],
        None,
        Some("master")
    )]
    #[case::several_nothing_matches("trunk", &["main", "master"], None, None)]
    fn test_pick_remote_branch(
        #[case] local: &str,
        #[case] remote: &[&str],
        #[case] default: Option<&str>,
        #[case] expected: Option<&str>,
    ) {
        let picked = pick_remote_branch(local, &names(remote), default);
        assert_eq!(picked.as_deref(), expected);
    }

    /// A repo on `master` with one commit, plus fake tracking refs for `remote`.
    fn repo_with_tracking_refs(remote: &[&str]) -> (TempDir, Repository) {
        let dir = TempDir::new().unwrap();
        let mut opts = git2::RepositoryInitOptions::new();
        opts.initial_head("master");
        let repo = Repository::init_opts(dir.path(), &opts).unwrap();
        setup_git_config(&repo);
        write_data(dir.path(), "feeds", "items_.jsonl", "{\"id\":\"a\"}\n");
        auto_commit(&repo, "initial").unwrap();
        let oid = repo.head().unwrap().target().unwrap();
        for name in remote {
            repo.reference(&format!("refs/remotes/origin/{name}"), oid, false, "test")
                .unwrap();
        }
        (dir, repo)
    }

    fn head_branch(repo: &Repository) -> String {
        repo.head().unwrap().shorthand().unwrap().to_string()
    }

    fn never_asked() -> anyhow::Result<Option<String>> {
        panic!("the remote should not be asked for its default branch");
    }

    #[test]
    fn test_adopt_renames_to_the_only_remote_branch_without_asking() {
        let (_dir, repo) = repo_with_tracking_refs(&["trunk"]);
        adopt_remote_branch(&repo, never_asked).unwrap();
        assert_eq!(head_branch(&repo), "trunk");
    }

    #[test]
    fn test_adopt_asks_the_remote_once_then_uses_the_cache() {
        let (_dir, repo) = repo_with_tracking_refs(&["main", "master"]);
        let mut asked = 0;
        adopt_remote_branch(&repo, || {
            asked += 1;
            Ok(Some("main".to_string()))
        })
        .unwrap();
        assert_eq!(asked, 1);
        assert_eq!(head_branch(&repo), "main");
        let cached = repo.find_reference("refs/remotes/origin/HEAD").unwrap();
        assert_eq!(
            cached.symbolic_target().unwrap(),
            Some("refs/remotes/origin/main")
        );

        // Back on master: the cached default is used, with no second question.
        repo.find_branch("main", git2::BranchType::Local)
            .unwrap()
            .rename("master", false)
            .unwrap();
        adopt_remote_branch(&repo, never_asked).unwrap();
        assert_eq!(head_branch(&repo), "main");
    }

    #[test]
    fn test_adopt_ignores_a_cached_default_that_no_longer_exists() {
        let (_dir, repo) = repo_with_tracking_refs(&["main", "master"]);
        repo.reference_symbolic(
            "refs/remotes/origin/HEAD",
            "refs/remotes/origin/gone",
            true,
            "test",
        )
        .unwrap();
        adopt_remote_branch(&repo, || Ok(Some("main".to_string()))).unwrap();
        assert_eq!(head_branch(&repo), "main");
    }

    #[test]
    fn test_adopt_skips_detached_head() {
        let (_dir, repo) = repo_with_tracking_refs(&["main"]);
        let oid = repo.head().unwrap().target().unwrap();
        repo.set_head_detached(oid).unwrap();
        adopt_remote_branch(&repo, never_asked).unwrap();
        assert!(repo.head_detached().unwrap());
        assert!(repo.find_branch("master", git2::BranchType::Local).is_ok());
        assert!(repo.find_branch("main", git2::BranchType::Local).is_err());
    }

    #[test]
    fn test_adopt_skips_unborn_head() {
        let (_dir, source) = repo_with_tracking_refs(&[]);
        let commit = source.head().unwrap().peel_to_commit().unwrap();
        let dir = TempDir::new().unwrap();
        let repo = init_repo(dir.path());
        // Copy one commit over so a tracking ref has something to point at.
        let tree_oid = repo.treebuilder(None).unwrap().write().unwrap();
        let tree = repo.find_tree(tree_oid).unwrap();
        let sig = commit.author();
        let oid = repo.commit(None, &sig, &sig, "remote", &tree, &[]).unwrap();
        repo.reference("refs/remotes/origin/trunk", oid, false, "test")
            .unwrap();

        adopt_remote_branch(&repo, never_asked).unwrap();

        assert!(repo.head().is_err(), "HEAD should still be unborn");
        assert!(repo.find_branch("trunk", git2::BranchType::Local).is_err());
    }

    #[test]
    fn test_has_remote_branch_false() {
        let dir = TempDir::new().unwrap();
        let repo = init_repo(dir.path());
        assert!(!has_remote_branch(&repo));
    }

    #[test]
    fn test_merge_ours_diverged() {
        let origin_dir = TempDir::new().unwrap();
        let _origin = init_bare_repo(origin_dir.path());

        let clone_dir = TempDir::new().unwrap();
        let repo = init_repo(clone_dir.path());
        setup_git_config(&repo);

        repo.remote("origin", &file_url(origin_dir.path())).unwrap();

        write_data(
            clone_dir.path(),
            "feeds",
            "items_.jsonl",
            "{\"id\":\"a\"}\n",
        );
        auto_commit(&repo, "initial").unwrap();
        push(clone_dir.path()).unwrap();

        let other_dir = TempDir::new().unwrap();
        let other_output = Command::new("git")
            .args([
                "clone",
                &file_url(origin_dir.path()),
                &other_dir.path().to_string_lossy(),
            ])
            .output()
            .unwrap();
        assert!(
            other_output.status.success(),
            "clone failed: {}",
            String::from_utf8_lossy(&other_output.stderr)
        );

        Command::new("git")
            .args([
                "-C",
                &other_dir.path().to_string_lossy(),
                "config",
                "user.name",
                "Other",
            ])
            .output()
            .unwrap();
        Command::new("git")
            .args([
                "-C",
                &other_dir.path().to_string_lossy(),
                "config",
                "user.email",
                "other@test.com",
            ])
            .output()
            .unwrap();

        write_data(
            other_dir.path(),
            "posts",
            "items_b.jsonl",
            "{\"id\":\"b\"}\n",
        );
        Command::new("git")
            .args(["-C", &other_dir.path().to_string_lossy(), "add", "."])
            .output()
            .unwrap();
        Command::new("git")
            .args([
                "-C",
                &other_dir.path().to_string_lossy(),
                "commit",
                "-m",
                "other commit",
            ])
            .output()
            .unwrap();
        push(other_dir.path()).unwrap();

        write_data(
            clone_dir.path(),
            "posts",
            "items_c.jsonl",
            "{\"id\":\"c\"}\n",
        );
        auto_commit(&repo, "local commit").unwrap();

        fetch(clone_dir.path()).unwrap();

        merge_ours(&repo).unwrap();

        let head = repo.head().unwrap().peel_to_commit().unwrap();
        assert_eq!(head.parent_count(), 2, "merge commit should have 2 parents");

        let posts_tree = head
            .tree()
            .unwrap()
            .get_name("posts")
            .unwrap()
            .to_object(&repo)
            .unwrap()
            .peel_to_tree()
            .unwrap();
        assert!(
            posts_tree.get_name("items_c.jsonl").is_some(),
            "merge should keep local tree"
        );
    }

    fn setup_remote_with_table(table_name: &str, files: &[(&str, &str)]) -> (TempDir, Repository) {
        let origin_dir = TempDir::new().unwrap();
        let _origin = init_bare_repo(origin_dir.path());

        let clone_dir = TempDir::new().unwrap();
        let repo = init_repo(clone_dir.path());
        setup_git_config(&repo);

        repo.remote("origin", &file_url(origin_dir.path())).unwrap();

        let other_dir = TempDir::new().unwrap();
        let other_output = Command::new("git")
            .args([
                "clone",
                &file_url(origin_dir.path()),
                &other_dir.path().to_string_lossy(),
            ])
            .output()
            .unwrap();
        let _ = other_output;

        let other_repo = match Repository::open(other_dir.path()) {
            Ok(r) => r,
            Err(_) => {
                let r = init_repo(other_dir.path());
                r.remote("origin", &file_url(origin_dir.path())).unwrap();
                r
            }
        };

        let mut config = other_repo.config().unwrap();
        config.set_str("user.name", "Other").unwrap();
        config.set_str("user.email", "other@test.com").unwrap();

        let table_dir = other_dir.path().join(table_name);
        fs::create_dir_all(&table_dir).unwrap();
        for (fname, content) in files {
            fs::write(table_dir.join(fname), content).unwrap();
        }
        auto_commit(&other_repo, "add table data").unwrap();
        push(other_dir.path()).unwrap();

        fetch(clone_dir.path()).unwrap();

        (clone_dir, repo)
    }

    #[test]
    fn test_read_remote_table_one_shard() {
        let content = "{\"id\":\"aa\",\"title\":\"Remote Item\"}\n";
        let (_dir, repo) = setup_remote_with_table("test_table", &[("items_.jsonl", content)]);

        let rows: HashMap<String, Row<GitTestItem>> =
            read_remote_table(&repo, "test_table").unwrap();
        assert_eq!(rows.len(), 1);
        assert!(rows.contains_key("aa"));
    }

    #[test]
    fn test_read_remote_table_multiple_shards() {
        let content1 = "{\"id\":\"aa\",\"title\":\"Item A\"}\n";
        let content2 = "{\"id\":\"bb\",\"title\":\"Item B\"}\n";
        let (_dir, repo) = setup_remote_with_table(
            "test_table",
            &[("items_a.jsonl", content1), ("items_b.jsonl", content2)],
        );

        let rows: HashMap<String, Row<GitTestItem>> =
            read_remote_table(&repo, "test_table").unwrap();
        assert_eq!(rows.len(), 2);
    }

    #[test]
    fn test_read_remote_table_missing_dir() {
        let origin_dir = TempDir::new().unwrap();
        let _origin = init_bare_repo(origin_dir.path());

        let clone_dir = TempDir::new().unwrap();
        let repo = init_repo(clone_dir.path());
        setup_git_config(&repo);

        let rows: HashMap<String, Row<GitTestItem>> =
            read_remote_table(&repo, "nonexistent").unwrap();
        assert!(rows.is_empty());
    }

    #[test]
    fn test_read_remote_table_corrupted_jsonl() {
        let content = "not valid json\n";
        let (_dir, repo) = setup_remote_with_table("test_table", &[("items_.jsonl", content)]);

        let result: anyhow::Result<HashMap<String, Row<GitTestItem>>> =
            read_remote_table(&repo, "test_table");
        assert!(result.is_err());
    }

    #[test]
    fn test_is_remote_ancestor_when_ahead() {
        let origin_dir = TempDir::new().unwrap();
        let _origin = init_bare_repo(origin_dir.path());

        let clone_dir = TempDir::new().unwrap();
        let repo = init_repo(clone_dir.path());
        setup_git_config(&repo);
        repo.remote("origin", &file_url(origin_dir.path())).unwrap();

        write_data(
            clone_dir.path(),
            "feeds",
            "items_.jsonl",
            "{\"id\":\"a\"}\n",
        );
        auto_commit(&repo, "initial").unwrap();
        push(clone_dir.path()).unwrap();
        fetch(clone_dir.path()).unwrap();

        write_data(
            clone_dir.path(),
            "feeds",
            "items_.jsonl",
            "{\"id\":\"b\"}\n",
        );
        auto_commit(&repo, "local ahead").unwrap();

        assert!(is_remote_ancestor(&repo).unwrap());
    }

    #[test]
    fn test_is_remote_ancestor_when_diverged() {
        let origin_dir = TempDir::new().unwrap();
        let _origin = init_bare_repo(origin_dir.path());

        let clone_dir = TempDir::new().unwrap();
        let repo = init_repo(clone_dir.path());
        setup_git_config(&repo);
        repo.remote("origin", &file_url(origin_dir.path())).unwrap();

        write_data(
            clone_dir.path(),
            "feeds",
            "items_.jsonl",
            "{\"id\":\"a\"}\n",
        );
        auto_commit(&repo, "initial").unwrap();
        push(clone_dir.path()).unwrap();

        let other_dir = TempDir::new().unwrap();
        let other_output = Command::new("git")
            .args([
                "clone",
                &file_url(origin_dir.path()),
                &other_dir.path().to_string_lossy().as_ref(),
            ])
            .output()
            .unwrap();
        assert!(other_output.status.success());
        Command::new("git")
            .args([
                "-C",
                &other_dir.path().to_string_lossy(),
                "config",
                "user.name",
                "Other",
            ])
            .output()
            .unwrap();
        Command::new("git")
            .args([
                "-C",
                &other_dir.path().to_string_lossy(),
                "config",
                "user.email",
                "o@t.com",
            ])
            .output()
            .unwrap();
        write_data(
            other_dir.path(),
            "posts",
            "items_b.jsonl",
            "{\"id\":\"b\"}\n",
        );
        Command::new("git")
            .args(["-C", &other_dir.path().to_string_lossy(), "add", "."])
            .output()
            .unwrap();
        Command::new("git")
            .args([
                "-C",
                &other_dir.path().to_string_lossy(),
                "commit",
                "-m",
                "remote",
            ])
            .output()
            .unwrap();
        push(other_dir.path()).unwrap();

        write_data(
            clone_dir.path(),
            "posts",
            "items_c.jsonl",
            "{\"id\":\"c\"}\n",
        );
        auto_commit(&repo, "local diverge").unwrap();

        fetch(clone_dir.path()).unwrap();

        assert!(!is_remote_ancestor(&repo).unwrap());
    }

    #[test]
    fn test_is_remote_ancestor_when_equal() {
        let origin_dir = TempDir::new().unwrap();
        let _origin = init_bare_repo(origin_dir.path());

        let clone_dir = TempDir::new().unwrap();
        let repo = init_repo(clone_dir.path());
        setup_git_config(&repo);
        repo.remote("origin", &file_url(origin_dir.path())).unwrap();

        write_data(
            clone_dir.path(),
            "feeds",
            "items_.jsonl",
            "{\"id\":\"a\"}\n",
        );
        auto_commit(&repo, "initial").unwrap();
        push(clone_dir.path()).unwrap();
        fetch(clone_dir.path()).unwrap();

        assert!(!is_remote_ancestor(&repo).unwrap());
    }

    #[test]
    fn test_is_remote_ancestor_no_remote_branch() {
        let dir = TempDir::new().unwrap();
        let repo = init_repo(dir.path());
        setup_git_config(&repo);

        write_data(dir.path(), "feeds", "items_.jsonl", "{\"id\":\"a\"}\n");
        auto_commit(&repo, "initial").unwrap();

        assert!(!is_remote_ancestor(&repo).unwrap());
    }
}
