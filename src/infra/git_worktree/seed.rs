use super::*;
use crate::ports::workspace::SeedReport;
use cap_fs_ext::{DirExt, FollowSymlinks, OpenOptionsFollowExt};
use cap_std::fs::{Dir, OpenOptions};
use gix_ignore::{Search, glob::pattern::Case};
use std::io::{self, Read, Write};
use std::path::Component;
use std::sync::{
    Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::time::Instant;
use tokio_util::sync::CancellationToken;

const PARALLEL_FILES: usize = 4;
const DEFAULT_SEED_SECONDS: u32 = 300;
const VCS: &[&str] = &[".git", ".hg", ".svn", ".bzr", "_darcs", "CVS", ".jj"];

impl GitWorkspaceManager {
    pub(super) async fn seed_cache(
        &self,
        workspace: &ProvisionedWorkspace,
        patterns: Option<&[String]>,
        cancel: &CancellationToken,
    ) -> SeedReport {
        if !workspace.owned || workspace.mode != WorkspaceMode::GitWorktree {
            return SeedReport::skipped("workspace is not a new acpee worktree");
        }
        let start = Instant::now();
        match self.seed_patterns(workspace, patterns, cancel, start).await {
            Ok(report) => report,
            Err(error) => SeedReport::Error {
                error: error.to_string(),
            },
        }
    }

    async fn seed_patterns(
        &self,
        workspace: &ProvisionedWorkspace,
        patterns: Option<&[String]>,
        cancel: &CancellationToken,
        start: Instant,
    ) -> Result<SeedReport, AppError> {
        let config = match patterns {
            Some(lines) => lines.join("\n").into_bytes(),
            None => {
                let path = workspace.repo_root.join(".worktreeinclude");
                match std::fs::symlink_metadata(&path) {
                    Ok(m) if m.is_file() && !inventory::is_link(&m) => {
                        tokio::fs::read(path).await?
                    }
                    Err(e) if e.kind() == io::ErrorKind::NotFound => Vec::new(),
                    Err(e) => return Err(e.into()),
                    _ => {
                        return Err(AppError::Workspace(
                            ".worktreeinclude must be a regular file".into(),
                        ));
                    }
                }
            }
        };
        let mut matcher = Search::default();
        matcher.add_patterns_buffer(&config, ".worktreeinclude", None, Default::default())?;
        if matcher.patterns.iter().all(|list| list.patterns.is_empty()) {
            return Ok(SeedReport::skipped("no include patterns"));
        }
        let seconds = match std::env::var_os("ACPEE_SEED_TIMEOUT_SECS") {
            None => DEFAULT_SEED_SECONDS,
            Some(s) => s
                .to_str()
                .and_then(|v| v.parse::<u32>().ok())
                .filter(|n| *n > 0)
                .ok_or_else(|| {
                    AppError::Workspace(
                        "ACPEE_SEED_TIMEOUT_SECS must be a positive number of seconds".into(),
                    )
                })?,
        };
        let deadline = start + Duration::from_secs(seconds.into());
        let candidates = self
            .git_with(
                &workspace.repo_root,
                &[
                    "ls-files",
                    "--others",
                    "--ignored",
                    "--exclude-standard",
                    "--directory",
                    "-z",
                ],
                cancel,
                GitOptions::limited(deadline.saturating_duration_since(Instant::now())),
            )
            .await?
            .stdout;
        let batch = SeedBatch {
            source: Dir::open_ambient_dir(&workspace.repo_root, cap_std::ambient_authority())?,
            dest: Dir::open_ambient_dir(&workspace.cwd, cap_std::ambient_authority())?,
            deadline,
            cancel: cancel.clone(),
            stopped: AtomicBool::new(false),
            allow_full_copy: std::env::var_os("ACPEE_SEED_ALLOW_FULL_COPY")
                .is_some_and(|s| s == "1"),
            created: Mutex::default(),
        };
        tokio::task::spawn_blocking(move || batch.run(&matcher, &candidates, start))
            .await
            .map_err(|e| AppError::Workspace(e.to_string()))
    }
}

struct SeedBatch {
    source: Dir,
    dest: Dir,
    deadline: Instant,
    cancel: CancellationToken,
    stopped: AtomicBool,
    allow_full_copy: bool,
    created: Mutex<Vec<(PathBuf, bool)>>,
}

#[derive(Default)]
struct Counts {
    files: u64,
    bytes: u64,
    reflinked: u64,
}

impl SeedBatch {
    fn check(&self) -> io::Result<()> {
        if Instant::now() >= self.deadline {
            Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "seed time limit exceeded",
            ))
        } else if self.cancel.is_cancelled() || self.stopped.load(Ordering::Relaxed) {
            Err(io::Error::new(io::ErrorKind::Interrupted, "seed cancelled"))
        } else {
            Ok(())
        }
    }

    fn run(&self, matcher: &Search, candidates: &[u8], start: Instant) -> SeedReport {
        let error = match self.copy_candidates(matcher, candidates) {
            Ok(count) => {
                return SeedReport::Copied {
                    files: count.files,
                    bytes: count.bytes,
                    reflinked: count.reflinked,
                    millis: u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX),
                };
            }
            Err(error) => error,
        };
        for (path, dir) in self
            .created
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .rev()
        {
            let removed = if *dir {
                self.dest.remove_dir(path)
            } else {
                self.dest.remove_file_or_symlink(path)
            };
            if let Err(e) = removed {
                tracing::warn!(%e,path=%path.display(),"seed rollback");
            }
        }
        if error.kind() == io::ErrorKind::Unsupported {
            SeedReport::skipped(&error.to_string())
        } else {
            SeedReport::Error {
                error: error.to_string(),
            }
        }
    }

    fn record(&self, path: &Path, dir: bool) {
        self.created
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push((path.to_owned(), dir));
    }

    fn copy_candidates(&self, matcher: &Search, candidates: &[u8]) -> io::Result<Counts> {
        let mut files = Vec::new();
        for raw in candidates.split(|b| *b == 0).filter(|s| !s.is_empty()) {
            #[cfg(unix)]
            let path = {
                use std::os::unix::ffi::OsStrExt;
                PathBuf::from(std::ffi::OsStr::from_bytes(raw))
            };
            #[cfg(not(unix))]
            let path = PathBuf::from(std::str::from_utf8(raw).map_err(io::Error::other)?);
            if path
                .components()
                .any(|c| !matches!(c, Component::Normal(_)))
            {
                return Err(io::Error::other("invalid Git candidate path"));
            }
            if self.safe_parents(&path)? {
                self.collect(matcher, &path, &mut files)?;
            }
        }
        let mut total = Counts::default();
        std::thread::scope(|scope| {
            let chunks = files.chunks(files.len().div_ceil(PARALLEL_FILES).max(1));
            let workers: Vec<_> = chunks
                .map(|paths| {
                    scope.spawn(move || {
                        let mut count = Counts::default();
                        for path in paths {
                            self.check()?;
                            if let Err(e) = self.copy_file(path, &mut count) {
                                self.stopped.store(true, Ordering::Relaxed);
                                return Err(e);
                            }
                        }
                        Ok(count)
                    })
                })
                .collect();
            let mut failure = None;
            for worker in workers {
                match worker
                    .join()
                    .map_err(|_| io::Error::other("seed worker exited"))?
                {
                    Ok(c) => {
                        total.files += c.files;
                        total.bytes += c.bytes;
                        total.reflinked += c.reflinked;
                    }
                    Err(e) if failure.is_none() || e.kind() != io::ErrorKind::Interrupted => {
                        failure = Some(e)
                    }
                    Err(_) => {}
                }
            }
            failure.map_or_else(|| self.check().map(|()| total), Err)
        })
    }

    fn safe_parents(&self, path: &Path) -> io::Result<bool> {
        for parent in path
            .ancestors()
            .skip(1)
            .take_while(|p| !p.as_os_str().is_empty())
        {
            let m = self.source.symlink_metadata(parent)?;
            if !m.is_dir() || reparse(&m) || self.repository(parent)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn repository(&self, path: &Path) -> io::Result<bool> {
        if vcs_name(path) {
            return Ok(true);
        }
        for name in VCS {
            if exists(&self.source, &path.join(name))? {
                return Ok(true);
            }
        }
        Ok(exists(&self.source, &path.join("HEAD"))?
            && exists(&self.source, &path.join("objects"))?
            && exists(&self.source, &path.join("refs"))?)
    }

    fn collect(&self, matcher: &Search, path: &Path, files: &mut Vec<PathBuf>) -> io::Result<()> {
        self.check()?;
        if vcs_name(path) {
            return Ok(());
        }
        let meta = self.source.symlink_metadata(path)?;
        let dir = meta.is_dir() && !reparse(&meta);
        if dir && self.repository(path)? {
            return Ok(());
        }
        let included = selected(matcher, path, dir);
        if dir {
            if included && !self.ensure_dirs(path)? {
                return Ok(());
            }
            for item in self.source.read_dir(path)? {
                self.collect(matcher, &path.join(item?.file_name()), files)?;
            }
        } else if (meta.file_type().is_symlink() || meta.is_file() && !reparse(&meta))
            && included
            && self.ensure_dirs(path.parent().unwrap_or(Path::new("")))?
            && !exists(&self.dest, path)?
        {
            files.push(path.to_owned());
        }
        Ok(())
    }

    fn ensure_dirs(&self, path: &Path) -> io::Result<bool> {
        let mut current = PathBuf::new();
        for part in path.components() {
            current.push(part);
            match self.dest.symlink_metadata(&current) {
                Ok(m) if m.is_dir() && !reparse(&m) => {}
                Ok(_) => return Ok(false),
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    self.dest.create_dir(&current)?;
                    self.record(&current, true);
                }
                Err(e) => return Err(e),
            }
        }
        Ok(true)
    }

    fn copy_file(&self, path: &Path, count: &mut Counts) -> io::Result<()> {
        let meta = self.source.symlink_metadata(path)?;
        if meta.file_type().is_symlink() {
            let target = self.source.read_link_contents(path)?;
            #[cfg(unix)]
            self.dest.symlink_contents(target, path)?;
            #[cfg(windows)]
            {
                use cap_std::fs::MetadataExt;
                const FILE_ATTRIBUTE_DIRECTORY: u32 = 0x10;
                // Keep the confined parent directory handle open while the Windows
                // symlink API uses its absolute name. Preserve absolute link targets too.
                let parent = self
                    .dest
                    .open_dir(
                        path.parent()
                            .filter(|p| !p.as_os_str().is_empty())
                            .unwrap_or(Path::new(".")),
                    )?
                    .into_std_file();
                let name = path
                    .file_name()
                    .ok_or_else(|| io::Error::other("missing link name"))?;
                let dest = winx::file::get_file_path(&parent)?.join(name);
                if meta.file_attributes() & FILE_ATTRIBUTE_DIRECTORY != 0 {
                    std::os::windows::fs::symlink_dir(target, dest)?;
                } else {
                    std::os::windows::fs::symlink_file(target, dest)?;
                }
            }
            self.record(path, false);
            self.dest
                .set_symlink_times(path, None, Some(meta.modified()?.into()))?;
            count.files += 1;
            return Ok(());
        }
        let mut from = self
            .source
            .open_with(
                path,
                OpenOptions::new().read(true).follow(FollowSymlinks::No),
            )?
            .into_std();
        let meta = from.metadata()?;
        match reflink_copy::reflink_file_to_dir(&from, &self.dest, path) {
            Ok(()) => {
                self.record(path, false);
                count.reflinked += 1;
                self.dest.set_symlink_times(
                    path,
                    None,
                    Some(cap_std::time::SystemTime::from_std(meta.modified()?).into()),
                )?;
            }
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => return Ok(()),
            Err(e) if !self.allow_full_copy => {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    format!(
                        "could not reflink {}: {e}; full copy disabled",
                        path.display()
                    ),
                ));
            }
            Err(_) => {
                let mut to = self
                    .dest
                    .open_with(path, OpenOptions::new().write(true).create_new(true))?
                    .into_std();
                self.record(path, false);
                let mut buf = vec![0; 128 * 1024];
                loop {
                    self.check()?;
                    let n = from.read(&mut buf)?;
                    if n == 0 {
                        break;
                    }
                    to.write_all(&buf[..n])?;
                }
                to.set_modified(meta.modified()?)?;
                to.set_permissions(meta.permissions())?;
            }
        }
        count.files += 1;
        count.bytes += meta.len();
        Ok(())
    }
}

fn selected(matcher: &Search, path: &Path, dir: bool) -> bool {
    path.ancestors()
        .take_while(|p| !p.as_os_str().is_empty())
        .filter_map(|ancestor| {
            #[cfg(unix)]
            let bytes = ancestor.as_os_str().as_encoded_bytes();
            #[cfg(not(unix))]
            let normalized = ancestor.to_string_lossy().replace('\\', "/");
            #[cfg(not(unix))]
            let bytes = normalized.as_bytes();
            matcher
                .pattern_matching_relative_path(
                    bytes.into(),
                    Some(dir || ancestor != path),
                    Case::Sensitive,
                )
                .map(|m| (m.sequence_number, !m.pattern.is_negative()))
        })
        .max_by_key(|(line, _)| *line)
        .is_some_and(|(_, included)| included)
}

fn vcs_name(path: &Path) -> bool {
    path.file_name()
        .and_then(|n| n.to_str())
        .is_some_and(|name| VCS.iter().any(|v| name.eq_ignore_ascii_case(v)))
}

fn exists(dir: &Dir, path: &Path) -> io::Result<bool> {
    match dir.symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

fn reparse(meta: &cap_std::fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use cap_std::fs::MetadataExt;
        meta.file_attributes() & 0x400 != 0
    }
    #[cfg(not(windows))]
    meta.file_type().is_symlink()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn fixture(src: &Path, dst: &Path) -> io::Result<SeedBatch> {
        Ok(SeedBatch {
            source: Dir::open_ambient_dir(src, cap_std::ambient_authority())?,
            dest: Dir::open_ambient_dir(dst, cap_std::ambient_authority())?,
            deadline: Instant::now() + Duration::from_secs(30),
            cancel: CancellationToken::new(),
            stopped: AtomicBool::new(false),
            allow_full_copy: true,
            created: Mutex::default(),
        })
    }

    #[test]
    fn failed_seed_rolls_back_created_entries_and_preserves_existing_files() -> io::Result<()> {
        let src = tempfile::tempdir()?;
        let dst = tempfile::tempdir()?;
        fs::create_dir(src.path().join("cache"))?;
        fs::write(dst.path().join("preexisting"), "original")?;
        fs::write(src.path().join("preexisting"), "changed")?;
        let batch = fixture(src.path(), dst.path())?;
        let matcher = Search::from_overrides(["*"], Default::default());
        let report = batch.run(&matcher, b"cache/\0preexisting\0vanished\0", Instant::now());
        assert!(matches!(report, SeedReport::Error { .. }));
        assert!(!dst.path().join("cache").exists());
        assert_eq!(
            fs::read_to_string(dst.path().join("preexisting"))?,
            "original"
        );
        let mut expired = fixture(src.path(), dst.path())?;
        expired.deadline = Instant::now();
        assert!(
            matches!(expired.run(&matcher,b"preexisting\0",Instant::now()),SeedReport::Error{error} if error.contains("time limit"))
        );
        Ok(())
    }

    #[test]
    fn seed_never_writes_through_a_destination_symlink() -> io::Result<()> {
        let src = tempfile::tempdir()?;
        let dst = tempfile::tempdir()?;
        let external = tempfile::tempdir()?;
        fs::create_dir(src.path().join("cache"))?;
        fs::write(src.path().join("cache").join("secret"), "never escapes")?;
        #[cfg(unix)]
        std::os::unix::fs::symlink(external.path(), dst.path().join("cache"))?;
        #[cfg(windows)]
        {
            if let Err(error) =
                std::os::windows::fs::symlink_dir(external.path(), dst.path().join("cache"))
            {
                if error.raw_os_error() == Some(1314) {
                    return Ok(());
                }
                return Err(error);
            }
        }
        let batch = fixture(src.path(), dst.path())?;
        let matcher = Search::from_overrides(["cache/"], Default::default());
        assert!(matches!(
            batch.run(&matcher, b"cache/\0", Instant::now()),
            SeedReport::Copied { files: 0, .. }
        ));
        assert!(!external.path().join("secret").exists());
        Ok(())
    }
}
