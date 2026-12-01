use super::inventory::{is_link, normalized, valid_id};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{SystemTime, UNIX_EPOCH};

const MARKER: &str = ".acpee-trash-v1";

pub(super) fn entry_name(name: &str) -> bool {
    name.rsplit_once('-')
        .is_some_and(|(id, time)| valid_id(id) && time.parse::<u128>().is_ok())
}

#[derive(Clone)]
pub(super) struct Trash {
    root: PathBuf,
    state: PathBuf,
}

impl Trash {
    pub(super) fn for_state(state: &Path) -> Option<Self> {
        let state = normalized(state);
        let default = crate::infra::state_path::default_root();
        let root = std::env::var_os("ACPEE_TRASH_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                let root = default.join("trash");
                if normalized(&root).starts_with(&state) {
                    default.with_file_name("acpee-trash")
                } else {
                    root
                }
            });
        if !root.is_absolute() || fs::symlink_metadata(&root).is_ok_and(|m| is_link(&m)) {
            return None;
        }
        let root = normalized(&root);
        (!root.starts_with(&state) && !state.starts_with(&root)).then_some(Self { root, state })
    }

    fn marked(&self) -> bool {
        let Ok(meta) = fs::symlink_metadata(&self.root) else {
            return false;
        };
        if !meta.is_dir() || is_link(&meta) {
            return false;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if meta.uid() != rustix::process::geteuid().as_raw() || meta.mode() & 0o077 != 0 {
                return false;
            }
        }
        fs::symlink_metadata(self.root.join(MARKER)).is_ok_and(|m| m.is_file() && !is_link(&m))
    }

    fn prepare(&self) -> io::Result<()> {
        if self.marked() {
            return Ok(());
        }
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.recursive(true).create(&self.root)?;
        if is_link(&fs::symlink_metadata(&self.root)?)
            || fs::read_dir(&self.root)?.next().is_some() && !self.marked()
        {
            return Err(io::Error::other("trash must be a dedicated directory"));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&self.root, fs::Permissions::from_mode(0o700))?;
        }
        match fs::File::create_new(self.root.join(MARKER)) {
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists && self.marked() => Ok(()),
            result => result.map(drop),
        }
    }

    pub(super) fn relocate(&self, id: &str, from: &Path) -> io::Result<PathBuf> {
        if !valid_id(id) {
            return Err(io::Error::other("invalid workspace ID"));
        }
        self.prepare()?;
        let millis = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(io::Error::other)?
            .as_millis();
        let to = self.root.join(format!("{id}-{millis}"));
        fs::rename(from, &to)?;
        Ok(to)
    }

    fn entries(&self) -> impl Iterator<Item = PathBuf> + '_ {
        fs::read_dir(&self.root)
            .into_iter()
            .flatten()
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_str().is_some_and(entry_name))
            .map(|e| e.path())
    }

    pub(super) fn pending(&self, sweep: bool) -> bool {
        let pending = self.marked() && self.entries().next().is_some();
        if pending
            && sweep
            && let Err(error) = self.launch()
        {
            tracing::warn!(%error, "could not start trash removal");
        }
        pending
    }

    fn launch(&self) -> io::Result<()> {
        let exe = std::env::current_exe()?;
        let mut cmd = background_command(&exe);
        let mut child = cmd
            .arg("--state-dir")
            .arg(&self.state)
            .arg("drain-trash")
            .env("ACPEE_TRASH_DIR", &self.root)
            .current_dir(&self.root)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?;
        std::thread::spawn(move || {
            let _ = child.wait();
        });
        Ok(())
    }
}

fn background_command(exe: &Path) -> Command {
    #[cfg(target_os = "macos")]
    if Path::new("/usr/bin/taskpolicy").exists() {
        let mut cmd = Command::new("/usr/bin/taskpolicy");
        cmd.arg("-b").arg(exe);
        return cmd;
    }
    #[cfg(target_os = "linux")]
    if Path::new("/usr/bin/nice").exists() {
        let mut cmd = Command::new("/usr/bin/nice");
        cmd.args(["-n", "19"]);
        if Path::new("/usr/bin/ionice").exists() {
            cmd.args(["/usr/bin/ionice", "-c", "3"]);
        }
        cmd.arg(exe);
        return cmd;
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const DETACHED_PROCESS: u32 = 0x8;
        const CREATE_NEW_PROCESS_GROUP: u32 = 0x200;
        let mut cmd = Command::new(exe);
        cmd.creation_flags(DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP);
        cmd
    }
    #[cfg(not(windows))]
    Command::new(exe)
}

pub(crate) fn drain(state: &Path) -> io::Result<()> {
    #[cfg(unix)]
    rustix::process::setsid().map_err(io::Error::from)?;
    if let Some(trash) = Trash::for_state(state)
        && trash.marked()
    {
        // Serialize sweeps so a later launch also sees entries added during an earlier drain.
        let lease = fs::File::open(trash.root.join(MARKER))?;
        lease.lock()?;
        for entry in trash.entries() {
            if fs::symlink_metadata(&entry).is_ok_and(|m| m.is_dir() && !is_link(&m)) {
                let _ = fs::remove_dir_all(entry);
            }
        }
    }
    Ok(())
}
