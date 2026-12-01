use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

const MAX_LOG_BYTES: usize = 256 * 1024;

pub(super) fn path(state_dir: &Path) -> PathBuf {
    state_dir.join("daemon.log")
}

pub(super) fn init(state_dir: &Path) -> io::Result<()> {
    let log = DaemonLog::open(state_dir)?;
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("acpee=info,warn")),
        )
        .with_ansi(false)
        .with_writer(std::sync::Mutex::new(log))
        .init();
    let state_dir = state_dir.to_owned();
    std::panic::set_hook(Box::new(move |panic| {
        if let Ok(mut log) = DaemonLog::open(&state_dir) {
            let _ = writeln!(log, "{panic}");
        }
    }));
    Ok(())
}

/// One bounded file shared by daemon processes during concurrent startup.
pub(super) struct DaemonLog(File);

impl DaemonLog {
    pub(super) fn open(state_dir: &Path) -> io::Result<Self> {
        let mut options = OpenOptions::new();
        options.create(true).read(true).write(true).truncate(false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options
                .mode(0o600)
                .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32);
        }
        let file = options.open(path(state_dir))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::{MetadataExt, PermissionsExt};
            if file.metadata()?.nlink() != 1 {
                return Err(io::Error::other("daemon.log must be a private file"));
            }
            file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
        }
        Ok(Self(file))
    }

    fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
        let length = self.0.seek(SeekFrom::End(0))?;
        let bytes = &bytes[bytes.len().saturating_sub(MAX_LOG_BYTES)..];
        if length.saturating_add(bytes.len() as u64) > MAX_LOG_BYTES as u64 {
            let keep = (MAX_LOG_BYTES / 2).min(MAX_LOG_BYTES - bytes.len());
            self.0.seek(SeekFrom::End(-(keep as i64)))?;
            let mut recent = vec![0; keep];
            self.0.read_exact(&mut recent)?;
            self.0.seek(SeekFrom::Start(0))?;
            self.0.write_all(&recent)?;
            self.0.set_len(keep as u64)?;
        }
        self.0.write_all(bytes)
    }
}

impl Write for DaemonLog {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock()?;
        let result = self.append(bytes);
        let unlock = self.0.unlock();
        result.and(unlock).map(|()| bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn keeps_recent_output_across_reopens_within_the_byte_limit() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        DaemonLog::open(dir.path())?.write_all(&vec![b'a'; MAX_LOG_BYTES])?;
        let mut log = DaemonLog::open(dir.path())?;
        log.write_all(b"new entry")?;
        let content = std::fs::read(path(dir.path()))?;
        assert!(content.len() <= MAX_LOG_BYTES && content.ends_with(b"anew entry"));
        log.write_all(&vec![b'b'; MAX_LOG_BYTES + 32])?;
        assert_eq!(std::fs::read(path(dir.path()))?, vec![b'b'; MAX_LOG_BYTES]);
        Ok(())
    }
}
