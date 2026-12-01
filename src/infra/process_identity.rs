use crate::domain::agent::WorkerProcess;
use crate::ports::error::AppError;

/// Returns an OS birth identifier only while this PID identifies a group leader.
pub fn identify(pid: u32) -> Result<Option<WorkerProcess>, AppError> {
    if pid <= 4 || i32::try_from(pid).is_err() {
        return Ok(None);
    }
    Ok(birth_id(pid)?.map(|birth| WorkerProcess { pid, birth }))
}

#[cfg(target_os = "linux")]
fn birth_id(pid: u32) -> Result<Option<String>, AppError> {
    let path = format!("/proc/{pid}/stat");
    let stat = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    // comm is parenthesized and may contain spaces, closing parentheses or non-UTF8.
    let fields = stat.rsplit(|b| *b == b')').next().unwrap_or_default();
    let fields: Vec<_> = fields
        .split(|b| b.is_ascii_whitespace())
        .filter(|s| !s.is_empty())
        .collect();
    if fields.len() < 20 {
        return Err(AppError::Runtime("invalid /proc process stat".into()));
    }
    if fields[2] != pid.to_string().as_bytes() || fields[0] == b"Z" {
        return Ok(None);
    }
    let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id")?;
    Ok(Some(format!(
        "{}:{}",
        boot.trim(),
        String::from_utf8_lossy(fields[19])
    )))
}

#[cfg(target_os = "macos")]
fn birth_id(pid: u32) -> Result<Option<String>, AppError> {
    use libproc::{bsd_info::BSDInfo, proc_pid::pidinfo};
    match pidinfo::<BSDInfo>(pid as i32, 0) {
        Ok(info) if info.pbi_pgid == pid && info.pbi_status != libc::SZOMB => Ok(Some(format!(
            "{}:{}",
            info.pbi_start_tvsec, info.pbi_start_tvusec
        ))),
        Ok(_) => Ok(None),
        Err(error) => {
            if std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH) {
                Ok(None)
            } else {
                Err(AppError::Runtime(format!(
                    "cannot identify worker {pid}: {error}"
                )))
            }
        }
    }
}

#[cfg(windows)]
fn birth_id(pid: u32) -> Result<Option<String>, AppError> {
    use winsafe::{HPROCESS, co};
    let process = match HPROCESS::OpenProcess(
        co::PROCESS::QUERY_LIMITED_INFORMATION | co::PROCESS::SYNCHRONIZE,
        false,
        pid,
    ) {
        Ok(handle) => handle,
        Err(co::ERROR::INVALID_PARAMETER) => return Ok(None),
        Err(error) => {
            return Err(AppError::Runtime(format!(
                "cannot identify worker {pid}: {error}"
            )));
        }
    };
    if process
        .WaitForSingleObject(Some(0))
        .map_err(|e| AppError::Runtime(format!("cannot query worker {pid}: {e}")))?
        == co::WAIT::OBJECT_0
    {
        return Ok(None);
    }
    let (birth, _, _, _) = process
        .GetProcessTimes()
        .map_err(|e| AppError::Runtime(format!("cannot read creation time for {pid}: {e}")))?;
    Ok(Some(u64::from(birth).to_string()))
}
