use crate::ports::error::AppError;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command};
use tokio::sync::Mutex;

/// Reads a single UTF-8 line up to `max_bytes`, failing immediately if a line exceeds the cap
/// before allocating unbounded heap memory.
pub async fn read_bounded_line(
    reader: &mut BufReader<ChildStdout>,
    max_bytes: usize,
) -> Result<Option<String>, AppError> {
    let mut buf = Vec::new();
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            if buf.is_empty() {
                return Ok(None);
            }
            return String::from_utf8(buf)
                .map(Some)
                .map_err(|e| AppError::Runtime(format!("non-UTF8 ACP stdout frame: {e}")));
        }
        if let Some(newline_pos) = available.iter().position(|&b| b == b'\n') {
            if buf.len().saturating_add(newline_pos) > max_bytes {
                reader.consume(newline_pos + 1);
                return Err(AppError::Runtime(format!(
                    "ACP stdout frame exceeded {max_bytes} byte limit"
                )));
            }
            buf.extend_from_slice(&available[..newline_pos]);
            reader.consume(newline_pos + 1);
            if buf.last() == Some(&b'\r') {
                buf.pop();
            }
            return String::from_utf8(buf)
                .map(Some)
                .map_err(|e| AppError::Runtime(format!("non-UTF8 ACP stdout frame: {e}")));
        }
        if buf.len().saturating_add(available.len()) > max_bytes {
            let len = available.len();
            reader.consume(len);
            return Err(AppError::Runtime(format!(
                "ACP stdout frame exceeded {max_bytes} byte limit"
            )));
        }
        let len = available.len();
        buf.extend_from_slice(available);
        reader.consume(len);
    }
}

#[cfg(unix)]
fn signal_process_group(group_id: u32, signal: rustix::process::Signal) -> Result<(), AppError> {
    use rustix::process::{Pid, kill_process_group};
    let id = i32::try_from(group_id)
        .ok()
        .filter(|id| *id > 1)
        .and_then(Pid::from_raw)
        .ok_or_else(|| AppError::Runtime("invalid worker process group".into()))?;
    match kill_process_group(id, signal) {
        Ok(()) | Err(rustix::io::Errno::SRCH) => Ok(()),
        Err(error) => Err(AppError::Runtime(format!(
            "cannot signal worker group {group_id} with {signal:?}: {error}"
        ))),
    }
}

#[cfg(windows)]
const WINDOWS_HEADLESS_GROUP_FLAGS: u32 = 0x0800_0000 | 0x0000_0200; // CREATE_NO_WINDOW | CREATE_NEW_PROCESS_GROUP

#[cfg(unix)]
async fn create_group_leader() -> Result<Child, AppError> {
    use tokio::io::AsyncReadExt;

    // The daemon owns the only write end of stdin. EOF makes the leader terminate
    // the group even if the daemon crashes after the harness exits.
    let mut leader = Command::new("/bin/sh")
        .env_clear()
        .args(["-c", "trap '' TERM; printf R; read unused; kill -KILL 0"])
        .process_group(0)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()?;

    // A worker can finish immediately. Keep its leader alive through the TERM
    // grace period by waiting for the shell to install its trap before spawning it.
    let mut stdout = leader
        .stdout
        .take()
        .ok_or_else(|| AppError::Runtime("missing group leader readiness pipe".into()))?;
    let ready = tokio::time::timeout(Duration::from_secs(5), stdout.read_u8())
        .await
        .map_err(|_| AppError::Runtime("worker group leader startup timed out".into()))??;
    if ready != b'R' {
        return Err(AppError::Runtime(
            "invalid worker group leader readiness signal".into(),
        ));
    }
    Ok(leader)
}

#[cfg(windows)]
fn own_windows_tree(child: &Child) -> Result<win32job::Job, AppError> {
    let runtime_error = |e| AppError::Runtime(format!("cannot own worker job: {e}"));
    let job = win32job::Job::create_with_limit_info(
        win32job::ExtendedLimitInfo::new().limit_kill_on_job_close(),
    )
    .map_err(runtime_error)?;
    let handle = child
        .raw_handle()
        .ok_or_else(|| AppError::Runtime("missing worker process handle".into()))?;
    job.assign_process(handle as isize).map_err(runtime_error)?;
    Ok(job)
}

/// Spawns a child process inside an isolated process group / tree across Unix and Windows so all
/// descendant subprocesses (`node`, shells, test runners) are deterministically terminated and reaped.
pub struct SupervisedProcess {
    group_id: u32,
    child: Mutex<Option<Child>>,
    #[cfg(unix)]
    leader: Mutex<Child>,
    #[cfg(windows)]
    job: std::sync::Mutex<Option<win32job::Job>>,
}

pub struct SpawnedPipes {
    pub process: SupervisedProcess,
    pub stdin: ChildStdin,
    pub stderr: ChildStderr,
    pub stdout: BufReader<ChildStdout>,
}

impl SupervisedProcess {
    pub async fn spawn(mut cmd: Command) -> Result<SpawnedPipes, AppError> {
        cmd.stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true);

        #[cfg(unix)]
        let leader = create_group_leader().await?;
        #[cfg(unix)]
        let pid = leader
            .id()
            .ok_or_else(|| AppError::Runtime("group leader exited".into()))?;
        #[cfg(unix)]
        cmd.process_group(
            i32::try_from(pid).map_err(|_| AppError::Runtime("invalid group leader PID".into()))?,
        );

        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            cmd.as_std_mut()
                .creation_flags(WINDOWS_HEADLESS_GROUP_FLAGS);
        }

        let mut child = cmd.spawn().map_err(|err| {
            AppError::Runtime(format!("failed to spawn ACP worker process: {err}"))
        })?;
        #[cfg(windows)]
        let pid = child
            .id()
            .ok_or_else(|| AppError::Runtime("worker exited".into()))?;
        #[cfg(windows)]
        let job = own_windows_tree(&child)?;

        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| AppError::Runtime("child stdin pipe unavailable".into()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| AppError::Runtime("child stdout pipe unavailable".into()))?;

        let child_stderr = child
            .stderr
            .take()
            .ok_or_else(|| AppError::Runtime("missing stderr pipe".into()))?;
        Ok(SpawnedPipes {
            process: Self {
                group_id: pid,
                #[cfg(unix)]
                leader: Mutex::new(leader),
                #[cfg(windows)]
                job: std::sync::Mutex::new(Some(job)),
                child: Mutex::new(Some(child)),
            },
            stdin,
            stderr: child_stderr,
            stdout: BufReader::new(stdout),
        })
    }

    pub async fn wait(&self) -> Result<std::process::ExitStatus, AppError> {
        let mut guard = self.child.lock().await;
        let child = guard
            .as_mut()
            .ok_or_else(|| AppError::Runtime("process already reaped".into()))?;
        Ok(child.wait().await?)
    }

    #[must_use]
    pub fn group_id(&self) -> u32 {
        self.group_id
    }

    /// Terminates the entire descendant process tree and reaps the child exit status so no zombies
    /// or orphaned grandchildren survive on Unix or Windows.
    pub async fn terminate_and_reap(&self, grace_period: Duration) -> Result<(), AppError> {
        let mut guard = self.child.lock().await;
        let Some(child) = guard.as_mut() else {
            return Ok(());
        };

        #[cfg(unix)]
        {
            signal_process_group(self.group_id, rustix::process::Signal::TERM)?;
            tokio::time::sleep(grace_period).await;
            signal_process_group(self.group_id, rustix::process::Signal::KILL)?;
            child.wait().await?;
            self.leader.lock().await.wait().await?;
        }

        #[cfg(windows)]
        {
            let _ = grace_period;
            self.job.lock().unwrap_or_else(|e| e.into_inner()).take();
            let _ = child.kill().await;
            child.wait().await?;
        }
        guard.take();
        Ok(())
    }
}

impl Drop for SupervisedProcess {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.child.try_lock()
            && let Some(mut child) = guard.take()
        {
            #[cfg(unix)]
            let _ = signal_process_group(self.group_id, rustix::process::Signal::KILL);
            #[cfg(windows)]
            self.job.get_mut().unwrap_or_else(|e| e.into_inner()).take();
            let _ = child.start_kill();
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    let _ = child.wait().await;
                });
            }
        }
    }
}

/// A stale row alone is never authority to signal a recycled PID.
pub async fn reap_after_crash(
    process: &crate::domain::agent::WorkerProcess,
) -> Result<(), AppError> {
    if super::process_identity::identify(process.pid)?.as_ref() != Some(process) {
        return Ok(());
    }
    #[cfg(unix)]
    signal_process_group(process.pid, rustix::process::Signal::KILL)?;
    // Windows closes the daemon's Job Object handles on exit and the kernel
    // terminates their members. Verify completion without reopening a PID for killing.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while super::process_identity::identify(process.pid)?.as_ref() == Some(process) {
        if tokio::time::Instant::now() >= deadline {
            return Err(AppError::Runtime(format!(
                "recorded worker {} survived termination",
                process.pid
            )));
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    Ok(())
}

pub(crate) struct OwnedProcessReaper;
#[async_trait::async_trait]
impl crate::ports::runtime::ProcessReaper for OwnedProcessReaper {
    async fn reap(&self, process: &crate::domain::agent::WorkerProcess) -> Result<(), AppError> {
        reap_after_crash(process).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[tokio::test]
    async fn recovery_signals_only_the_recorded_process_birth() -> Result<(), AppError> {
        use tokio::io::AsyncWriteExt;
        // A standalone fixture simulates a leader surviving its original daemon.
        let mut child = Command::new("cat")
            .process_group(0)
            .kill_on_drop(true)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()?;
        let pid = child
            .id()
            .ok_or_else(|| AppError::Runtime("missing fixture pid".into()))?;
        let identity = crate::infra::process_identity::identify(pid)?
            .ok_or_else(|| AppError::Runtime("missing fixture identity".into()))?;
        let mut stale = identity.clone();
        stale.birth.push_str("-old");
        reap_after_crash(&stale).await?;
        let input = child
            .stdin
            .as_mut()
            .ok_or_else(|| AppError::Runtime("missing stdin".into()))?;
        input.write_all(b"still live\n").await?;
        let mut output = BufReader::new(
            child
                .stdout
                .take()
                .ok_or_else(|| AppError::Runtime("missing stdout".into()))?,
        );
        assert_eq!(
            read_bounded_line(&mut output, 64).await?.as_deref(),
            Some("still live")
        );
        reap_after_crash(&identity).await?;
        assert!(!child.wait().await?.success());
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn terminates_entire_process_group_including_grandchild() -> Result<(), AppError> {
        let mut cmd = Command::new("sh");
        cmd.args(["-c", "sleep 60 & echo $!; wait"]);

        let mut spawned = SupervisedProcess::spawn(cmd).await?;
        let line = read_bounded_line(&mut spawned.stdout, 1024)
            .await?
            .ok_or_else(|| AppError::Runtime("missing grandchild pid output".into()))?;
        let grandchild_pid: u32 = line
            .trim()
            .parse()
            .map_err(|_| AppError::Runtime("invalid pid".into()))?;

        spawned
            .process
            .terminate_and_reap(Duration::from_millis(150))
            .await?;
        tokio::time::sleep(Duration::from_millis(50)).await;

        let check = Command::new("kill")
            .args(["-0", &grandchild_pid.to_string()])
            .stderr(std::process::Stdio::null())
            .status()
            .await?;
        assert!(
            !check.success(),
            "grandchild process {grandchild_pid} should have been reaped with its process group"
        );
        Ok(())
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn terminates_entire_process_tree_including_grandchild_on_windows() -> Result<(), AppError>
    {
        let mut cmd = Command::new("powershell");
        cmd.args([
            "-NoProfile",
            "-NonInteractive",
            "-Command",
            "$p = Start-Process -PassThru -WindowStyle Hidden powershell -ArgumentList '-NoProfile','-Command','Start-Sleep -Seconds 60'; [Console]::Out.WriteLine($p.Id); [Console]::Out.Flush(); Start-Sleep -Seconds 60",
        ]);

        let mut spawned = SupervisedProcess::spawn(cmd).await?;
        let line = read_bounded_line(&mut spawned.stdout, 1024)
            .await?
            .ok_or_else(|| AppError::Runtime("missing grandchild pid output".into()))?;
        let grandchild_pid: u32 = line
            .trim()
            .parse()
            .map_err(|_| AppError::Runtime("invalid grandchild pid".into()))?;

        spawned
            .process
            .terminate_and_reap(Duration::from_millis(150))
            .await?;
        tokio::time::sleep(Duration::from_millis(100)).await;

        let check = Command::new("powershell")
            .args([
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                &format!(
                    "if (Get-Process -Id {grandchild_pid} -ErrorAction SilentlyContinue) {{ exit 0 }} else {{ exit 1 }}"
                ),
            ])
            .status()
            .await?;
        assert!(
            !check.success(),
            "Windows grandchild process {grandchild_pid} should have been terminated by taskkill /T"
        );
        Ok(())
    }
}
