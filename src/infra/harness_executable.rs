use std::path::{Path, PathBuf};

pub(super) struct HarnessExecutable {
    pub program: PathBuf,
    pub cli_environment: Option<(&'static str, PathBuf)>,
}

struct Adapter {
    command: &'static str,
    cli: &'static str,
    cli_override: &'static str,
    cli_variable: &'static str,
}

const ADAPTERS: [Adapter; 2] = [
    Adapter {
        command: "codex-acp",
        cli: "codex",
        cli_override: "CODEX_PATH",
        cli_variable: "CODEX_PATH",
    },
    Adapter {
        command: "claude-agent-acp",
        cli: "claude",
        cli_override: "CLAUDE_CODE_EXECUTABLE",
        cli_variable: "ACPEE_CLAUDE_CLI",
    },
];

impl HarnessExecutable {
    pub fn resolve(command: &str) -> Result<Self, String> {
        let executable = std::env::current_exe()
            .ok()
            .and_then(|path| path.canonicalize().ok());
        let adapter_dir = executable.as_deref().and_then(packaged_adapter_dir);
        Self::find(command, adapter_dir.as_deref(), resolve_executable, |key| {
            std::env::var_os(key).map(PathBuf::from)
        })
    }

    fn find(
        command: &str,
        adapter_dir: Option<&Path>,
        on_path: impl Fn(&str) -> Option<PathBuf>,
        cli_override: impl Fn(&str) -> Option<PathBuf>,
    ) -> Result<Self, String> {
        let adapter = ADAPTERS.iter().find(|adapter| adapter.command == command);
        let bundled = adapter_dir
            .map(|dir| dir.join(command))
            .filter(|path| is_executable(path));
        if let (Some(adapter), Some(program)) = (adapter, bundled) {
            let cli = adapter.resolve_cli(cli_override(adapter.cli_override), on_path)?;
            return Ok(Self {
                program,
                cli_environment: Some((adapter.cli_variable, cli)),
            });
        }
        let program = on_path(command).ok_or_else(|| match adapter {
            Some(adapter) => format!(
                "Missing ACP adapter `{command}` for {}. Install it with `npm install -g @agentclientprotocol/{command}` and make sure `{command}` is on the acpee daemon's PATH. The acpee Homebrew formula includes this adapter.",
                adapter.cli
            ),
            None => format!("Missing harness executable `{command}`. Install it and make sure it is on the acpee daemon's PATH."),
        })?;
        Ok(Self {
            program,
            cli_environment: None,
        })
    }
}

impl Adapter {
    fn resolve_cli(
        &self,
        override_path: Option<PathBuf>,
        on_path: impl Fn(&str) -> Option<PathBuf>,
    ) -> Result<PathBuf, String> {
        if let Some(path) = override_path {
            if path.is_absolute() && is_executable(&path) {
                return Ok(path);
            }
            return Err(format!(
                "{} must point to an executable using an absolute path. Check `{}`.",
                self.cli_override,
                path.display()
            ));
        }
        on_path(self.cli).ok_or_else(|| format!(
            "The {} adapter is bundled. Install the `{}` CLI on the daemon's PATH or set {} to its absolute path.",
            self.command, self.cli, self.cli_override
        ))
    }
}

fn packaged_adapter_dir(executable: &Path) -> Option<PathBuf> {
    let bin = executable.parent()?;
    if bin.file_name()? != "bin" {
        return None;
    }
    Some(bin.parent()?.join("libexec/acpee"))
}

fn is_executable(path: &Path) -> bool {
    #[cfg(unix)]
    {
        use rustix::fs::{Access, AtFlags, CWD, accessat};
        path.is_file() && accessat(CWD, path, Access::EXEC_OK, AtFlags::EACCESS).is_ok()
    }
    #[cfg(not(unix))]
    {
        path.is_file()
    }
}

/// Resolves an executable command across `PATH` (and `PATHEXT` extensions such as `.exe` / `.cmd` on Windows).
#[must_use]
fn resolve_executable(command: &str) -> Option<PathBuf> {
    let extensions = platform_executable_extensions();
    let candidate = Path::new(command);
    if candidate.components().count() > 1 {
        return probe_candidate_with_extensions(candidate, &extensions);
    }
    let path_var = std::env::var_os("PATH")?;
    let dirs: Vec<PathBuf> = std::env::split_paths(&path_var).collect();
    resolve_in_dirs(command, &dirs, &extensions)
}

fn platform_executable_extensions() -> Vec<String> {
    #[cfg(windows)]
    {
        let raw = std::env::var("PATHEXT").unwrap_or_else(|_| ".COM;.EXE;.BAT;.CMD".into());
        raw.split(';')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|ext| {
                if ext.starts_with('.') {
                    ext.to_string()
                } else {
                    format!(".{ext}")
                }
            })
            .collect()
    }
    #[cfg(not(windows))]
    {
        Vec::new()
    }
}

fn resolve_in_dirs(command: &str, dirs: &[PathBuf], extensions: &[String]) -> Option<PathBuf> {
    for dir in dirs {
        let base = dir.join(command);
        if let Some(found) = probe_candidate_with_extensions(&base, extensions) {
            return std::path::absolute(found).ok();
        }
    }
    None
}

fn probe_candidate_with_extensions(base: &Path, extensions: &[String]) -> Option<PathBuf> {
    if is_executable(base) {
        return Some(base.to_path_buf());
    }
    if base.extension().is_none() {
        for ext in extensions {
            let mut os_lower = base.as_os_str().to_os_string();
            os_lower.push(ext.to_ascii_lowercase());
            let lower_candidate = PathBuf::from(os_lower);
            if lower_candidate.is_file() {
                return Some(lower_candidate);
            }
            let mut os = base.as_os_str().to_os_string();
            os.push(ext);
            let candidate = PathBuf::from(os);
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn standalone_adapter_reports_how_to_install_it() {
        for adapter in ADAPTERS {
            let error = HarnessExecutable::find(adapter.command, None, |_| None, |_| None).err();
            assert!(error.is_some_and(|message| message.contains(&format!(
                "npm install -g @agentclientprotocol/{}",
                adapter.command
            ))));
            let external = Path::new("tools").join(adapter.command);
            let resolved = HarnessExecutable::find(
                adapter.command,
                None,
                |_| Some(external.clone()),
                |_| None,
            );
            assert!(
                resolved.is_ok_and(
                    |launch| launch.program == external && launch.cli_environment.is_none()
                )
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn packaged_bridge_selects_the_installed_cli_and_requires_it() -> std::io::Result<()> {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempdir()?;
        for adapter in ADAPTERS {
            let bridge = dir.path().join(adapter.command);
            std::fs::write(&bridge, "")?;
            std::fs::set_permissions(&bridge, std::fs::Permissions::from_mode(0o755))?;
            let cli = dir.path().join("user bin").join(adapter.cli);
            let result = HarnessExecutable::find(
                adapter.command,
                Some(dir.path()),
                |name| (name == adapter.cli).then(|| cli.clone()),
                |_| None,
            );
            assert!(result.is_ok_and(|launch| launch.program == bridge
                && launch.cli_environment == Some((adapter.cli_variable, cli))));
            let missing =
                HarnessExecutable::find(adapter.command, Some(dir.path()), |_| None, |_| None)
                    .err();
            assert!(missing.is_some_and(|message| {
                message.contains(&format!("Install the `{}` CLI", adapter.cli))
            }));
        }
        Ok(())
    }

    #[test]
    fn resolves_windows_cmd_and_exe_shims_via_pathext() -> std::io::Result<()> {
        let dir = tempdir()?;
        let shim = dir.path().join("claude-agent-acp.cmd");
        std::fs::write(&shim, "@echo off\r\n")?;

        let exts = vec![".EXE".to_string(), ".CMD".to_string()];
        let resolved = resolve_in_dirs("claude-agent-acp", &[dir.path().to_path_buf()], &exts);
        assert_eq!(resolved, Some(shim));
        Ok(())
    }
}
