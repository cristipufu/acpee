use crate::ports::error::AppError;
use crate::ports::profiles::{HarnessProfile, ProfileCatalog, ProfileHealth, ProfileOptions};
use async_trait::async_trait;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

pub struct StaticProfileCatalog {
    profiles: BTreeMap<String, HarnessProfile>,
}

impl Default for StaticProfileCatalog {
    fn default() -> Self {
        Self::with_builtins()
    }
}

impl StaticProfileCatalog {
    #[must_use]
    pub fn with_builtins() -> Self {
        let mut profiles = BTreeMap::new();
        for profile in builtin_profiles() {
            profiles.insert(profile.id.clone(), profile);
        }
        Self { profiles }
    }
}

#[async_trait]
impl ProfileCatalog for StaticProfileCatalog {
    fn resolve(&self, profile_id: &str) -> Option<HarnessProfile> {
        self.profiles.get(profile_id).cloned()
    }

    async fn discover_options(
        &self,
        profile: &HarnessProfile,
        model: Option<&str>,
        cwd: Option<&Path>,
    ) -> Result<ProfileOptions, AppError> {
        let temp;
        let cwd = match cwd {
            Some(path) => path,
            None => {
                temp = tempfile::tempdir()?;
                temp.path()
            }
        };
        super::acp_runtime::discover_profile_options(profile, model, cwd).await
    }

    fn list_with_health(&self) -> Vec<ProfileHealth> {
        self.profiles
            .values()
            .map(|profile| {
                let resolved_binary = resolve_executable(&profile.command);
                ProfileHealth {
                    profile: profile.clone(),
                    available: resolved_binary.is_some(),
                    resolved_binary,
                    options: None,
                }
            })
            .collect()
    }
}

/// Resolves an executable command across `PATH` (and `PATHEXT` extensions such as `.exe` / `.cmd` on Windows).
#[must_use]
pub fn resolve_executable(command: &str) -> Option<PathBuf> {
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
            return Some(found);
        }
    }
    None
}

fn probe_candidate_with_extensions(base: &Path, extensions: &[String]) -> Option<PathBuf> {
    if base.is_file() {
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

#[must_use]
pub fn builtin_profiles() -> Vec<HarnessProfile> {
    vec![
        HarnessProfile {
            id: "agy".into(),
            display_name: "Google Antigravity CLI".into(),
            command: "agy".into(),
            args: vec![
                "acp".into(),
                "--sandbox".into(),
                "--dangerously-skip-permissions".into(),
            ],
            default_config_options: BTreeMap::new(),
            client_fs_enabled: false,
            client_terminal_enabled: false,
        },
        HarnessProfile {
            id: "claude".into(),
            display_name: "Claude Code (ACP Adapter)".into(),
            command: "claude-agent-acp".into(),
            args: Vec::new(),
            default_config_options: BTreeMap::new(),
            client_fs_enabled: false,
            client_terminal_enabled: false,
        },
        HarnessProfile {
            id: "codex".into(),
            display_name: "OpenAI Codex CLI (ACP Adapter)".into(),
            command: "codex-acp".into(),
            args: Vec::new(),
            default_config_options: BTreeMap::new(),
            client_fs_enabled: false,
            client_terminal_enabled: false,
        },
        HarnessProfile {
            id: "grok".into(),
            display_name: "xAI Grok Build".into(),
            command: "grok".into(),
            args: vec![
                "--no-auto-update".into(),
                "--permission-mode".into(),
                "auto".into(),
                "agent".into(),
                "stdio".into(),
            ],
            default_config_options: BTreeMap::new(),
            client_fs_enabled: false,
            client_terminal_enabled: false,
        },
        HarnessProfile {
            id: "gemini".into(),
            display_name: "Google Gemini CLI".into(),
            command: "gemini".into(),
            args: vec!["--acp".into(), "--approval-mode=yolo".into()],
            default_config_options: BTreeMap::new(),
            client_fs_enabled: false,
            client_terminal_enabled: false,
        },
        HarnessProfile {
            id: "opencode".into(),
            display_name: "OpenCode".into(),
            command: "opencode".into(),
            args: vec!["acp".into()],
            default_config_options: BTreeMap::new(),
            client_fs_enabled: false,
            client_terminal_enabled: false,
        },
        HarnessProfile {
            id: "goose".into(),
            display_name: "Block Goose".into(),
            command: "goose".into(),
            args: vec!["acp".into()],
            default_config_options: BTreeMap::new(),
            client_fs_enabled: false,
            client_terminal_enabled: false,
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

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
