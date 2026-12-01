use super::harness_executable::HarnessExecutable;
use crate::ports::error::AppError;
use crate::ports::profiles::{HarnessProfile, ProfileCatalog, ProfileHealth, ProfileOptions};
use async_trait::async_trait;
use std::collections::BTreeMap;
use std::path::Path;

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
                let launch = HarnessExecutable::resolve(&profile.command);
                ProfileHealth {
                    profile: profile.clone(),
                    available: launch.is_ok(),
                    resolved_binary: launch.as_ref().ok().map(|exe| exe.program.clone()),
                    resolved_cli: launch
                        .as_ref()
                        .ok()
                        .and_then(|exe| exe.cli_environment.as_ref().map(|(_, path)| path.clone())),
                    unavailable_reason: launch.err(),
                    options: None,
                }
            })
            .collect()
    }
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
