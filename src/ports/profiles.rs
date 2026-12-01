use std::collections::BTreeMap;
use std::path::PathBuf;

/// Declarative launch profile for an ACP-compatible coding agent harness.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HarnessProfile {
    pub id: String,
    pub display_name: String,
    pub command: String,
    pub args: Vec<String>,
    pub default_config_options: BTreeMap<String, String>,
    /// Follows `acpx` headless defaults: keep false so harnesses use native tools + OS sandboxes.
    pub client_fs_enabled: bool,
    pub client_terminal_enabled: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProfileHealth {
    pub profile: HarnessProfile,
    pub available: bool,
    pub resolved_binary: Option<PathBuf>,
}

pub trait ProfileCatalog: Send + Sync {
    fn resolve(&self, profile_id: &str) -> Option<HarnessProfile>;
    fn list_with_health(&self) -> Vec<ProfileHealth>;
}
