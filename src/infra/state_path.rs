use std::path::PathBuf;

pub(crate) fn default_root() -> PathBuf {
    #[cfg(windows)]
    {
        if let Some(local_app_data) = std::env::var_os("LOCALAPPDATA")
            && !local_app_data.is_empty()
        {
            return PathBuf::from(local_app_data).join("acpee");
        }
        if let Some(user_profile) = std::env::var_os("USERPROFILE")
            && !user_profile.is_empty()
        {
            return PathBuf::from(user_profile).join(".acpee");
        }
    }

    #[cfg(not(windows))]
    {
        if let Some(xdg_state) = std::env::var_os("XDG_STATE_HOME")
            && !xdg_state.is_empty()
        {
            return PathBuf::from(xdg_state).join("acpee");
        }
        if let Some(home) = std::env::var_os("HOME")
            && !home.is_empty()
        {
            return PathBuf::from(home).join(".local/state/acpee");
        }
    }

    std::env::temp_dir().join("acpee-state")
}
