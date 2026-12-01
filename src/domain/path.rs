use std::path::{Component, Path, PathBuf};

/// Strips Windows extended-length verbatim prefixes (`\\?\C:\...` -> `C:\...` and `\\?\UNC\a\b` -> `\\a\b`)
/// so canonicalized paths remain compatible with `git` CLI and lexical prefix checks across platforms.
#[must_use]
pub fn strip_windows_verbatim_prefix(path: &Path) -> PathBuf {
    let Some(raw) = path.to_str() else {
        return path.to_path_buf();
    };
    if let Some(unc_rest) = raw.strip_prefix(r"\\?\UNC\") {
        return PathBuf::from(format!(r"\\{unc_rest}"));
    }
    if let Some(drive_rest) = raw.strip_prefix(r"\\?\") {
        return PathBuf::from(drive_rest);
    }
    path.to_path_buf()
}

/// Lexically resolves `.` and `..` components without touching the filesystem so paths
/// containing `../../` cannot fool prefix checks on Unix or Windows.
#[must_use]
pub fn normalize_lexical_path(base: &Path, path: &Path) -> PathBuf {
    let clean_base = strip_windows_verbatim_prefix(base);
    let clean_path = strip_windows_verbatim_prefix(path);
    let combined = if clean_path.is_absolute() {
        clean_path
    } else {
        clean_base.join(clean_path)
    };
    normalize_components(&combined)
}

pub(crate) fn normalize_root_path(root: &Path) -> PathBuf {
    let clean = strip_windows_verbatim_prefix(root);
    normalize_components(&clean)
}

fn normalize_components(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    let mut min_depth = 0usize;
    for component in path.components() {
        match component {
            Component::Prefix(prefix) => {
                normalized.push(prefix.as_os_str());
                min_depth += 1;
            }
            Component::RootDir => {
                normalized.push(component.as_os_str());
                min_depth += 1;
            }
            Component::CurDir => {}
            Component::ParentDir => {
                if normalized.components().count() > min_depth {
                    normalized.pop();
                }
            }
            Component::Normal(segment) => normalized.push(segment),
        }
    }
    normalized
}

pub(crate) fn path_stays_within_root(target: &Path, root: &Path) -> bool {
    let mut target_iter = target.components();
    for root_comp in root.components() {
        let Some(target_comp) = target_iter.next() else {
            return false;
        };
        if !components_equal_for_platform(root_comp, target_comp) {
            return false;
        }
    }
    true
}

fn components_equal_for_platform(lhs: Component<'_>, rhs: Component<'_>) -> bool {
    #[cfg(windows)]
    {
        lhs.as_os_str()
            .to_string_lossy()
            .eq_ignore_ascii_case(&rhs.as_os_str().to_string_lossy())
    }
    #[cfg(not(windows))]
    {
        lhs == rhs
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn strips_windows_verbatim_unc_and_drive_prefixes() {
        assert_eq!(
            strip_windows_verbatim_prefix(Path::new(r"\\?\C:\Users\dev\repo")),
            PathBuf::from(r"C:\Users\dev\repo")
        );
        assert_eq!(
            strip_windows_verbatim_prefix(Path::new(r"\\?\UNC\srv\share\repo")),
            PathBuf::from(r"\\srv\share\repo")
        );
    }
}
