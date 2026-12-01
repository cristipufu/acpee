use std::path::{Path, PathBuf};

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
