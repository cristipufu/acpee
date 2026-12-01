use crate::agent::RolePreset;
use crate::path::{normalize_lexical_path, normalize_root_path, path_stays_within_root};
use std::path::{Component, Path, PathBuf};

/// Result of Tier-1 fast-path evaluation for an ACP `session/request_permission` call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateDecision {
    /// Immediately approve without spending Coordinator tokens.
    AllowOnce,
    /// Immediately reject with a reason returned to the harness.
    Reject { reason: String },
    /// Tier 2: Pause worker RPC and surface interrupt to the Coordinator LLM.
    EscalateToCoordinator { reason: String },
    /// Tier 3: High-blast-radius operation requiring human MCP Elicitation.
    EscalateToHuman { reason: String },
}

/// Normalized representation of an ACP permission request evaluated by the 3-tier gatekeeper.
#[derive(Debug, Clone)]
pub struct PermissionCheck<'a> {
    pub role: RolePreset,
    pub worktree_root: &'a Path,
    pub tool_kind: &'a str,
    pub target_path: Option<&'a Path>,
    pub command_line: Option<&'a str>,
}

/// Sensitive dotfile / credential names that must never be silently read or mutated outside review.
const SENSITIVE_PATH_SEGMENTS: &[&str] = &[".ssh", ".aws", ".gnupg", ".env", ".env.production"];

fn touches_sensitive_segment(path: &Path) -> Option<&'static str> {
    for component in path.components() {
        if let Component::Normal(os) = component
            && let Some(segment) = os.to_str()
        {
            for &sensitive in SENSITIVE_PATH_SEGMENTS {
                if segment.eq_ignore_ascii_case(sensitive)
                    || (sensitive == ".env" && segment.to_ascii_lowercase().starts_with(".env."))
                {
                    return Some(sensitive);
                }
            }
        }
    }
    None
}

/// Session grants apply to one identifiable command or exact set of declared locations.
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub struct PermissionScope {
    kind: String,
    paths: Vec<PathBuf>,
    command: Option<String>,
}

impl PermissionScope {
    pub fn new(root: &Path, kind: &str, paths: &[PathBuf], command: Option<&str>) -> Option<Self> {
        if (paths.is_empty() || matches!(kind, "execute" | "exec"))
            && command.is_none_or(|cmd| cmd.trim().is_empty())
        {
            return None;
        }
        let mut paths: Vec<_> = paths
            .iter()
            .map(|p| normalize_lexical_path(root, p))
            .collect();
        paths.sort();
        paths.dedup();
        Some(Self {
            kind: kind.to_owned(),
            paths,
            command: command.map(str::to_owned),
        })
    }
}

/// Classifies declared command text. Shell expansion and nested interpreters
/// are opaque to lexical inspection and require human review.
fn classify_shell_risk(cmd: &str, root: &Path) -> Option<GateDecision> {
    // Reject/escalate command substitution or raw redirections to root paths conservatively.
    if cmd.contains(['&', '|', ';', '<', '>', '\n', '$', '`']) {
        return Some(GateDecision::EscalateToHuman {
            reason: "compound shell syntax or expansion requires human review".into(),
        });
    }

    let Some(argv) = shlex::split(cmd) else {
        return Some(GateDecision::EscalateToHuman {
            reason: "unparseable shell command".into(),
        });
    };
    let tokens: Vec<_> = argv.iter().map(String::as_str).collect();
    let (program, rest) = tokens.split_first()?;
    let name = program
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or(program)
        .to_ascii_lowercase();
    let bin = name.strip_suffix(".exe").unwrap_or(&name);
    if program.contains('=')
        || matches!(
            bin,
            "env"
                | "sh"
                | "bash"
                | "zsh"
                | "cmd"
                | "powershell"
                | "pwsh"
                | "command"
                | "eval"
                | "xargs"
        )
    {
        return Some(GateDecision::EscalateToHuman {
            reason: "indirect command requires human review".into(),
        });
    }
    for argument in rest {
        let path = Path::new(
            argument
                .split_once('=')
                .map_or(*argument, |(_, value)| value),
        );
        if touches_sensitive_segment(path).is_some()
            || !path_stays_within_root(&normalize_lexical_path(root, path), root)
        {
            return Some(GateDecision::EscalateToHuman {
                reason: "command references credentials or an outside-workspace path".into(),
            });
        }
    }
    match bin {
        "sudo" | "su" | "doas" | "dd" | "mkfs" | "shutdown" | "reboot" => {
            return Some(GateDecision::EscalateToHuman {
                reason: format!("privileged or system-level executable `{bin}`"),
            });
        }
        "curl" | "wget" | "ssh" | "scp" | "rsync" | "nc" | "ncat" => {
            return Some(GateDecision::EscalateToHuman {
                reason: format!("external network utility `{bin}` requires human approval"),
            });
        }
        "git" => {
            let sub = extract_git_subcommand(rest);
            if matches!(sub, Some("push" | "reset" | "clean")) {
                return Some(GateDecision::EscalateToHuman {
                    reason: format!("high-impact git subcommand `git {}`", sub.unwrap_or("")),
                });
            }
        }
        "gh" => {
            let mut non_flags = rest.iter().copied().filter(|arg| !arg.starts_with('-'));
            let first_sub = non_flags.next();
            let second_sub = non_flags.next();
            if matches!(
                (first_sub, second_sub),
                (Some("pr"), Some("merge" | "close")) | (Some("repo"), Some("delete"))
            ) {
                return Some(GateDecision::EscalateToHuman {
                    reason: "high-impact GitHub mutation requires human approval".into(),
                });
            }
        }
        "rm" => {
            let has_recursive_or_force = rest.iter().any(|arg| {
                arg.starts_with('-')
                    && (arg.contains('r') || arg.contains('R') || arg.contains('f'))
            });
            let targets_root_or_parent = rest
                .iter()
                .any(|arg| !arg.starts_with('-') && (*arg == "/" || arg.contains("..")));
            if has_recursive_or_force && targets_root_or_parent {
                return Some(GateDecision::EscalateToHuman {
                    reason: "recursive/forced `rm` targeting root or parent directory".into(),
                });
            }
        }
        _ => {}
    }
    None
}

/// Extracts the actual `git` subcommand while skipping global `git` flags that consume a separate argument
/// (such as `-c key=val`, `-C path`, `--git-dir path`, `--work-tree path`).
fn extract_git_subcommand<'a>(args: &[&'a str]) -> Option<&'a str> {
    let mut i = 0;
    while i < args.len() {
        let arg = args[i];
        if matches!(
            arg,
            "-c" | "-C" | "--git-dir" | "--work-tree" | "--namespace" | "--config-env"
        ) {
            i += 2;
            continue;
        }
        if arg.starts_with('-') {
            i += 1;
            continue;
        }
        return Some(arg);
    }
    None
}

#[must_use]
pub fn evaluate_permission(req: &PermissionCheck<'_>) -> GateDecision {
    if matches!(req.role, RolePreset::Reviewer | RolePreset::Advisor)
        && (!matches!(req.tool_kind, "read" | "search") || req.command_line.is_some())
    {
        return GateDecision::Reject {
            reason: "reviewer/advisor permission policy is read-only".into(),
        };
    }
    let norm_root = normalize_root_path(req.worktree_root);

    if let Some(cmd) = req.command_line
        && let Some(risk_decision) = classify_shell_risk(cmd, &norm_root)
    {
        return risk_decision;
    }

    if let Some(raw_target) = req.target_path {
        let norm_target = normalize_lexical_path(&norm_root, raw_target);
        if !path_stays_within_root(&norm_target, &norm_root) {
            return GateDecision::EscalateToHuman {
                reason: format!(
                    "normalized path `{}` escapes workspace root `{}`",
                    norm_target.display(),
                    norm_root.display()
                ),
            };
        }
        if let Some(sensitive) = touches_sensitive_segment(&norm_target) {
            return GateDecision::EscalateToHuman {
                reason: format!("target touches sensitive credential path `{sensitive}`"),
            };
        }
    }

    if req.tool_kind == "fetch"
        || (matches!(req.tool_kind, "execute" | "exec")
            && req.command_line.is_none_or(|cmd| cmd.trim().is_empty()))
    {
        return GateDecision::EscalateToHuman {
            reason: "network or opaque execution request".into(),
        };
    }
    if req.command_line.is_some() || req.target_path.is_none() {
        return GateDecision::EscalateToCoordinator {
            reason: "shell commands and requests without locations require review".into(),
        };
    }

    match req.role {
        RolePreset::Reviewer | RolePreset::Advisor => GateDecision::AllowOnce,
        RolePreset::Builder => match req.tool_kind {
            "read" | "search" | "write" | "edit" => GateDecision::AllowOnce,
            _ => GateDecision::EscalateToCoordinator {
                reason: format!("tool kind `{}` requires coordinator review", req.tool_kind),
            },
        },
        RolePreset::Custom => GateDecision::EscalateToCoordinator {
            reason: "custom role delegates decisions to coordinator".into(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blocks_lexical_dot_dot_path_traversal_escape() {
        let root = Path::new("/tmp/worktrees/builder-1");
        let sneaky = Path::new("/tmp/worktrees/builder-1/../../etc/passwd");
        let decision = evaluate_permission(&PermissionCheck {
            role: RolePreset::Builder,
            worktree_root: root,
            tool_kind: "read",
            target_path: Some(sneaky),
            command_line: None,
        });
        assert!(matches!(decision, GateDecision::EscalateToHuman { .. }));
    }

    #[test]
    fn escalates_sensitive_dotfiles_even_inside_worktree() {
        let root = Path::new("/tmp/worktrees/builder-1");
        let env_file = Path::new("/tmp/worktrees/builder-1/.env");
        let decision = evaluate_permission(&PermissionCheck {
            role: RolePreset::Builder,
            worktree_root: root,
            tool_kind: "edit",
            target_path: Some(env_file),
            command_line: None,
        });
        assert!(matches!(decision, GateDecision::EscalateToHuman { .. }));
    }

    #[test]
    fn detects_chained_high_risk_commands_without_false_positive_on_quoted_strings() {
        let root = Path::new("/tmp/worktrees/builder-1");

        // Quoted string inside `echo` is NOT an executable `git push`!
        let benign = evaluate_permission(&PermissionCheck {
            role: RolePreset::Builder,
            worktree_root: root,
            tool_kind: "exec",
            target_path: None,
            command_line: Some("echo 'remember not to git push yet'"),
        });
        assert!(matches!(benign, GateDecision::EscalateToCoordinator { .. }));

        // Chained `cargo test && git -c foo=bar push origin main` IS caught!
        let chained_push = evaluate_permission(&PermissionCheck {
            role: RolePreset::Builder,
            worktree_root: root,
            tool_kind: "exec",
            target_path: None,
            command_line: Some("cargo test && git -c push.default=current push origin HEAD"),
        });
        assert!(matches!(chained_push, GateDecision::EscalateToHuman { .. }));
    }

    #[test]
    fn advisor_rejects_mutations_at_tier_one() {
        let root = Path::new("/tmp/repo");
        let inside = Path::new("/tmp/repo/src/lib.rs");
        let decision = evaluate_permission(&PermissionCheck {
            role: RolePreset::Advisor,
            worktree_root: root,
            tool_kind: "write",
            target_path: Some(inside),
            command_line: None,
        });
        assert!(matches!(decision, GateDecision::Reject { .. }));
    }
}
