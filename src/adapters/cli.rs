use clap::{Parser, Subcommand};
use std::net::SocketAddr;
use std::path::PathBuf;

#[derive(Debug, Parser)]
#[command(
    name = "acpee",
    version,
    about = "Stateless MCP server & background Rust daemon for orchestrating coding agents over ACP"
)]
pub struct Cli {
    /// Custom state directory (overrides ACPEE_STATE_DIR and platform default).
    #[arg(long, global = true)]
    pub state_dir: Option<PathBuf>,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Run as an MCP stdio shim for Coordinator hosts, auto-spawning the background daemon if needed.
    Stdio,
    /// Internal stdio-to-HTTP bridge injected into ACP workers that only support stdio MCP servers.
    WorkerStdio,
    /// Manage the background ACP supervisor & stateless HTTP MCP daemon.
    Daemon {
        #[command(subcommand)]
        action: DaemonAction,
    },
    /// Show running worker agents, active tasks, and pending interrupts from the daemon.
    Status,
    /// Preview or tear down all acpee-owned workers and workspaces, emitting one JSON report.
    Teardown {
        #[arg(long)]
        dry_run: bool,
    },
    /// List configured ACP coding agent harness profiles and binary availability.
    Profiles {
        /// Inspect this harness for available models and reasoning efforts.
        profile: Option<String>,
        /// Show effort choices for this model.
        #[arg(long, requires = "profile")]
        model: Option<String>,
        /// Absolute project directory for workspace-specific harness options.
        #[arg(long, requires = "profile")]
        repo_root: Option<PathBuf>,
    },
}

#[derive(Debug, Subcommand)]
pub enum DaemonAction {
    /// Run the daemon in the foreground (used by service managers or `acpee stdio` auto-spawn).
    Run {
        /// Local bind address for stateless MCP HTTP (/mcp/coordinator and /mcp/worker).
        #[arg(long, default_value = "127.0.0.1:43170")]
        bind: SocketAddr,
        /// Write daemon diagnostics to its private state directory.
        #[arg(long, hide = true)]
        background: bool,
    },
}

/// Resolves the platform-appropriate state directory across Windows, macOS, and Linux.
#[must_use]
pub fn resolve_state_dir(override_dir: Option<PathBuf>) -> PathBuf {
    if let Some(dir) = override_dir {
        return dir;
    }
    if let Some(env_dir) = std::env::var_os("ACPEE_STATE_DIR")
        && !env_dir.is_empty()
    {
        return PathBuf::from(env_dir);
    }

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

impl Cli {
    pub fn init_logging(&self) -> std::io::Result<()> {
        if matches!(self.command, Command::Teardown { .. }) {
            return Ok(());
        }
        if let Command::Daemon {
            action: DaemonAction::Run {
                background: true, ..
            },
        } = self.command
        {
            let state_dir = resolve_state_dir(self.state_dir.clone());
            super::daemon_log::init(&state_dir)?;
        } else {
            tracing_subscriber::fmt()
                .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
                .with_writer(std::io::stderr)
                .init();
        }
        Ok(())
    }

    pub async fn run(self) -> anyhow::Result<()> {
        use super::daemon_http::run_daemon;
        use super::stdio_shim::{
            fetch_daemon_status, run_coordinator_stdio_shim, run_worker_stdio_shim,
        };
        use crate::infra::profile_catalog::StaticProfileCatalog;
        let state_dir = resolve_state_dir(self.state_dir);

        match self.command {
            Command::Stdio => {
                run_coordinator_stdio_shim(&state_dir).await?;
            }
            Command::WorkerStdio => {
                run_worker_stdio_shim().await?;
            }
            Command::Daemon {
                action: DaemonAction::Run { bind, background },
            } => match run_daemon(bind, &state_dir).await {
                Err(crate::ports::error::AppError::DaemonAlreadyRunning) if background => (),
                Err(error) if background => {
                    use std::io::Write;
                    writeln!(
                        super::daemon_log::DaemonLog::open(&state_dir)?,
                        "Daemon exited: {error}"
                    )?;
                    return Err(error.into());
                }
                result => result?,
            },
            Command::Teardown { dry_run } => {
                let report = super::teardown::execute(&state_dir, dry_run)
                    .await
                    .unwrap_or_else(crate::app::teardown::Report::failure);
                println!("{}", serde_json::to_string(&crate::wire::encode(&report))?);
                if report.failed() {
                    std::process::exit(1);
                }
            }
            Command::Status => {
                let status = fetch_daemon_status(&state_dir).await?;
                println!("{}", serde_json::to_string_pretty(&status)?);
            }
            Command::Profiles {
                profile,
                model,
                repo_root,
            } => {
                let catalog = StaticProfileCatalog::with_builtins();
                println!(
                    "{}",
                    serde_json::to_string_pretty(&crate::wire::encode(
                        &crate::app::profiles::list_profiles(
                            &catalog,
                            profile.as_deref(),
                            model.as_deref(),
                            repo_root.as_deref()
                        )
                        .await?
                    ))?
                );
            }
        }
        Ok(())
    }
}
