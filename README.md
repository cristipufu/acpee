<p align="center">
  <img src="docs/assets/logo.svg" alt="acpee · MCP over ACP" width="216" height="84" />
</p>

<p align="center">
  <a href="https://github.com/cristipufu/acpee/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/cristipufu/acpee/ci.yml?branch=main&style=flat-square&label=ci&labelColor=0a1020&color=10b981" alt="CI" /></a>
  <img src="https://img.shields.io/badge/platform-Linux%20%7C%20macOS%20%7C%20Windows-38bdf8?style=flat-square&labelColor=0a1020" alt="Linux | macOS | Windows" />
  <img src="https://img.shields.io/badge/rust-2024-f97316?style=flat-square&labelColor=0a1020" alt="Rust 2024" />
  <img src="https://img.shields.io/badge/MCP-2026--07--28%20Stateless%20%2B%20Tasks-34d399?style=flat-square&labelColor=0a1020" alt="MCP 2026-07-28" />
  <img src="https://img.shields.io/badge/ACP-JSON--RPC%202.0-818cf8?style=flat-square&labelColor=0a1020" alt="Agent Client Protocol" />
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-94a3b8?style=flat-square&labelColor=0a1020" alt="MIT License" /></a>
</p>

<p align="center">
  <a href="#why-acpee">Why acpee</a> ·
  <a href="#architecture-highlights">Architecture</a> ·
  <a href="#supported-coding-agent-harnesses">Harnesses</a> ·
  <a href="#mcp-tool-surface">MCP Tools</a> ·
  <a href="#cli-usage">CLI</a> ·
  <a href="docs/architecture.md">Full Spec</a>
</p>

---

## Why `acpee`?

Existing multi-model MCP servers either call raw LLM APIs without a real coding sandbox, or wrap one-shot `claude -p` / `codex exec` invocations that throw away multi-turn state, streaming, and interactive permission controls.

**`acpee`** bridges **MCP** (upstream to your orchestrator) and **ACP — Agent Client Protocol** (downstream to stateful coding agent harnesses) inside a single zero-runtime cross-platform Rust binary (**Linux**, **macOS**, and **Windows**):

1. **Builder ⇒ Reviewer Pipelines**: Have Codex implement a feature inside an isolated `git worktree`, then start Claude or Antigravity (`agy`) as a fresh `reviewer` in that same worktree. The reviewer reads the edited and untracked files directly.
2. **Orchestrator ⇒ Fan-Out Builders ⇒ Reviewers**: Spawn parallel builders across isolated git worktrees, multiplex live questions and sandbox approvals through `await_events`, pair reviewers, and merge verified branches cleanly.
3. **Orchestrator ⇒ Refactor Advisors ⇒ Aggregate Findings**: Fan out read-only architecture/security audits across `agy`, `claude`, `codex`, and `grok` concurrently with zero workspace duplication and schema-validated JSON output.

---

## Architecture Highlights

- **Auto-Spawning Background Daemon + Stateless MCP 2.0**:
  - Runs a persistent local supervisor (`SQLite WAL` + cross-platform process-tree reaper) reachable over **Stateless Streamable HTTP** (`/mcp/coordinator`) and a lightweight **`acpee stdio`** shim—surviving client restarts and inspectable at any time via CLI.
  - Built for MCP `2026-07-28` (`server/discover`, `SEP-2663` `io.modelcontextprotocol/tasks`, `SEP-2322` Multi Round-Trip Requests, and Elicitation) while remaining compatible with `2025-11-25` MCP hosts.
- **Bidirectional Sub-Agent Q&A via Loopback `mcpServers` Injection**:
  - Every `session/new` call automatically injects `acpee`'s scoped `/mcp/worker` endpoint (or `worker-stdio` fallback) into the sub-agent, giving workers `ask_coordinator` (mid-turn clarification without dropping context) and `submit_structured_output`.
- **`acpx`-Inspired Headless Capabilities & 3-Tier ACP Permission Policy**:
  - Advertises `readTextFile: false`, `writeTextFile: false`, and `terminal: false` by default during ACP `initialize` so each harness uses its own tools. The harness and operating system control filesystem and shell access. A reviewer starts in its builder’s worktree under the read-only ACP permission policy.
  - Intercepts every ACP `session/request_permission` through three tiers:
    1. **Tier 1 (0ms Policy)**: Auto-allow/deny based on role preset (`builder`, `reviewer`, `advisor`, `custom`) with lexical path-traversal protection and `shlex` shell pipeline inspection.
    2. **Tier 2 (Coordinator-in-the-Loop)**: Surfaces pending sandbox requests to the Coordinator LLM via `await_events` / `resolve_interrupt` to approve on your behalf.
    3. **Tier 3 (Human Escalation)**: Requires a host elicitation response for high-impact requests such as `git push`, network or privilege tools, and credential paths.
- **Cross-Platform Process & Path Hygiene (Linux / macOS / Windows)**:
  - Unix process-group isolation (`setpgid` + `-pgid` `SIGTERM`/`SIGKILL` reaping) and Windows headless workers in kill-on-close Job Objects, `PATHEXT` `.cmd`/`.exe` shim discovery, and `\\?\` verbatim path normalization for Git for Windows.

See [docs/architecture.md](docs/architecture.md) for sequence diagrams and full protocol details.

---

## Supported Coding Agent Harnesses

| Profile | Underlying ACP Command | Notes |
| :--- | :--- | :--- |
| `agy` | `agy acp` | Native Antigravity CLI ACP server |
| `claude` | `claude-agent-acp` | Official ACP adapter for Claude Code |
| `codex` | `codex-acp` | Official ACP adapter for OpenAI Codex CLI |
| `grok` | `grok --no-auto-update agent stdio` | [Native Grok Build ACP server](https://docs.x.ai/build/cli/headless-scripting) |
| `gemini` | `gemini --acp` | Native Gemini CLI ACP server |
| `opencode` | `opencode acp` | Native OpenCode ACP server |
| `goose` | `goose acp` | Native Block Goose ACP server |

---

## MCP Tool Surface

### Coordinator Tools (`/mcp/coordinator`)
| Tool | Purpose |
| :--- | :--- |
| `list_profiles` | List configured ACP commands, default options, and executable availability |
| `spawn_agents` | Start workers in `shared`, `git_worktree`, or `temp_clone` workspaces, or attach a fresh harness to a builder with `worktree_of` |
| `dispatch_prompts` | Send task instructions to existing worker sessions (`async` or `until_interrupt_or_done`) |
| `await_events` | Multiplexed barrier waiting for completions, `ask_coordinator` questions, or permission interrupts |
| `resolve_interrupt` | Approve/reject ACP sandbox requests on the user's behalf, answer worker questions, or escalate to human |
| `steer_or_cancel` | Cancel active turns (`session/cancel`), switch modes/models, or kill worker process trees |
| `inspect_agent` | Inspect current tool activity, pending questions, changed filenames, plan, latest report, transcript, and stderr |
| `merge_worktree` | Land verified worktree changes (`merge_no_ff`, `cherry_pick`, or `discard`) |

### Worker Loopback Tools (`/mcp/worker`, auto-injected into `session/new`)
| Tool | Purpose |
| :--- | :--- |
| `ask_coordinator` | Pause mid-turn to ask the Coordinator a question and receive the answer inline |
| `submit_structured_output` | Emit typed review verdicts (`approved` / `changes_requested`) or advisor findings |

---

## CLI Usage

```sh
# Build optimized single-binary executable
cargo build --release --locked

# Attach any MCP host via stdio shim (auto-spawns background daemon if not running)
acpee stdio

# Run or inspect the background daemon directly
acpee daemon run
acpee status
acpee profiles
```

---

## Running a coordinator

### Build, review, and merge

1. **Connect.** Add `acpee stdio` to the coordinator’s MCP servers. It starts and authenticates to the local daemon.
2. **Build.** Call `spawn_agents` with `role: "builder"` and an absolute `repo_root`. Send instructions to its `agent_id` with `dispatch_prompts`.
3. **Review.** Spawn a fresh harness with `role: "reviewer"` and `worktree_of` set to the builder’s ID. It reads the same files. Answer worker questions with `resolve_interrupt`.
4. **Merge.** Call `merge_worktree` on the builder. Merge and cherry-pick require a `git_worktree`. Cleanup closes idle attached sessions.

Batch results follow input order. Each entry contains an `agent_id` or its name, profile, and error. Failed launches roll back newly provisioned workspaces. A failed reviewer launch preserves the builder’s worktree.

### Watch workers

| Goal | Tool or setting |
| --- | --- |
| See the group | `acpee status` or `GET /v1/status` shows recent activity, current tools, plans, pending interrupts, and task previews. |
| Inspect one worker | `inspect_agent` returns full prompts, transcript, recent stderr, findings, and changed filenames. |
| Wait for progress | `await_events` waits for the next transition, even when idle. Pass the last `seq` as `since_seq` to wait for a newer event. |
| Wait for input or completion | `wake_on: "interrupt_or_all_done"` returns immediately for a pending interrupt or a group that has finished. |
| Update a live UI | `wake_on: "any_activity"` includes transcript and plan updates, coalesced over 100 ms. |

### Permissions and daemon state

- **Approvals.** ACP requests for commands such as `cargo test` require coordinator review. Session approval covers the exact command, tool kind, and locations. Each invocation gets a one-time approval. High-impact requests stay paused for human confirmation through a multi-round MCP form, rejection, or cancellation.
- **Direct HTTP.** Read the loopback address (`bind`) and `coordinator_token` from `daemon.json`. Send the bearer token on `/mcp/coordinator` and `/v1/status`. Keep the state directory private. The discovery file uses mode `0600` on Unix.
- **Workers.** The environment allowlist includes OS paths, locale, and profile-specific credentials and configuration. Harnesses can also use their stored credentials.
- **Restart.** The daemon checks process identities, marks unfinished work failed, cancels pending interrupts, and preserves worktrees. Previews and stderr live in memory. Terminal tasks are retained for 30 days.

## License

[MIT](LICENSE)
