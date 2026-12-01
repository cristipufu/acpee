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

Attach `acpee stdio` to the coordinator session. To create a workspace, supply an absolute `repo_root`. To start a reviewer, pass `role: "reviewer"` and `worktree_of` with the builder’s `agent_id`. The new harness inherits the builder’s working directory. Results follow input order. Each successful entry has an `agent_id`, and each failed entry has its `name`, `profile`, and `error`. A failing handshake or model override rolls back a newly provisioned workspace. A failed reviewer launch leaves the builder’s worktree intact.

Auto-start chooses an available loopback port. Direct HTTP clients read `bind` and `coordinator_token` from `daemon.json` in the state directory and send the token as an HTTP bearer on `/mcp/coordinator` and `/v1/status`. The stdio shim and CLI handle this automatically. Keep the state directory private to your OS account. The discovery file uses mode 0600 on Unix. A process running as the same user with filesystem access can read it.

For a Graveyard-style worker card, poll `GET /v1/status`. Each agent includes its latest thought, assistant line, current tool title, plan summary, and pending interrupt. Tasks carry a short prompt preview. Use `inspect_agent` for full task prompts, the transcript, recent stderr, findings, and changed filenames. Call `merge_worktree` on the builder after review. Cleanup closes idle attached sessions. Only a `git_worktree` workspace supports merge or cherry-pick.

By default `await_events` waits for the next state transition, including when all agents are already idle. Set `wake_on` to `interrupt_or_all_done` for a coordinator turn barrier that can return an already-pending interrupt or completed turn. Pass a snapshot's `seq` as `since_seq` to wait for a fresh matching event. UI clients can use `any_activity` to receive transcript and plan updates coalesced over 100 ms.

The permission policy acts on ACP `session/request_permission` messages. Build and test commands such as `cargo test` require coordinator review. Session approval remembers the exact declared command, tool kind, and locations. acpee answers each approved invocation using the harness's one-time option. Tier 3 requires a human decision through an MCP host that supports form elicitation and multi-round requests. The worker stays paused if the host cannot complete the form. The coordinator can reject or cancel it.

Workers receive an allowlisted environment with OS paths, locale, and profile-specific configuration and authentication variables. Multi-provider harnesses can use their own stored credentials. On restart the daemon checks recorded process identities, reconciles unfinished tasks and agents as failed, cancels pending interrupts, and preserves worktrees. Live transcript previews and stderr are in memory. Terminal task history is retained for 30 days.

## License

[MIT](LICENSE)
