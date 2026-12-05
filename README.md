<p align="center">
  <img src="docs/assets/logo.svg" alt="acpee · MCP over ACP" width="216" height="84" />
</p>

<p align="center">
  <a href="https://github.com/ctrlaltship/acpee/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/ctrlaltship/acpee/ci.yml?branch=main&style=flat-square&label=ci&labelColor=0a1020&color=10b981" alt="CI" /></a>
  <img src="https://img.shields.io/badge/platform-Linux%20%7C%20macOS%20%7C%20Windows-38bdf8?style=flat-square&labelColor=0a1020" alt="Linux | macOS | Windows" />
  <img src="https://img.shields.io/badge/rust-2024-f97316?style=flat-square&labelColor=0a1020" alt="Rust 2024" />
  <img src="https://img.shields.io/badge/MCP-2026--07--28%20Stateless%20%2B%20Tasks-34d399?style=flat-square&labelColor=0a1020" alt="MCP 2026-07-28" />
  <img src="https://img.shields.io/badge/ACP-JSON--RPC%202.0-818cf8?style=flat-square&labelColor=0a1020" alt="Agent Client Protocol" />
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-94a3b8?style=flat-square&labelColor=0a1020" alt="MIT License" /></a>
</p>

<p align="center">
  <a href="#why-acpee">Why acpee</a> ·
  <a href="#claude-code-setup">Claude Code setup</a> ·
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
3. **Orchestrator ⇒ Refactor Advisors ⇒ Aggregate Findings**: Request architecture/security audits across `agy`, `claude`, `codex`, and `grok` concurrently with zero workspace duplication and schema-validated JSON output.

---

## Claude Code setup

To use Claude Code as the coordinator, [install acpee](#cli-usage) and add this entry to `.mcp.json` in your project root.

```json
{
  "mcpServers": {
    "acpee": {
      "type": "stdio",
      "command": "acpee",
      "args": ["stdio"]
    }
  }
}
```

Open Claude Code in that project, approve the server when prompted, and run `/mcp` to check that `acpee` is connected.

---

## Architecture Highlights

- **Auto-Spawning Background Daemon + Stateless MCP 2.0**:
  - Runs a persistent local supervisor (`SQLite WAL` + cross-platform process-tree reaper) reachable over **Stateless Streamable HTTP** (`/mcp/coordinator`) and a lightweight **`acpee stdio`** shim—surviving client restarts and inspectable at any time via CLI.
  - Built for MCP `2026-07-28` (`server/discover`, `SEP-2663` `io.modelcontextprotocol/tasks`) while remaining compatible with `2025-11-25` MCP hosts.
- **Bidirectional Sub-Agent Q&A via Loopback `mcpServers` Injection**:
  - Every `session/new` call automatically injects `acpee`'s scoped `/mcp/worker` endpoint (or `worker-stdio` fallback) into the sub-agent, giving workers `ask_coordinator` (mid-turn clarification without dropping context) and `submit_structured_output`.
- **Harness permissions**. Each harness runs its own tools with its native approval settings and sandbox, where available. All roles have the same permissions. If a harness asks for approval, the coordinator receives its choices through `await_events` and replies with `resolve_interrupt`.
- **Cross-Platform Process & Path Hygiene (Linux / macOS / Windows)**:
  - Unix process-group isolation (`setpgid` + `-pgid` `SIGTERM`/`SIGKILL` reaping) and Windows headless workers in kill-on-close Job Objects, `PATHEXT` `.cmd`/`.exe` shim discovery, and `\\?\` verbatim path normalization for Git for Windows.

See [docs/architecture.md](docs/architecture.md) for sequence diagrams and full protocol details.

---

## Supported Coding Agent Harnesses

| Profile | Underlying ACP Command | Notes |
| :--- | :--- | :--- |
| `agy` | `agy acp --sandbox --dangerously-skip-permissions` | Automatic tool approval inside the native terminal sandbox |
| `claude` | `claude-agent-acp` | Prefers the advertised Auto classifier, then Bypass Permissions or Accept Edits |
| `codex` | `codex-acp` | Uses the adapter’s configured permission profile or its default Auto Review mode |
| `grok` | `grok --no-auto-update --permission-mode auto agent stdio` | [Native Grok Build ACP server](https://docs.x.ai/build/cli/headless-scripting) |
| `gemini` | `gemini --acp --approval-mode=yolo` | Native Gemini CLI ACP server |
| `opencode` | `opencode acp` | Uses native project and agent permission rules |
| `goose` | `goose acp` | Autonomous mode (`GOOSE_MODE=auto`) |

---

## MCP Tool Surface

### Coordinator Tools (`/mcp/coordinator`)
| Tool | Purpose |
| :--- | :--- |
| `create_work_item` | Record a goal, its acceptance criteria and dependencies |
| `list_work_items` | Find open, completed or cancelled work and filter for ready assignments |
| `get_work_item` | Read current blockers, recent turn summaries, review verdicts and Git attempts |
| `get_work_item_turn` | Fetch one linked turn’s full prompt, report and findings by ID |
| `update_work_item` | Edit an open item, replace its dependencies or record the closing decision |
| `list_profiles` | List available harnesses, or query one profile for model and reasoning-effort choices |
| `spawn_agents` | Choose each worker’s model and effort. Start workers in `shared`, `git_worktree`, or `temp_clone` workspaces, or attach a fresh harness to a builder with `worktree_of` |
| `dispatch_prompts` | Send task instructions to existing worker sessions (`async` or `until_interrupt_or_done`) |
| `await_events` | Multiplexed barrier waiting for completions, `ask_coordinator` questions, or permission interrupts |
| `resolve_interrupt` | Choose a harness permission option or answer a worker question |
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

Install with Homebrew to get acpee and the Codex and Claude ACP adapters together. Install and sign in to the coding CLIs you want to use. Each new worker uses the CLI on the daemon’s `PATH`, so you can update Codex or Claude Code independently.

```sh
brew install ctrlaltship/tap/acpee
```

If a launcher shadows the CLI you want, set `CODEX_PATH` or `CLAUDE_CODE_EXECUTABLE` to an absolute executable path in the environment that starts the daemon. `acpee profiles` shows the CLI selected for each bundled adapter.

**Standalone installs.** Download the [release binary](https://github.com/ctrlaltship/acpee/releases/latest) for your platform. For Codex workers, use `npm install -g @agentclientprotocol/codex-acp`. For Claude workers, use `npm install -g @agentclientprotocol/claude-agent-acp`. The other profiles use their coding CLI directly. Run `acpee profiles` to see which executable is missing and how to fix it.

```sh
# Build optimized single-binary executable
cargo build --release --locked

# Attach any MCP host via stdio shim (auto-spawns background daemon if not running)
acpee stdio

# Run or inspect the background daemon directly
acpee daemon run
acpee status
acpee profiles
acpee profiles claude
```

---

## Running a coordinator

Builders appear in `acpee status` as `spawning` as soon as the batch is accepted. Up to three workspaces are provisioned concurrently per batch. Git worktree creation, clones and merges have a 300-second timeout. Set `ACPEE_GIT_SLOW_TIMEOUT_SECS` in the daemon environment to change it. Quick Git queries have a 30-second timeout.

If a batch is cancelled before it returns, acpee stops its workers and rolls back their workspaces. At startup, the daemon removes unreferenced worktrees that Git still marks as initializing. Other orphan paths appear in the top-level `orphans` array of `acpee status`.


### Build, review, and merge

1. **Connect.** Add `acpee stdio` to the coordinator’s MCP servers. It starts and authenticates to the local daemon.
2. **Build.** Call `spawn_agents` with `role: "builder"` and an absolute `repo_root`. Send instructions to its `agent_id` with `dispatch_prompts`.
3. **Review.** Spawn a fresh harness with `role: "reviewer"` and `worktree_of` set to the builder’s ID. It sees the same files and has the same permissions. Include review-only instructions in its prompt when you want findings without edits.
4. **Merge.** Call `merge_worktree` on the builder. Merge and cherry-pick require a `git_worktree`. Cleanup closes idle attached sessions.

Batch results follow input order. Each entry contains an `agent_id` or its name, profile, and error. Failed launches roll back newly provisioned workspaces. A failed reviewer launch preserves the builder’s worktree.

To run a worker in a directory you prepared, pass an absolute `workspace_path` outside the state directory. Supply `repo_root` to identify its parent repository. A registered worktree on a branch supports merge. A plain directory supports agent work. Each directory can have one live builder, and reviewers can join it with `worktree_of`.

```json
{"agents":[{"name":"parser","role":"builder","profile":"codex","repo_root":"/src/project","workspace_path":"/src/parser-worktree"}]}
```

`workspace_owned` in status tells you who handles cleanup. It is true for worktrees and clones acpee creates. Caller-provided directories, their branches, and shared workspaces stay with the caller.

### Track work across coordinator sessions

Create a work item and pass its `work_item_id` on each builder or reviewer entry in `dispatch_prompts`. Start the reviewer with `worktree_of` set to the builder’s agent ID. A request for changes can lead to another turn on the same item. Pass the item ID and the owning builder’s agent ID to `merge_worktree` to record the Git result. The coordinator closes the item explicitly after checking the result.

The CLI and MCP tools share the board in the daemon’s state directory. For a named or Graveyard-managed daemon, pass its directory with `acpee --state-dir <dir> work …`.

```sh
acpee work create "Fix sidebar scrolling" --description "Keep the last row visible"
acpee work list --ready-only
acpee work get <work-item-id>
acpee work turn <work-item-id> <task-id>
acpee work update <work-item-id> --state done --resolution "Reviewed and merged"
```

A ready item is open, all its dependencies are done, and its linked turns and merges have settled. A cancelled dependency continues to block its dependants until the coordinator edits their dependencies. Linked prompts, final reports and merge outcomes remain on the board after workers exit and ordinary turn history expires. If the daemon stops during Git, the item records an interrupted attempt on startup. Inspect the worktree and repository before retrying.

The board opens on the 25 newest open assignments. Use `before` to page or request `state: "done"` or `"cancelled"` for closed work. Opening an item returns pending questions plus its eight most recent turns and eight most recent Git attempts. Follow the separate history cursors when needed. Use `get_work_item_turn(work_item_id, task_id)` to read one full review, including after worker cleanup.

For a rolling pool, call `await_events` with `compact: true`, the pool’s `group_id` and `wake_on: "interrupt_or_any_done"`. Start with the dispatch response’s `wait_seq` so a fast completion is visible on the first wait. Continue with the last returned `seq` as `since_seq`, including when adding workers to the same pool. Each page carries current work, unanswered interrupts, and up to 25 new settlement positions with a short summary and review verdict. Drain `has_more` pages before waiting again. A daemon restart or a gap in retained turns returns `resync_required` and a fresh cursor. Read the open board and any affected items to resume. A compact wait without a cursor starts watching from the time of the call.

**Watching changes.** Coordinators use `await_events` for questions, permissions and batch completion. MCP clients can also discover the poll-only `acpee.activity` feed with `events/list`. Call `events/poll` with `{"name":"acpee.activity","cursor":null}` to start watching, then pass back the returned cursor. The feed retains the latest 4,096 changes per daemon, across restarts. On `hasMore`, fetch the next page. On `truncated`, refresh the board or worker snapshot. Each event carries identifiers for retrieving the affected records. [MCP Events specification](https://github.com/modelcontextprotocol/ext-events/blob/main/specification/beta/events/events.mdx)

**Waiting for a merge.** A client that declares the MCP Tasks extension on a board-linked `merge_worktree` request receives a durable task handle. Poll `tasks/get` for the same tool result an ordinary caller receives directly. Once acpee accepts the Git operation it finishes under the workspace lock, including if the caller disconnects or requests cancellation. Worker turns continue to use `dispatch_prompts`, `resolve_interrupt` and `await_events`. [MCP Tasks specification](https://tasks.extensions.modelcontextprotocol.io/specification/2026-07-28/tasks)

### Seed a warm build cache

Add a `.worktreeinclude` file to the root of your repository. For example, to reuse a Rust build cache while leaving out incremental compilation data:

```gitignore
target/
!target/**/incremental/
```

Only Git-ignored files matching these patterns are eligible. On a new owned worktree, acpee seeds them before the harness starts and preserves each file’s mode and modification time. Set `copy_ignored` on a spawn entry to override the file, or pass `[]` to start cold. Adopted and shared workspaces skip seeding.

acpee requests copy-on-write clones on APFS, Linux filesystems with reflink support, and Windows volumes with block cloning. A filesystem that cannot clone starts cold by default. Set `ACPEE_SEED_ALLOW_FULL_COPY=1` in the daemon environment to allow conventional copies. `ACPEE_SEED_TIMEOUT_SECS` defaults to 300. The spawn result’s `seed` reports files, logical bytes, the number of files reflinked, and milliseconds, or a skip reason or error. A seed failure still starts the worker.

### Choose a model and reasoning effort

Call `list_profiles` with `{"profile":"claude"}` to see the model names and values offered by your installed adapter. Add the chosen `model` to that call to see its effort levels. Pass `repo_root` too when the project has its own harness settings.

For example, if the adapter lists Opus 5.5 and offers `xhigh`, send this to `spawn_agents`:

```json
{
  "agents": [{
    "name": "builder",
    "profile": "claude",
    "role": "builder",
    "repo_root": "/absolute/path/to/repo",
    "model": "Opus 5.5",
    "effort": "xhigh"
  }]
}
```

Use a returned choice value or its unique display name. Omit either field to keep the harness default. An unsupported combination returns an error for that worker before its first turn.

### Watch workers

| Goal | Tool or setting |
| --- | --- |
| See the group | `acpee status` or `GET /v1/status` shows each agent’s active `model` and `effort`, recent activity, current tool, plan, and pending interrupt. |
| Inspect one worker | `inspect_agent` returns full prompts, transcript, recent stderr, findings, and changed filenames. |
| Wait for progress | `await_events` waits for the next transition, even when idle. Pass the last `seq` as `since_seq` to wait for a newer event. |
| Wait for input or completion | `wake_on: "interrupt_or_all_done"` returns immediately for a pending interrupt or a group that has finished. |
| Refill a rolling pool | Use `wake_on: "interrupt_or_any_done"` to wake on one watched task completing, failing, or being cancelled, a pending interrupt, or a worker exit. |
| Update a live UI | `wake_on: "any_activity"` includes transcript and plan updates, coalesced over 100 ms. |

Each record in `agents[]` includes the harness’s current model and effort values. Either field can be `null` when unknown. Model switches and harness configuration updates refresh the card, and the last known selection survives daemon restarts.

In the legacy `await_events` view (omit `compact`), passing `since_seq` includes full outcomes for newly settled tasks. Older settled tasks contain just `id`, `agent_id`, `status`, and `outcome_chars` (the character count of the serialized outcome, or zero when absent). Fetch the original outcome through `inspect_agent`. Omit `since_seq` for the full snapshot.

**Polling status.** `acpee status` and `GET /v1/status` return every agent whose status is other than `terminated` (including failed agents), active tasks and pending interrupts. Task outcomes are omitted. The `totals` object counts live and terminated agents and active and settled tasks. A new CLI also trims responses from older daemons, so upgrading the CLI takes effect for existing coordinators immediately.

Use `inspect_agent` with an agent ID for a full task report. To browse the entire retained history, use `acpee status --all` or `GET /v1/status?all=true`.

**Stable status interface.** In both `acpee --state-dir <dir> status` and `GET /v1/status`, each element of `agents` has these flat fields: `id`, `name`, `profile_id`, `status`, `current_tool_title`, `last_thought`, `last_assistant_line`, `pending_interrupt`, `model`, and `effort`. An unknown value is JSON `null`. Clients can depend on these field names and accept additional fields.

### Close a coordinator

```sh
acpee --state-dir <dir> teardown --dry-run
acpee --state-dir <dir> teardown
```

1. **Preview.** Read `agents`, `orphans`, and `totals`. Each row shows the dirty file count, `would_back_up`, planned removal, and `unmerged_commits`. That count covers branch commits reachable from neither its creation base nor the repository’s current HEAD. A `null` count means unknown.
2. **Tear down.** acpee saves dirty owned workspaces, stops workers, removes their workspaces, then stops the daemon. A real report includes `backup_ref`, `removed`, and `branch_deleted`. Branches with unique commits appear in `kept_branches`. Caller-owned directories stay in place.
3. **Check the exit code.** Exit 1 identifies an error in the JSON report. A failed backup leaves that workspace in place. Retry before deleting the state directory. Backup-aware live teardown requires a 0.4.0 or newer daemon. Offline teardown also works on older state directories.

**Background deletion.** When possible, acpee moves the checkout into private trash on the same filesystem and unregisters it immediately. `removed: true` means the workspace is out of place. `draining: true` means trash remained when the report was generated. Disk space returns as the background process deletes files. Startup and teardown retry leftover trash. Locked worktrees and failed renames use synchronous removal.

For a custom coordinator state directory, trash defaults to `trash/` under acpee’s platform state root (typically `~/.local/state/acpee/trash` or `%LOCALAPPDATA%\acpee\trash`). When that root is the coordinator state directory, trash uses its sibling `acpee-trash`. Set `ACPEE_TRASH_DIR` to a dedicated absolute directory outside the coordinator state directory on the same volume.

### Recover a workspace backup

Before removing a dirty owned worktree or clone, including a discard, acpee records a commit under `refs/acpee-backup/<agent_id>` in the original repository. It captures the current contents of modified, deleted and non-ignored untracked files. Ignored build output and changes inside submodules are excluded. The original staging index and stash stay untouched.

```sh
git for-each-ref refs/acpee-backup
git show refs/acpee-backup/<agent_id>
git worktree add -b recovered-builder ../recovered-builder refs/acpee-backup/<agent_id>
git update-ref -d refs/acpee-backup/<agent_id>
```

### Permissions and daemon state

- **Approvals.** Only a harness permission request pauses work for approval. Choose one of its `option_id` values with `select_option`, or use `allow_once` or `reject`. The harness controls the scope of its approval options.
- **Questions.** Workers can call `ask_coordinator` with a free-text question or a list of choices. Reply with `resolve_interrupt` using `action: "answer"` and the answer text.
- **Diagnostics.** The detached daemon keeps a 256 KiB `daemon.log` in the state directory. Each live worker has a separate 8 KiB stderr tail in `inspect_agent`.
- **Direct HTTP.** Read the loopback address (`bind`) and `coordinator_token` from `daemon.json`. Send the bearer token on `/mcp/coordinator` and `/v1/status`. Keep the state directory private. The discovery file uses mode `0600` on Unix.
- **Workers.** The environment allowlist includes OS paths, locale, and profile-specific credentials and configuration. Harnesses can also use their stored credentials.
- **Restart.** The daemon checks process identities, marks unfinished work failed, cancels pending interrupts, and preserves worktrees. Previews and stderr live in memory. Terminal tasks are retained for 30 days.

## License

[MIT](LICENSE)
