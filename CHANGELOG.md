# Changelog

## 0.4.5

### Carry assignments from build through review and merge

- Create durable work items from MCP or `acpee work`. Link builder turns, reviews and Git merges with the same `work_item_id`. Track dependencies, pending questions and merge results across coordinator sessions. Linked reports remain available after ordinary turn retention or worker cleanup.
- The board opens on the 25 newest open assignments. An item shows eight recent turn summaries and eight recent merge attempts. Page back for older decisions, filter explicitly for closed work, or use `get_work_item_turn` to retrieve one full review and its findings.
- Rolling pools can call `await_events` with `compact: true`. Start with the dispatch batch’s `wait_seq`, then use each returned `seq` to receive active work, unanswered questions and brief new completions. Backlogs are paged. Cursor gaps tell the coordinator to refresh the board.
- Clients that support MCP Events can poll the durable `acpee.activity` feed. It retains the latest 4,096 changes and signals a replay gap. Clients that support MCP Tasks can track a board-linked merge by its task ID, including after reconnecting.
- Existing Graveyard status calls, unlinked dispatch and ordinary waits keep their existing contracts. An active daemon can finish its current work during an upgrade. Start a daemon on 0.4.5 to use the board and compact waits.

## 0.4.4

### Preserve worker visibility when a daemon is busy

`acpee status` now allows three seconds for the local daemon’s health check. If the check times out, the command exits with an error so callers can keep the last known workers. A state directory still owned by a daemon during startup also reports temporary unavailability. An unused directory or a stale discovery record left by an exited daemon can still report `stopped`.

An MCP client attaching during daemon startup waits for the existing owner. A timed-out health check no longer triggers another daemon launch. Updating the CLI applies the status fix to existing daemons and their workers.

## 0.4.3

### Keep MCP tools connected after an idle period

An idle Codex coordinator could lose every acpee tool after five minutes. The daemon and its workers kept running, but the next tool call closed the stdio connection and Codex reported `Transport closed`.

The coordinator and worker stdio bridges now renew an expired HTTP session with the original client capabilities and negotiated protocol version. The host keeps its connection. The bridge retries the rejected call once. A tool error or an interrupted HTTP request never triggers automatic replay.

A running daemon can continue serving its workers during the upgrade. A client whose bridge already exited needs one fresh MCP connection to use the fix.

The locked `pin-project-lite` dependency also moves from the withdrawn 0.2.18 release to 0.2.19.

## 0.4.2

### Keep acpee tools connected in Agy

Agy could list acpee’s tools and then lose the connection on the next turn. It sent a workspace roots notification that MCP `2026-07-28` removed. When the daemon rejected the notification with HTTP 400, the stdio bridge exited. The bridge now keeps the connection open and serves the next tool call.

If your session has already lost access to acpee’s tools, upgrade acpee and reconnect the MCP server in your client. The daemon and its workers can keep running.

Tool discovery and a `list_profiles` call were verified with Agy 1.5.24, Codex CLI 0.172.0, Claude Code 2.1.336, and Grok 2.0.5 on macOS.

## 0.4.1

### Keep coordinator status small on long runs

`acpee status` and `GET /v1/status` now return active tasks and agents whose status is other than `terminated`. The new `totals` field counts retained history. Polls read committed rows independently of workspace creation, merges and teardown. Upgrading the CLI also gives an existing daemon's callers the compact output immediately. Use `status --all` to browse history or `inspect_agent` for one worker's full report.

### Make tool choices discoverable in MCP clients

`tools/list` now explains how to adopt or share a workspace, seed a builder cache with `copy_ignored`, and interpret each worker’s `seed` result. Coordinators can discover all four event modes, resume a rolling pool using its cursor, and see which workspace and branch a discard can remove. Workers can ask free-text questions or suggest choices.

## 0.4.0

### Recover unfinished builder work

Teardown and discard now save dirty files from an owned worktree or temporary clone to `refs/acpee-backup/<agent_id>` in the original repository. A failed backup keeps the workspace available for a retry. Preview with `teardown --dry-run` and look for `would_back_up`. The real report includes the recovery ref as `backup_ref`.

### Close large worktrees without waiting for cache deletion

acpee moves owned workspaces into private trash and unregisters them before returning. A detached process reclaims the disk space. The report’s `draining` field indicates pending deletion. Set `ACPEE_TRASH_DIR` to select a trash directory on the workspace volume. Locked worktrees and failed renames use the synchronous fallback.

### Start builders with a warm cache

List ignored build artifacts in `.worktreeinclude`, or supply `copy_ignored` per agent. New owned worktrees reuse matching files via copy-on-write where supported, preserving modification times and modes. Spawn results report how much was seeded. Filesystems without cloning start cold unless the daemon has `ACPEE_SEED_ALLOW_FULL_COPY=1`.

When multiple coordinators share a repository, acpee serializes Git’s short worktree registration step. Builders continue to check out files concurrently. This avoids Git reading another builder’s unfinished registration under load.

### Clean up merged builder branches

Teardown deletes an owned branch when all its commits are already in its creation base or the repository’s current HEAD, including fast-forward and merge-commit integrations. Branches with unique commits are retained and listed in `kept_branches`.

## 0.3.0

### Preview what closing a coordinator will remove

Run `acpee --state-dir <dir> teardown --dry-run` to see how many files have uncommitted changes in each workspace, how many commits each branch has gained since creation, and which worktrees, clones, and branches acpee would remove.

Run the same command without `--dry-run` to stop the workers and remove their owned workspaces, including uncommitted edits. Branches with commits beyond their creation point are kept. Both commands return JSON. A partial failure identifies the affected entries and exits with code 1 so the caller can retry before deleting the state directory. Live teardown requires a 0.3.0 daemon. Older state directories can be cleaned up offline.

### Bring an existing workspace

`spawn_agents` accepts an absolute `workspace_path` for directories prepared by the caller. A builder can merge from an adopted Git worktree and keep the checkout and branch. Status exposes `workspace_owned`, and a second live builder on the same path is refused. Reviewers can still join the builder with `worktree_of`.

### Refill a worker pool as soon as one task finishes

Set `await_events.wake_on` to `interrupt_or_any_done` to wake for a finished, failed, or cancelled task, a pending interrupt, or a worker exit. Pass the previous `seq` as `since_seq` to receive each newly settled task’s full outcome once. Older tasks return just `id`, `agent_id`, `status`, and `outcome_chars`. Use `inspect_agent` to read a full outcome later.

The flat status fields used by Graveyard are now a tested interface, including `current_tool_title`, `last_thought`, `last_assistant_line`, `pending_interrupt`, `model`, and `effort`.

## 0.2.3

Large builder batches now show progress in `acpee status` while Git checks out their worktrees.

- Every queued builder appears as `spawning` before checkout. Each batch provisions up to three workspaces concurrently and returns successes and failures in input order.
- Worktree creation, clones, and merges get **300 seconds** by default. Override this with `ACPEE_GIT_SLOW_TIMEOUT_SECS` in the daemon environment. Quick Git queries keep their 30-second limit.
- A failed checkout, timeout, or disconnected spawn client now triggers cleanup of the Git process tree, partial checkout, branch, registration, and agent record.
- On startup, the daemon removes unreferenced worktrees that Git still marks as initializing. Other orphan paths appear in the top-level `orphans` array in status for inspection.

## 0.2.2

Homebrew now installs the Codex and Claude ACP adapters alongside acpee. Workers use the Codex or Claude Code CLI already installed on your machine, so you can update either CLI independently.

- `acpee profiles` shows which CLI each bundled adapter will launch. Set `CODEX_PATH` or `CLAUDE_CODE_EXECUTABLE` in the daemon environment to select a specific executable when a shim shadows it on `PATH`.
- Standalone installations report a missing adapter and how to install it. The adapter packages are `@agentclientprotocol/codex-acp` and `@agentclientprotocol/claude-agent-acp`.
- The README includes a project-level `.mcp.json` example for using Claude Code as the coordinator.

## 0.2.1

`acpee status` and `GET /v1/status` expose the active `model` and reasoning `effort` on each agent. These fields follow harness configuration changes and model switches. Unknown values appear as `null`, and the daemon retains the last known selection across restarts.

## 0.2.0

Coordinators can select a model and reasoning effort for each worker before its first turn.

- Call `list_profiles` with a profile to discover its models. Add a model to discover its supported effort levels. The same choices are available through `acpee profiles <profile> [--model <model>]`.
- Pass `model` and `effort` on a `spawn_agents` entry. Omit either to use the harness default. An unsupported combination returns an error for that worker.

## 0.1.1

Fixed a worker startup race on Linux and macOS. acpee now waits for the process-group leader to install its shutdown handler before launching the harness. This keeps the leader available to reap descendants even when the worker exits immediately. If the leader fails to signal readiness within five seconds, the spawn reports an error.
