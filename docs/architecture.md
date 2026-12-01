# `acpee` Architecture

`acpee` is a stateless **Model Context Protocol (MCP)** control plane backed by an auto-spawning local **Rust supervisor daemon** that coordinates multiple **Agent Client Protocol (ACP)** coding agents (`agy`, `claude`, `codex`, `grok`, `gemini`, `opencode`, `goose`).

---

## 1. System Topology

```mermaid
flowchart LR
    Human["Human User"] <-->|"Chat"| Host["Coordinator Agent (MCP Host)"]
    Host <-->|"Stateless MCP HTTP or acpee stdio<br/>/mcp/coordinator"| Daemon["acpee Background Daemon"]

    subgraph Core["Stateful Supervisor Core (Tokio + SQLite WAL)"]
        Daemon --> Reactor["Task & Interrupt Reactor"]
        Daemon --> Worktree["Git Worktree Manager"]
    end

    Reactor <-->|"ACP (stdio JSON-RPC 2.0)"| W1["agy acp (Builder 1)"]
    Reactor <-->|"ACP (stdio JSON-RPC 2.0)"| W2["codex-acp (Builder 2)"]
    Reactor <-->|"ACP (stdio JSON-RPC 2.0)"| W3["claude-agent-acp (Reviewer)"]
    Reactor <-->|"ACP (stdio JSON-RPC 2.0)"| W4["grok agent stdio (Advisor)"]

    W1 -.->|"Loopback Stateless MCP HTTP<br/>/mcp/worker (Bearer token)"| Daemon
    W2 -.->|"Loopback Stateless MCP HTTP<br/>/mcp/worker"| Daemon
    W3 -.->|"Loopback Stateless MCP HTTP<br/>/mcp/worker"| Daemon
```

### Why Auto-Spawning Daemon + Stateless HTTP?
- **Stateless MCP Wire (`2026-07-28`)**: Every HTTP request to `/mcp/coordinator` or `/mcp/worker` is self-contained, backed by durable handles (`agent_id`, `task_id`, `interrupt_id`) stored in SQLite WAL.
- **Persistent Process Supervision**: ACP agents are stateful child processes with open `stdio` pipes. Hosting them inside `acpee daemon` means active sub-agents survive MCP host reloads, can be inspected from `acpee status`, and are accessible identically via HTTP or `acpee stdio`.

---

The `acpee-domain` crate owns IDs, interrupt resolution, and lifecycle transitions. The daemon composes separate services for workspaces, turns, permissions, and status over the runtime, workspace, profile, and repository ports. The HTTP, MCP, and SQLite adapters share their JSON representations in `src/wire`.

## 2. Headless ACP Capabilities (`acpx` Model)

During the ACP `initialize` handshake with each spawned agent, `acpee` advertises:
- `fs.readTextFile = false`
- `fs.writeTextFile = false`
- `terminal = false` (configurable per profile)

The harness runs its native tools in the assigned working directory. acpee mediates the permission requests it receives over ACP. Enforcement of other operations depends on the harness and OS. Reviewers run a fresh harness in their builder’s working directory.

---

## 3. Bidirectional Communication

### Upstream Channel 1: Loopback Worker MCP (`/mcp/worker`)
When calling `session/new`, `acpee` injects a per-worker loopback MCP server entry (`http://127.0.0.1:<port>/mcp/worker` with a scoped bearer token) into `mcpServers`. Sub-agents gain:
1. `ask_coordinator(question, choices?, context?)` — pauses the worker's tool call, emits a `question` interrupt to the Coordinator, and returns the Coordinator's answer inline without ending the ACP turn.
2. `submit_structured_output(verdict?, findings[], summary)` — emits schema-validated JSON results for Reviewers and Advisors.

### Harness permission requests

All roles use the same native harness permissions. The harness decides which tools can run, applies its sandbox or classifier where available, and emits `session/request_permission` when it needs a decision. acpee forwards the offered options to the coordinator. With `resolve_interrupt`, the coordinator can select the exact `option_id`, approve once, or reject. The harness defines how long a selected approval lasts. Cancelling the turn also cancels its pending request.

---

## 4. Orchestration Workflows

1. **Builder ⇒ Reviewer**: Spawn a builder and dispatch the task. Spawn a reviewer with `worktree_of` set to the builder ID. The reviewer reads the same files in a separate ACP session. After approval, merge the builder’s worktree. Cleanup closes its idle attached sessions.
2. **Orchestrator ⇒ Fan-Out Builders ⇒ Reviewers**: Batch-spawn N builders under a `group_id`, dispatch asynchronously, service live questions/permissions via `await_events`, run paired reviewers per worktree, and merge verified branches.
3. **Orchestrator ⇒ Refactor Advisors ⇒ Aggregate**: Spawn N `advisor` workers in `shared` workspace mode across heterogeneous harnesses (`agy`, `claude`, `codex`, `grok`), collect `submit_structured_output` payloads, and synthesize findings.
