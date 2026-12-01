# `acpee` Architecture

`acpee` is a stateless **Model Context Protocol (MCP)** control plane backed by an auto-spawning local **Rust supervisor daemon** that coordinates multiple **Agent Client Protocol (ACP)** coding agents (`agy`, `claude`, `codex`, `grok`, `gemini`, `opencode`, `goose`).

---

## 1. System Topology

```mermaid
flowchart LR
    Human["Human User"] <-->|"Chat & Elicitation UI"| Host["Coordinator Agent (MCP Host)"]
    Host <-->|"Stateless MCP HTTP or acpee stdio<br/>/mcp/coordinator"| Daemon["acpee Background Daemon"]

    subgraph Core["Stateful Supervisor Core (Tokio + SQLite WAL)"]
        Daemon --> Reactor["Task & Interrupt Reactor"]
        Daemon --> Policy["3-Tier Permission Gatekeeper"]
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

The `acpee-domain` crate owns IDs, permission policy, and lifecycle transitions. The daemon composes separate services for workspaces, turns, permissions, and status over the runtime, workspace, profile, and repository ports. The HTTP, MCP, and SQLite adapters share their JSON representations in `src/wire`.

## 2. Headless ACP Capabilities (`acpx` Model)

During the ACP `initialize` handshake with each spawned agent, `acpee` advertises:
- `fs.readTextFile = false`
- `fs.writeTextFile = false`
- `terminal = false` (configurable per profile)

The harness runs its native tools in the assigned working directory. acpee mediates the permission requests it receives over ACP. Enforcement of other operations depends on the harness and OS. Reviewers run a fresh harness in their builder’s working directory.

---

## 3. Bidirectional Communication & 3-Tier Approvals

### Upstream Channel 1: Loopback Worker MCP (`/mcp/worker`)
When calling `session/new`, `acpee` injects a per-worker loopback MCP server entry (`http://127.0.0.1:<port>/mcp/worker` with a scoped bearer token) into `mcpServers`. Sub-agents gain:
1. `ask_coordinator(question, choices?, context?)` — pauses the worker's tool call, emits a `question` interrupt to the Coordinator, and returns the Coordinator's answer inline without ending the ACP turn.
2. `submit_structured_output(verdict?, findings[], summary)` — emits schema-validated JSON results for Reviewers and Advisors.

### Upstream Channel 2: 3-Tier `session/request_permission` Gatekeeper
1. **Tier 1 — Fast-Path Role Policy (0ms, 0 LLM tokens)**:
   - The `reviewer` and `advisor` policies reject reported writes and shell execution.
   - The `builder` policy allows reported reads and edits with known in-workspace locations. Build and test commands require coordinator review. The `custom` role delegates ordinary requests to the coordinator.
2. **Tier 2 — Coordinator-in-the-Loop (`await_events` / `resolve_interrupt`)**:
   - Unmatched requests pause the ACP RPC and surface a `permission` interrupt to the Coordinator LLM, allowing it to approve (`allow_once`, `allow_session`) or reject with guidance on the user's behalf.
3. **Tier 3 — Human Escalation (MCP Elicitation / MRTR)**:
   - When the coordinator calls `resolve_interrupt` on a high-impact permission, the daemon returns an MCP form elicitation. Explicit escalation also requires the form. The host echoes signed, interrupt-specific request state and the human decision. An accepted form approving the invocation grants one use. Declining rejects it. A host without multi-round form support can reject the request or cancel the turn.

---

## 4. Orchestration Workflows

1. **Builder ⇒ Reviewer**: Spawn a builder and dispatch the task. Spawn a reviewer with `worktree_of` set to the builder ID. The reviewer reads the same files in a separate ACP session. After approval, merge the builder’s worktree. Cleanup closes its idle attached sessions.
2. **Orchestrator ⇒ Fan-Out Builders ⇒ Reviewers**: Batch-spawn N builders under a `group_id`, dispatch asynchronously, service live questions/permissions via `await_events`, run paired reviewers per worktree, and merge verified branches.
3. **Orchestrator ⇒ Refactor Advisors ⇒ Aggregate**: Spawn N `advisor` workers in `shared` workspace mode across heterogeneous harnesses (`agy`, `claude`, `codex`, `grok`), collect `submit_structured_output` payloads, and synthesize findings.
