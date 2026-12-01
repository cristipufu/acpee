# Working on acpee

- `acpee` is written in Rust (edition 2024). Commit `Cargo.lock` whenever dependencies change. End users must not need Python, Node, or a separate runtime for the `acpee` binary itself.
- With each version bump, add a `## <version>` section to `CHANGELOG.md`. Run `python3 scripts/release-notes.py` from the repository root to preview the notes that CI will publish for that version.
- Compiler and Clippy guardrails (`unwrap_used`, `expect_used`, `panic`, `todo`, `unimplemented`, `dbg_macro`, and `unsafe_code` are all `deny` at crate level):
  - `cargo fmt --all -- --check`
  - `cargo clippy --all-targets -- -D warnings`
  - `cargo test --locked`
  - `cargo build --release --locked` (keep uncompressed release binary under 10 MiB)
- Strict Hexagonal Architecture (inward-only dependencies):
  1. **`src/domain/`**: The independently compiled `acpee-domain` crate, a pure Rust domain core (strongly-typed IDs, redacted constant-time `WorkerToken`, validated `AgentStatus` / `TaskLifecycleStatus` state machines, `ByteBoundedRing`, harness permission choices and worker questions). Zero async, zero I/O, zero wire crates.
  2. **`src/ports/`**: Trait boundaries (`AgentRuntime`, `WorkerSession`, `RuntimeEventSink`, `WorkspaceManager`, `StateRepository`, `ProfileCatalog`).
  3. **`src/app/`**: `OrchestratorService` composes workspace, turn, permission, and status services. `InterruptReactor` owns pending waiters. Never hold `Mutex` locks across `.await` points. Every pending waiter uses an RAII drop ticket (`PendingInterruptTicket`), and every `spawn_agents` call rolls back provisioned git worktrees on failure.
  4. **`src/infra/`**: Driven adapters (`StdioAcpRuntime` over `agent-client-protocol-schema`, `SupervisedProcess` with isolated POSIX process groups `setpgid` + `-pgid` reaping and bounded line framing, `GitWorkspaceManager` preserving dirty worktrees on merge conflict, `SqliteStateRepository` in WAL mode).
  5. **`src/adapters/`**: Driving adapters (`CoordinatorMcpServer` & `WorkerMcpServer` via `rmcp` `StreamableHttpService`, `daemon_http`, auto-spawning `stdio_shim`, and `clap` CLI).
- Tests must use temporary directories/databases (`tempfile`) and local mock ACP subprocesses—never mutate user repositories, send input to user terminals, or kill unrelated processes.
