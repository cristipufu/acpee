# Changelog

## 0.3.0

- Preview and remove a coordinator’s workers and owned workspaces with `teardown [--dry-run]`. Both live and offline runs return JSON and preserve branches with commits beyond the creation base.
- Spawn in a caller-prepared directory with `workspace_path`. Status reports ownership. Adopted Git worktrees can merge and stay on disk.
- Pin the flat agent fields consumed by Graveyard. For rolling pools, `await_events` accepts `interrupt_or_any_done`. Passing `since_seq` sends full outcomes for newly settled tasks and four-field summaries for older ones.

## 0.2.3

- Builders appear as `spawning` while queued. A batch provisions up to three workspaces concurrently and returns results in input order.
- Worktree creation, clones and merges have a 300-second timeout. Set `ACPEE_GIT_SLOW_TIMEOUT_SECS` in the daemon environment to change it. Quick Git commands retain their 30-second limit.
- Failed, timed-out and disconnected spawns reap the Git process tree and roll back their resources. On startup, acpee removes unreferenced worktrees with Git’s initializing lock and lists other orphan paths in `status.orphans`.
