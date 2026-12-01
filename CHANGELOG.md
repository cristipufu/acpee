# Changelog

## 0.2.3

- Builders appear as `spawning` while queued. A batch provisions up to three workspaces concurrently and returns results in input order.
- Worktree creation, clones and merges have a 300-second timeout. Set `ACPEE_GIT_SLOW_TIMEOUT_SECS` in the daemon environment to change it. Quick Git commands retain their 30-second limit.
- Failed, timed-out and disconnected spawns reap the Git process tree and roll back their resources. On startup, acpee removes unreferenced worktrees with Git’s initializing lock and lists other orphan paths in `status.orphans`.
