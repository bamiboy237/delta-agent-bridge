# Design: `delta-agent-bridge` — Agent-Agnostic Bidirectional Delta Plugin & CLI

## 1. Intent & Why

Previously, the local `delta` plugin (`~/.gemini/config/plugins/delta`) was one-way and Antigravity-only: Antigravity could read Delta threads via MCP, but Delta, Claude Code, Codex, ChatGPT Dots, and Zed could not read Antigravity sessions or collaborate with them.

`delta-agent-bridge` is a general-purpose, zero-dependency, open-source repository (`delta-agent-bridge`) that makes **Delta the shared thread and Git worktree bus across coding agents**. Roughly 90% of the system (Delta CLI wrapper, durable outbox, outbound/inbound compaction, `RemoteView`, worktree/watch coordinator, stdio MCP server, and agent auto-installer CLI) is host-agnostic. Thin host adapters under `adapters/` wire each agent's lifecycle hooks, local databases, and transcript formats into the shared core.

**v1 target hosts & capabilities:**
1. **Antigravity (full bidirectional):** Automatic private recording, Git worktree sync, live `thread watch` + `thread mount`, remote message injection (`metadata.user_markdown` for inline UI rendering), turn supersession, subagent child threads, edit capture, and unified MCP tools.
2. **OpenAI Codex CLI (full bidirectional):** Native `.codex-plugin/plugin.json`, lifecycle hooks (`~/.codex/hooks.json`), MCP config (`~/.codex/config.toml`), and Codex JSONL session translator.
3. **Zed (automatic private recording + MCP):** Merges `context_servers.delta` into `~/.config/zed/settings.json` and runs a lightweight read-only `threads.db` watcher (`delta-agent watch-zed` / LaunchAgent) that records Zed's native agent threads (SQLite + `zstd` JSON blobs) into private Delta threads with Git worktree attachment.
4. **ChatGPT Dots, Cursor, Windsurf, Gemini CLI, OpenCode, Claude Code, & custom agents:** Auto-detected by the `delta-agent` CLI, wired into `delta-mcp` + shared skills, and dynamically extensible via `delta-agent register`.

## 2. Goals, Non-Goals, and Anti-Goals

### Goals
- **Automatic discovery, installation, & dynamic registration (`delta-agent` CLI):** Modeled on `skills.sh` (`detect`, `install`, `uninstall`, `register`, `doctor`, `watch-zed`).
- **Automatic private recording across Antigravity, Codex, and Zed:** Sessions automatically record into private Delta threads (`--source <agent> --external-id <session_id> --visibility private`) with Git worktrees attached when inside a Git repository, respecting per-repo `.delta/settings.json` sync policies (`private`, `team`, `manual`).
- **Compaction in both directions & cache safety:**
  - **Outbound (`record_detail: "compact"` default):** User and agent prose stays full; read/search/list tools record concise metadata summaries instead of dumping file bodies; edit tools record path + compact diff; shell/test tools keep exit code + bounded tail (`<= 2 KiB` ok, `<= 4 KiB` error); thinking capped at `2048` chars (`include_thinking` toggle).
  - **Inbound (`inbound_budget_chars: 60000` default):** Remote tool calls collapse into one-line digests (with `<= 300` char error snippets on failure); remote `agent_thought` is omitted from model context; smart join window preserves message #1 + the most recent compacted messages, tool digests, and active review comments up to `60,000` chars; hooks emit `{}` when `inbox.jsonl` is empty to keep prompt/KV caching intact.
- **Full two-way collaboration & `delta-claude` workflow parity:** 7 preserved read/handoff MCP tools + 16 collaboration, policy, and org tools (`recording_status`, `share_thread`, `unshare_thread`, `invite_to_thread`, `join_thread`, `leave_thread`, `pause_recording`, `resume_recording`, `fork_thread`, `send_to_thread`, `stop_thread`, `get_unread_updates`, `post_thread_update`, `list_orgs`, `select_org`, `setup_repo`).
- **Zero-dependency distribution:** Pure Python 3.9+ standard library, zero third-party packages, zero build step.

### Non-Goals & Anti-Goals
- Never access Delta's internal database directly; use `delta --json ...` exclusively.
- Never write to Zed's `threads.db`; open it strictly read-only.
- Never block agent turns on remote network I/O in synchronous hooks.
- Never reuse a sequence number for different content or delete an outbox record before confirmation.
- Never echo local items back into `inbox.jsonl` or re-record injected `[Delta]` rows.
- Never clobber unrelated keys when patching user MCP/hook/settings configs.

## 3. Architecture Summary

- **`delta_bridge/`**: Shared host-agnostic core (`cli.py`, `config.py`, `state.py`, `outbox.py`, `compaction.py`, `remote_view.py`, `subagents.py`, `bridge.py`, `registry.py`, `installer.py`, `mcp_server.py`).
- **`adapters/`**: Thin host integrations (`antigravity/`, `codex/`, `zed/`).
- **`bin/`**: Executable entrypoints (`delta-agent`, `delta-mcp`, `delta-hook`, `delta-bridge`).
- **Root manifests**: `plugin.json`, `mcp_config.json`, `hooks.json`, `skills/delta/SKILL.md`, `.codex-plugin/plugin.json`, `.mcp.json`.
