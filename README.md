# delta-agent-bridge

Hey, I love using Antigravity and I built this plugin for Delta. I thought it would be cool to also have the plugin be able to connect all my agents. I think this would probably help solve the problem for transferring context amongst agents. Feel free to drop a pull request and let me know how we could improve it.

## Install

Requirements: Python 3.9+, `git`, and the [Delta CLI](https://delta.dev/docs/cli/get-started) signed in (`delta auth`). For automatic Zed thread recording on Python < 3.14, also install `zstd`.

```sh
curl -fsSL https://raw.githubusercontent.com/bamiboy237/delta-agent-bridge/main/install.sh | sh
```

Or install non-interactively:

```sh
# Specific agents
curl -fsSL https://raw.githubusercontent.com/bamiboy237/delta-agent-bridge/main/install.sh | sh -s -- antigravity codex zed

# Everything detected without prompts
curl -fsSL https://raw.githubusercontent.com/bamiboy237/delta-agent-bridge/main/install.sh | sh -s -- --all --yes
```

## What each agent gets

| Agent | Outbound (Agent -> Delta) | Inbound (Delta -> Agent) | Wiring |
|---|---|---|---|
| **Antigravity** | Opt-in recording + Git worktree + edit capture + subagents | Live `thread watch` via `PreInvocation` (`metadata.user_markdown`) + MCP + `/delta` prompts | `~/.gemini/config/plugins/delta` symlink + hooks + `delta-mcp` |
| **Codex CLI** | Opt-in recording + Git worktree + framing filter | Live `thread watch` via `UserPromptSubmit` / `PreModelRequest` + MCP + `/delta` skills | `~/.codex/config.toml` + `~/.codex/hooks.json` + skills |
| **Zed** | Native `threads.db` (`zstd`, read-only) + Git worktree | Pull via MCP (`get_unread_updates`, `search_threads` with `matched_messages`, `get_thread_prose`, `get_thread_messages`) + `/delta` prompts | `context_servers.delta` in `~/.config/zed/settings.json` + LaunchAgent |
| **ChatGPT Dots, Cursor, Windsurf, Gemini CLI, OpenCode, custom** | Explicit write-back via `post_thread_update` and `send_to_thread` | Pull via MCP (`get_unread_updates`, `ask_threads`, `search_threads`, `get_thread_prose`, `get_thread_messages`) | Stdio `delta-mcp` + `/delta`, `/delta-join`, `/delta-share` skills |

## CLI

```sh
delta-agent detect              # Scan for installed agents
delta-agent install             # Interactive agent picker
delta-agent register <name> --mcp-config <path>
delta-agent doctor              # Check Delta CLI, contract, org, zstd, and agents
delta-agent update              # Fast-forward update from GitHub
delta-agent uninstall <agents>  # Remove only delta-agent-bridge entries
```

## Slash commands & opt-in sync

Chats do not create standalone Delta threads on startup by default (`default_sync_mode: "manual"`). Activate or connect a chat on demand:

- `/delta`: Show current session status and pick an action (join, start private recording, share, message another thread, or configure repo policy).
- `/delta-join [url-or-query]`: Join an existing Delta thread, mount its shared worktree, and pull recent context without uploading prior private turns.
- `/delta-share [emails]`: Start recording the current chat and share it with your team or invited emails.

Antigravity, Codex CLI, Cursor, Gemini CLI, and Claude Code expose these as skills, and MCP clients with prompt support (including Zed) also receive them via MCP `prompts/list` and `prompts/get`.

## Participant registry & `@mention` wake-up

Joined and recorded threads automatically register each agent under a stable handle (`@antigravity`, `@codex`, `@zed`, `@delta`, etc.) and track model switches silently without changing identity:

- `list_thread_participants` / `register_participant`: Inspect or update agent handles, current and previous models, and wake capabilities.
- `ping_agent`: Mention another participant (`@codex`, `@antigravity`, `@zed`, `@delta`) and wake headless runners (`agy --print`, `codex exec resume`, `claude -p`, or `delta thread send`) automatically, or queue inbox pings for inbox-only hosts (Zed).
- `configure_auto_wake`: Per-thread controls for `auto_wake` (on by default), `wake_mode` (`read_only` default or opt-in `worktree_edit`), and `max_hops` (default `5`).

## Context & privacy

- **Compact both ways:** Outbound (`record_detail: "compact"`) skips raw file-read dumps (since files sync via the Git worktree) and keeps command output tails bounded. Inbound (`inbound_budget_chars: 60000`) collapses remote tool bursts into one line, hides remote thinking from model context, and preserves the opening goal plus recent turns.
- **Cache-safe hooks:** Returns `{}` when there are no unread remote updates so prompt caching stays intact.
- **Opt-in & private by default:** Global sync defaults to `manual` so chats stay local until you run `/delta`, `/delta-join`, `/delta-share`, or set `.delta/settings.json` (`setup_repo` with `private`, `team`, or `manual`, auto-excluded via `.git/info/exclude`). When recorded, new threads start as `--visibility private` until shared.

## Tests

```sh
python3 -m unittest discover -s tests -v
```
