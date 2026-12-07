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
| **Antigravity** | Auto-records privately + Git worktree + edit capture + subagents | Live `thread watch` via `PreInvocation` (`metadata.user_markdown`) + MCP | `~/.gemini/config/plugins/delta` symlink + hooks + `delta-mcp` |
| **Codex CLI** | Auto-records privately + Git worktree | Live `thread watch` via `UserPromptSubmit` / `PreModelRequest` + MCP | `~/.codex/config.toml` + `~/.codex/hooks.json` + skill |
| **Zed** | Auto-records native `threads.db` (`zstd`, read-only) + Git worktree | Pull via MCP (`get_unread_updates`, `get_thread_summary`, `get_thread_messages`) | `context_servers.delta` in `~/.config/zed/settings.json` + LaunchAgent |
| **ChatGPT Dots, Cursor, Windsurf, Gemini CLI, OpenCode, custom** | Explicit write-back via `post_thread_update` and `send_to_thread` | Pull via MCP (`get_unread_updates`, `ask_threads`, `get_thread_summary`, `get_thread_messages`) | Stdio `delta-mcp` + `delta` skill |

## CLI

```sh
delta-agent detect              # Scan for installed agents
delta-agent install             # Interactive agent picker
delta-agent register <name> --mcp-config <path>
delta-agent doctor              # Check Delta CLI, contract, org, zstd, and agents
delta-agent update              # Fast-forward update from GitHub
delta-agent uninstall <agents>  # Remove only delta-agent-bridge entries
```

## Context & privacy

- **Compact both ways:** Outbound (`record_detail: "compact"`) skips raw file-read dumps (since files sync via the Git worktree) and keeps command output tails bounded. Inbound (`inbound_budget_chars: 60000`) collapses remote tool bursts into one line, hides remote thinking from model context, and preserves the opening goal plus recent turns.
- **Cache-safe hooks:** Returns `{}` when there are no unread remote updates so prompt caching stays intact.
- **Private by default:** Sessions record as `--visibility private` until you share or invite. Per-repo policy lives in `.delta/settings.json` (auto-excluded via `.git/info/exclude`).

## Tests

```sh
python3 -m unittest discover -s tests -v
```
