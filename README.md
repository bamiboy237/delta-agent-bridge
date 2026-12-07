# delta-agent-bridge

Connect Antigravity, Codex CLI, Zed, ChatGPT Dots, and any MCP coding agent to Delta threads and shared Git worktrees.

I originally built a read-only Delta MCP plugin so Antigravity could inspect Delta and Claude Code threads. The next obvious gap was the reverse direction: letting Delta, Claude Code, Codex, Zed, and my ChatGPT Dots read Antigravity sessions, pick up where an agent hit its usage limit, or collaborate on the same branch without blowing up every agent's context window.

Delta handles auth, cloud sync, search, worktrees, and CRDT thread storage. This repo wires your local coding agents into Delta's CLI contract (`delta thread ...`) through a zero-dependency Python 3 core.

## What each agent gets

| Agent | Outbound (Agent -> Delta) | Inbound (Delta -> Agent) | How it connects |
|---|---|---|---|
| **Antigravity** | Auto-records sessions privately + Git worktree + edit capture + subagents | Live `thread watch` injected via `PreInvocation` (`metadata.user_markdown` inline UI) + MCP | Native plugin symlink (`~/.gemini/config/plugins/delta`) + hooks + `delta-mcp` |
| **Codex CLI** | Auto-records sessions privately + Git worktree | Live `thread watch` injected via `UserPromptSubmit` / `PreModelRequest` + MCP | `.codex-plugin` + `~/.codex/config.toml` + `~/.codex/hooks.json` |
| **Zed** | Auto-records native threads privately via read-only `threads.db` (`zstd`) watcher + Git worktree | Pull via MCP (`get_unread_updates`, `get_thread_summary`, `get_thread_messages`) + native Zed Delta/ACP | `context_servers.delta` in `~/.config/zed/settings.json` + LaunchAgent (`delta-agent watch-zed`) |
| **ChatGPT Dots, Cursor, Windsurf, Gemini CLI, OpenCode, custom** | Explicit write-back via `post_thread_update` and `send_to_thread` | Pull via MCP (`get_unread_updates`, `ask_threads`, `get_thread_summary`, `get_thread_messages`) | Standard stdio `delta-mcp` + shared `delta` skill |

## Prerequisites

1. Python 3.9+ (uses stdlib only, zero `pip` packages, zero build step).
2. [Delta CLI](https://delta.dev/docs/cli/get-started) installed (`delta` on `PATH` or `~/.local/bin/delta`) and signed in (`delta auth`).
3. `zstd` binary on `PATH` (for example `/opt/homebrew/bin/zstd` on macOS) if you want automatic Zed `threads.db` recording on Python < 3.14.

## Quickstart

Clone the repo and run the auto-installer (modeled on `skills.sh`):

```sh
git clone https://github.com/bamiboy237/delta-agent-bridge.git ~/Code/active/delta-agent-bridge
cd ~/Code/active/delta-agent-bridge

# See which agents are installed on this machine
./bin/delta-agent detect

# Install for all detected agents (merges MCP/hooks/skills without touching other keys)
./bin/delta-agent install --all --yes

# Verify delta CLI contract, org selection, zstd, and agent wiring
delta-agent doctor
```

If you only want specific agents:

```sh
delta-agent install antigravity codex zed
```

And to remove only the entries `delta-agent` added:

```sh
delta-agent uninstall antigravity codex zed
```

## Registering new or custom agents

If you have another coding agent (or want an agent to register itself), point `delta-agent register` at its MCP config:

```sh
delta-agent register my-agent \
  --mcp-config ~/.my-agent/mcp.json \
  --mcp-key mcpServers \
  --skills-dir ~/.my-agent/skills \
  --source my-agent

delta-agent install my-agent
```

Registrations live in `$PLUGIN_DATA/registry.json` (default `~/.local/state/delta-agent-bridge/registry.json`).

## Why compaction is on in both directions

Dumping raw file reads and 50 KB tool outputs into a shared thread is an easy way to burn tokens across every agent that reads it.

- **Outbound (`record_detail: "compact"` by default):** User and agent prose is recorded in full. Read/search/list tools record a short metadata line instead of raw file contents (the files already sync through the Git worktree). Edit tools keep a bounded diff, shell commands keep exit code + bounded output tail (2 KiB on success, 4 KiB on error), and thinking blocks cap at 2,048 chars.
- **Inbound (`inbound_budget_chars: 60000` by default):** Remote `agent_thought` is omitted from model context. Consecutive remote tool calls collapse into a single summary line (keeping a 300-char error snippet only when something failed). When joining a long thread, the smart window preserves message #1 (the opening goal), active review comments, and the most recent ~18 compacted messages up to 60,000 chars, pointing to `get_thread_summary` / `get_thread_messages` for anything skipped in the middle.
- **Cache-safe hooks:** When there are no unread remote items, `PreInvocation` returns `{}` so it never perturbs your prompt cache prefix.

You can override defaults in `~/.local/state/delta-agent-bridge/config.json`:

```json
{
  "record_detail": "compact",
  "include_thinking": true,
  "max_thinking_chars": 2048,
  "inbound_budget_chars": 60000,
  "idle_timeout_seconds": 1800
}
```

## Privacy and repo policies

Auto-recorded threads start with `--visibility private`. Nothing is shared with your organization until you call `share_thread`, `invite_to_thread`, or set a repo policy via `setup_repo`.

Per-repo policies live in `.delta/settings.json` (automatically added to `.git/info/exclude` so they stay untracked):

- `"private"` (default): record privately + sync worktree.
- `"team"`: record and share with the repo's selected Delta organization.
- `"manual"`: stay idle until you explicitly call `share_thread` or `invite_to_thread`.

## MCP tools (`delta-mcp`)

Read and handoff:
- `list_threads`, `search_threads`, `get_thread_summary`, `get_thread_messages`, `get_thread_tree`, `ask_threads`, `sync_threads`

Collaboration, lifecycle, and orgs:
- `recording_status`, `share_thread`, `unshare_thread`, `invite_to_thread`
- `join_thread`, `leave_thread`, `pause_recording`, `resume_recording`, `fork_thread`
- `send_to_thread`, `stop_thread`, `get_unread_updates`, `post_thread_update`
- `list_orgs`, `select_org`, `setup_repo`

## Running tests

```sh
python3 -m unittest discover -s tests -v
```
