# delta-agent-bridge

Hey, I love using Antigravity and I built this plugin for Delta. I thought it would be cool to also have the plugin be able to connect all my agents. I think this would probably help solve the problem for transferring context amongst agents. Feel free to drop a pull request and let me know how we could improve it.

## Install

Supports macOS and Linux (`launchd` / `systemd --user` supervisor daemon). Requires Python 3.9+, `git`, [Delta CLI](https://delta.dev/docs/cli/get-started) (`delta auth`), and `zstd` (for Zed on Python < 3.14).

```sh
curl -fsSL https://raw.githubusercontent.com/bamiboy237/delta-agent-bridge/main/install.sh | sh
```

In a terminal, Delta detects your agents, shows which are already connected, and lets you choose which to configure. Review the changes before applying them. The summary reports agent configuration and supervisor status separately. Reopen the selected agents afterward, then use `/delta` when you're ready to record or join a thread.

Non-interactive:

```sh
# Selected agents
curl -fsSL https://raw.githubusercontent.com/bamiboy237/delta-agent-bridge/main/install.sh | sh -s -- antigravity codex zed

# All detected agents
curl -fsSL https://raw.githubusercontent.com/bamiboy237/delta-agent-bridge/main/install.sh | sh -s -- --all --yes
```

Use `delta-agent install --dry-run` to preview changes or add `--json` for machine-readable output. Use `--no-service` when you want to manage the supervisor yourself with `delta-agent serve`. If service startup fails, run `delta-agent doctor` to check what's configured and what's running.

## Agents

| Agent | How it connects | Config path |
|---|---|---|
| **Antigravity** | Hooks, worktree sync, edit capture, MCP (`delta`) | `~/.gemini/config/plugins/delta` |
| **Codex CLI** | Hooks, rollout sync, MCP (`delta`), skills | `~/.codex/config.toml`, `~/.codex/hooks.json` |
| **Zed** | Read-only `threads.db` watcher + LaunchAgent + MCP (`delta`) | `~/.config/zed/settings.json` |
| **Claude Code, Cursor, Windsurf, Gemini CLI, OpenCode, ChatGPT Dots** | Stdio MCP (`delta-mcp`) + skills | Agent MCP config + skills directory |

## Slash Commands

Recording defaults to `manual` (no thread created on startup until you opt in or set `.delta/settings.json`):

- `/delta`: Show session status and pick an action (join, record privately, share, ping, or set repo sync policy).
- `/delta-join [url-or-query]`: Join an existing Delta thread, mount its worktree, and pull recent context without uploading prior private messages.
- `/delta-share [emails]`: Start recording the current session and share with your organization or specific emails.

## MCP Tools

### Read & Search

| Tool | What it does |
|---|---|
| `list_threads` | Lists recent Delta threads and cached metadata. |
| `search_threads` | Searches org or local threads (`body:`, `wrote:PATH#L1-L2`, `repo:`, `after:`), returning snippets and `message_number`. |
| `get_thread_summary` | Returns title, summary, keywords, numbered message index, and bounded transcript preview. |
| `get_thread_prose` | Returns clean conversation prose or review comments (`--format prose` / `comments`) without tool-call dumps. |
| `get_thread_messages` | Fetches up to 20 raw messages (including tool calls) by `tail` or `first`/`last`. |
| `get_thread_tree` | Lists parent and child subagent threads around a thread. |
| `ask_threads` | Asks Delta to answer a question across specific threads or a search query. |
| `sync_threads` | Pulls latest remote messages into local storage before reading. |

### Record & Share

| Tool | What it does |
|---|---|
| `recording_status` | Shows active session mode, thread ID, outbox count, mounted worktree, and upload status. |
| `start_recording` | Starts recording a `manual` session privately or with org visibility. |
| `share_thread` | Publishes the thread to your organization (activates `manual` sessions automatically). |
| `unshare_thread` | Reverts org sharing while keeping explicitly invited users. |
| `invite_to_thread` | Invites collaborators by email (activates `manual` sessions automatically). |
| `join_thread` | Attaches this session to an existing thread, advances the cursor past private history, and mounts its worktree. |
| `leave_thread` | Stops watching/mounting the joined thread and pauses sync. |
| `pause_recording` | Flushes pending outbox updates and pauses background sync. |
| `resume_recording` | Resumes background sync for a paused session. |
| `fork_thread` | Forks a thread and its worktree (or creates a child subthread). |
| `stop_thread` | Ends the active turn on a Delta thread. |

### Cross-Agent & Wake

| Tool | What it does |
|---|---|
| `list_thread_participants` | Lists registered `@handle` identities, current/previous models, and wake status for a thread. |
| `register_participant` | Registers or updates an agent handle, aliases, or model on a thread without changing its identity. |
| `ping_agent` | Mentions `@handle` in the thread and wakes headless harnesses (`agy`, `codex`, `claude`, `delta`) or queues inbox items (Zed). |
| `configure_auto_wake` | Sets per-thread `auto_wake` (`false` default), `wake_mode` (`read_only` default or `worktree_edit`), and `max_hops` (`5` default). |
| `get_unread_updates` | Reads compacted remote updates queued in the session inbox (used by MCP-only/hookless hosts). |
| `post_thread_update` | Appends an agent or user message directly to a Delta thread. |
| `send_to_thread` | Sends a cross-thread message from the current thread to another thread. |

### Orgs & Repo

| Tool | What it does |
|---|---|
| `list_orgs` | Lists available Delta organizations and shows the active one. |
| `select_org` | Switches the active Delta organization (and optionally saves it to `.delta/settings.json`). |
| `setup_repo` | Writes per-repo sync policy (`private`, `team`, or `manual`) in `.delta/settings.json` (git-excluded). |

## CLI

```sh
delta-agent detect              # Scan for installed agents
delta-agent install             # Interactive agent picker
delta-agent register <name> --mcp-config <path>
delta-agent doctor              # Check Delta CLI, contract, org, zstd, supervisor, and agents
delta-agent serve               # Run persistent delta-bridge supervisor daemon
delta-agent update              # Fast-forward update from GitHub
delta-agent uninstall <agents>  # Remove delta-agent-bridge entries only
```

## Tests

```sh
python3 -m unittest discover -s tests -v
```
