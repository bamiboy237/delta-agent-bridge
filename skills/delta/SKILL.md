---
name: delta
description: >-
  Interactive Delta thread menu, lookup, handoff, and cross-agent bridge
  (/delta). Use when the user invokes /delta, shares a delta.dev/join/... URL
  or thread ID, or wants to join, start, share, pause, inspect, or message
  Delta threads across Antigravity, Codex CLI, Zed, Claude Code, and Dots.
---

# Delta Action Menu & Thread Bridge

Use the `delta` MCP server tools instead of shell commands so context stays
lean and session identity (`Codex CLI`, `Zed Agent`, `Antigravity`, etc.) is
preserved cleanly.

## 1. Interactive `/delta` Menu

Because global recording defaults to `manual` (no thread is created on startup
until you activate it or set `.delta/settings.json`), running `/delta` lets you
choose what to do for the current chat:

1. Call `recording_status` with `cwd`.
2. If the user already included an intent or thread URL/ID (for example
   `/delta https://delta.dev/join/...` or `/delta share`), run that action
   directly.
3. Otherwise summarize the current status and offer these choices:
   - **Join a Delta thread (`/delta-join`)**: list recent threads (`list_threads`)
     and call `join_thread` so this session attaches to an existing conversation
     and mounts its worktree.
   - **Start private recording**: call `start_recording` (`visibility: "private"`)
     to back up this chat and its backlogged local turns privately to Delta.
   - **Start and share (`/delta-share`)**: call `share_thread` (org access) or
     `invite_to_thread` (email access); `manual` sessions activate automatically.
   - **Message another thread**: call `send_to_thread` with `target_thread` and
     `message`.
   - **Configure this repo**: call `setup_repo` with `sync_mode` (`manual`,
     `private`, or `team`).
   - **Pause / resume / leave**: call `pause_recording`, `resume_recording`, or
     `leave_thread`.

## 2. Quick Lookup

1. Call `list_threads` for recent sessions, or `search_threads` with Delta
   qualifiers (`repo:`, `after:`, `title:`, `body:`, or `wrote:PATH#L1-L2`). Top
   hits automatically include `matched_messages` with exact `message_number`.
2. Call `get_thread_summary` or low-token `get_thread_prose` (strips tool-call
   noise) before calling `get_thread_messages`, or call `ask_threads` to answer
   a question across up to 5 threads.
3. Keep `get_thread_messages` ranges small (`tail: 10` or `first`/`last` within
   20 messages) when raw tool calls are needed.

## 3. Work Handoff & Hookless Clients

1. Call `sync_threads`, then `get_thread_summary`, then `get_thread_messages`
   with `tail: 10`, and `get_thread_tree` if child threads are mentioned.
2. Reconcile `git status`, active branch, and recent commits before editing.
3. For hookless MCP panels (Zed, ChatGPT Dots), call `get_unread_updates` to
   pull remote messages and `post_thread_update` to write progress back.

## 4. Participant Registry & Agent Pings

- Call `list_thread_participants` to see every agent in the thread (`@antigravity`, `@codex`, `@zed`, `@delta`, etc.) and any silent model switches (for example `Neon` -> `Hydrogen`).
- Call `ping_agent` to mention another agent with `@handle` and trigger its headless wake runner in `read_only` mode (or queue in inbox if inbox-only like Zed).
- Call `configure_auto_wake` to toggle `auto_wake` (`false` default), switch `wake_mode` (`read_only` vs `worktree_edit`), or adjust `max_hops` (default `5`).
