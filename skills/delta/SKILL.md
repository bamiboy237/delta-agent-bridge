---
name: delta
description: >-
  Read, search, record, share, join, and hand off Delta agent threads using
  the Delta MCP tools. Use when the user shares a delta.dev/join/... URL or
  thread ID, asks to transfer or continue work from another agent (Antigravity,
  Claude Code, Codex, Zed, ChatGPT Dots), wants to share or invite people to
  this session, or wants to message another Delta thread.
---

# Delta Thread Bridge & Handoff

Use the `delta` MCP server tools instead of shell commands so context stays
lean and session state stays consistent.

## 1. Quick Lookup

1. **Find the thread** if no URL or ID was given:
   - Call `list_threads` for recent sessions, or `search_threads` with Delta
     qualifiers (`repo:`, `after:`, `title:`, or `local: true` with `cwd` for
     `body:` and `wrote:PATH#L1-L2`).
2. **Answer without flooding context:**
   - Call `get_thread_summary` for title, summary, keywords, intents, and the
     opening preview.
   - Or call `ask_threads` to answer a specific question across up to 5 threads.
   - Call `get_thread_messages` only on targeted ranges (`tail: 10` or
     `first`/`last` within 20 messages) when exact quotes or outputs are needed.

## 2. Work Handoff (Continuing Another Agent's Thread)

1. **Sync if recently active:** Call `sync_threads` with the URL or thread ID.
2. **Read summary first:** Call `get_thread_summary` before reading messages.
3. **Read the tail:** Call `get_thread_messages` with `tail: 10` (and `first: 1,
   last: 2` if the opening goal was truncated).
4. **Check subagents:** Call `get_thread_tree` if child threads are mentioned.
5. **Reconcile on disk:** Verify actual `git status`, active branch, and recent
   commits before editing files.

## 3. Sharing & Two-Way Collaboration

- **Inspect current recording:** Call `recording_status` (pass your
  `session_id` from the session startup message if known, or `cwd`).
- **Share with team or invite people:** Call `share_thread` (org visibility) or
  `invite_to_thread` (specific emails). Call `unshare_thread` to make private
  again while keeping invited users.
- **Join a live thread:** Call `join_thread` with the URL or ID. It mounts the
  thread's shared worktrees and returns `mounted_directory`; operate inside
  that directory for the joined thread's files. Call `leave_thread` when done.
- **Configure repo sync policy:** Call `setup_repo` with `sync_mode` (`private`,
  `team`, or `manual`) to save `.delta/settings.json` (kept out of Git via
  `.git/info/exclude`).
- **Pause/resume/fork:** Use `pause_recording`, `resume_recording`, `fork_thread`,
  `list_orgs`, or `select_org`.

## 4. Cross-Agent Messaging & Hookless Clients (Zed / ChatGPT Dots / Cursor)

- **Post/type a message in a Delta thread:** Call `post_thread_update` with
  `thread` and `message` to write a message directly into that thread's
  transcript (works in every host, including Codex, Zed, and ChatGPT Dots),
  or call `send_to_thread` to send a message and trigger the recipient
  thread's agent.
- **Message another agent's thread:** Call `send_to_thread` with
  `target_thread` and `message` (uses the current thread as `--from` when active).
- **Pull unread updates manually:** Call `get_unread_updates` if your host does
  not inject inbox updates automatically.
- **Write progress back without hooks:** If you are running inside ChatGPT Dots,
  Zed's MCP panel, or another hookless MCP host, call `post_thread_update` with
  a concise summary of what you changed and verified so the next agent sees it.

## Context Hygiene Rules

- Always call `get_thread_summary` before `get_thread_messages`.
- Keep `get_thread_messages` slices small (5-15 messages; max 20).
- Pass `cwd` on local queries and session-scoped calls when `session_id` is omitted.
