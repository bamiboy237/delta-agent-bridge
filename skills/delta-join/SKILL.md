---
name: delta-join
description: >-
  Join an existing Delta thread by URL, thread ID, or search (/delta-join),
  mount its shared files, and bring the current agent session into that thread
  without uploading prior private turns.
---

# Join a Delta Thread (`/delta-join`)

Use this workflow when attaching an agent chat (Antigravity, Codex CLI, Zed,
Claude Code, or ChatGPT Dots) to an existing Delta thread.

## Steps

1. **Resolve the target thread:**
   - If the user passed a `delta.dev/join/...` URL or `thread_...` ID, call
     `join_thread` immediately with `thread` and `cwd`.
   - If the user passed search terms or omitted the thread, call
     `search_threads` (or `list_threads` with `limit: 8`), show concise options
     (title, source, updated time, thread ID), and confirm which thread to join.
2. **Pull concise context:**
   - Call `get_thread_summary` on the joined thread.
   - If recent turn details are missing, call `get_thread_messages` with
     `tail: 10`.
3. **Work in the mounted directory:**
   - Read `mounted_directory` returned by `join_thread` and operate inside that
     directory when working on the joined thread's files.
   - Prior local turns before `join_thread` stay private and are skipped
     automatically.
4. **Hookless MCP clients (Zed / ChatGPT Dots):**
   - Call `get_unread_updates` to read new messages and `post_thread_update` to
     post updates back into the thread.
   - Call `leave_thread` when disconnecting from the joined thread.
