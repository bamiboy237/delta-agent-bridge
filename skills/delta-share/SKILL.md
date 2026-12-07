---
name: delta-share
description: >-
  Start recording the current agent session into Delta and share it with your
  organization or specific email addresses (/delta-share).
---

# Record & Share Current Session (`/delta-share`)

Use this workflow when the current session is in opt-in `manual` mode (or already
recording privately) and the user wants to publish or share it on Delta.

## Steps

1. **Inspect current state:** Call `recording_status` with `cwd`.
2. **Invite by email or share with organization:**
   - If email addresses were provided, call `invite_to_thread` with `emails`
     and `cwd`. If the session is not yet linked to a thread, `invite_to_thread`
     starts recording first (with local backlog flushed from cursor) and then
     sends the invites.
   - Otherwise, call `share_thread` with `cwd`. If the session was waiting in
     `manual` mode, `share_thread` activates recording and publishes the thread
     to the active organization, returning the `share_link`.
   - If the user only wanted a private backup instead of team visibility, call
     `start_recording` with `visibility: "private"` and `cwd`.
3. **Optional per-repo auto-sync:**
   - If the user asks to auto-record every session in this repository without
     running `/delta-share` each time, call `setup_repo` with
     `sync_mode: "private"` or `"team"` and `cwd`.
4. **Report result:** Share the returned `thread_id` and `share_link` cleanly.
