"""OpenAI Codex CLI lifecycle hook handler."""

from __future__ import annotations

import os
import time
from typing import Any, Dict, List, Optional

from adapters.base import make_user_message
from delta_bridge.bridge import ensure_bridge_running, flush_outbox_once, stop_bridge
from delta_bridge.cli import DeltaError, check_contract, resolve_git_root
from delta_bridge.config import load_global_config, resolve_organization, resolve_sync_mode
from delta_bridge.outbox import enqueue_turn_start, enqueue_update, has_pending_files
from delta_bridge.participants import register_participant
from delta_bridge.state import (
    SessionState,
    drain_inbox,
    get_or_create_session,
    is_pid_alive,
    load_cursor,
    load_session,
    save_cursor,
    session_key_for,
    update_session,
    wake_bridge,
)
from delta_bridge.supervisor import is_supervisor_alive

from .translator import normalize_codex_user_message, translate_codex_delta

SOURCE = "codex"
PRODUCER_NAME = "Codex CLI"
_REMOTE_MARKER = "<!-- delta-remote-item -->"


def _flush_codex_transcript(state: SessionState, global_cfg: Dict[str, Any]) -> None:
    if not state.transcript_path or state.mode in ("paused", "disabled"):
        return
    if state.sync_mode == "manual" and not state.thread_id:
        return
    cursor = load_cursor(state.session_key)
    updates, new_cursor, title = translate_codex_delta(
        state.transcript_path,
        cursor,
        global_cfg=global_cfg,
        repo_root=state.repo_root,
        title_already_sent=state.title_sent,
    )
    if not updates:
        if state.thread_id and new_cursor.get("current_model"):
            register_participant(
                state.thread_id,
                source=SOURCE,
                producer_name=state.producer_name or PRODUCER_NAME,
                external_id=state.external_id,
                session_key=state.session_key,
                cwd=state.cwd,
                model=str(new_cursor["current_model"]),
            )
        if new_cursor != cursor:
            save_cursor(state.session_key, new_cursor)
        return

    current_turn = state.active_turn_seq
    for upd in updates:
        kind = upd.get("sessionUpdate")
        if kind == "user_message" and current_turn is None:
            enqueue_update(state.session_key, upd, turn_sequence=None)
            current_turn = enqueue_turn_start(state.session_key)
        elif kind == "session_info_update":
            enqueue_update(state.session_key, upd, turn_sequence=None)
            update_session(state.session_key, lambda s: setattr(s, "title_sent", True))
        else:
            if current_turn is None:
                current_turn = enqueue_turn_start(state.session_key)
            enqueue_update(state.session_key, upd, turn_sequence=current_turn)

    if title and not state.title_sent:
        update_session(state.session_key, lambda s: setattr(s, "title_sent", True))
    if state.thread_id and new_cursor.get("current_model"):
        register_participant(
            state.thread_id,
            source=SOURCE,
            producer_name=state.producer_name or PRODUCER_NAME,
            external_id=state.external_id,
            session_key=state.session_key,
            cwd=state.cwd,
            model=str(new_cursor["current_model"]),
        )
    save_cursor(state.session_key, new_cursor)


def _clear_stale_turn(session_key: str, stale_seq: Optional[int]) -> Optional[SessionState]:
    if stale_seq is None:
        return load_session(session_key)

    def _clear(s: SessionState) -> None:
        if s.active_turn_seq == stale_seq:
            s.active_turn_seq = None
        if stale_seq in s.superseded_turns:
            s.superseded_turns = [t for t in s.superseded_turns if t != stale_seq]
        if stale_seq in s.fenced_turns:
            s.fenced_turns = [t for t in s.fenced_turns if t != stale_seq]

    return update_session(session_key, _clear)


def _has_stale_turn(state: SessionState) -> bool:
    seq = state.active_turn_seq
    return seq is not None and (seq in state.superseded_turns or seq in state.fenced_turns)


def _emit_idempotent_idle(state: SessionState) -> None:
    if state.active_turn_seq is None:
        return
    turn_seq = state.active_turn_seq
    if turn_seq in state.idle_emitted_turns:
        update_session(state.session_key, lambda s: setattr(s, "active_turn_seq", None))
        return
    enqueue_update(
        state.session_key,
        {"sessionUpdate": "state_update", "state": "idle"},
        turn_sequence=turn_seq,
    )
    def _done(s: SessionState) -> None:
        if turn_seq not in s.idle_emitted_turns:
            s.idle_emitted_turns.append(turn_seq)
        s.active_turn_seq = None
    update_session(state.session_key, _done)


def handle_hook(payload: Dict[str, Any]) -> Dict[str, Any]:
    """Handle Codex CLI lifecycle hook payloads."""
    if os.environ.get("DELTA_DISABLED") == "1":
        return {}
    global_cfg = load_global_config()
    if global_cfg.get("auto_record") is False:
        return {}

    event = str(payload.get("hook_event_name") or payload.get("hookEventName") or payload.get("event") or "")
    session_id = str(
        payload.get("session_id")
        or payload.get("sessionId")
        or os.environ.get("CODEX_SESSION_ID")
        or ""
    ).strip()
    if not session_id:
        return {}

    key = session_key_for(SOURCE, session_id)
    if event == "PreToolUse":
        state = load_session(key)
        if state and state.mode != "disabled" and _has_stale_turn(state):
            _clear_stale_turn(key, state.active_turn_seq)
        return {}

    cwd = payload.get("cwd") if isinstance(payload.get("cwd"), str) else None
    transcript_path = (
        payload.get("transcript_path")
        if isinstance(payload.get("transcript_path"), str)
        else payload.get("transcriptPath")
        if isinstance(payload.get("transcriptPath"), str)
        else None
    )
    repo_root = resolve_git_root(cwd)
    sync_mode = resolve_sync_mode(repo_root, global_cfg)
    if event == "SessionStart":
        try:
            check_contract(cwd=cwd)
        except DeltaError:
            return {}
        org_id = resolve_organization(repo_root, global_cfg, cwd=cwd)
        state = get_or_create_session(
            source=SOURCE,
            producer_name=PRODUCER_NAME,
            external_id=session_id,
            cwd=cwd,
            repo_root=repo_root,
            transcript_path=transcript_path,
            org_id=org_id,
            sync_mode=sync_mode,
        )
        if state.sync_mode != "manual" or state.thread_id:
            ensure_bridge_running(key)
        return {
            "hookSpecificOutput": {
                "hookEventName": "SessionStart",
                "additionalContext": f"Delta bridge active (session_id: {session_id}).",
            }
        }

    state = load_session(key)
    if state is None:
        org_id = resolve_organization(repo_root, global_cfg, cwd=cwd)
        state = get_or_create_session(
            source=SOURCE,
            producer_name=PRODUCER_NAME,
            external_id=session_id,
            cwd=cwd,
            repo_root=repo_root,
            transcript_path=transcript_path,
            org_id=org_id,
            sync_mode=sync_mode,
        )
    else:
        def _touch(s: SessionState) -> None:
            s.last_activity_ts = time.time()
            if event in ("UserPromptSubmit", "PreModelRequest"):
                s.ended = False
            if cwd:
                s.cwd = cwd
            if transcript_path:
                s.transcript_path = transcript_path
        state = update_session(key, _touch) or state

    if state.mode == "disabled":
        return {}

    if event == "SessionEnd":
        _flush_codex_transcript(state, global_cfg)
        latest = load_session(key) or state
        _emit_idempotent_idle(latest)
        update_session(key, lambda s: setattr(s, "ended", True))
        wake_bridge(key)
        if is_supervisor_alive():
            if has_pending_files(key):
                ensure_bridge_running(key)
            return {}
        stop_bridge(key, wait_seconds=5.0)
        after_stop = load_session(key) or latest
        if (
            after_stop.thread_id
            and after_stop.mode not in ("paused", "disabled")
            and not is_pid_alive(after_stop.bridge_pid)
            and has_pending_files(key)
        ):
            flush_outbox_once(key, max_batches=3)
        return {}

    if state.mode != "paused" and (state.sync_mode != "manual" or state.thread_id):
        ensure_bridge_running(key)

    if _has_stale_turn(state):
        state = _clear_stale_turn(key, state.active_turn_seq) or state

    if event in ("UserPromptSubmit", "PreModelRequest"):
        inbox_entries = drain_inbox(key)
        notes: List[str] = []
        for entry in inbox_entries:
            txt = str(entry.get("model") or "").strip()
            if txt:
                notes.append(f"{_REMOTE_MARKER}\n{txt}")

        prompt_text = payload.get("prompt")
        if (
            event == "UserPromptSubmit"
            and not state.transcript_path
            and isinstance(prompt_text, str)
            and prompt_text.strip()
            and _REMOTE_MARKER not in prompt_text
        ):
            prompt_text = normalize_codex_user_message(prompt_text.strip())
            if not state.title_sent:
                enqueue_update(
                    key,
                    {"sessionUpdate": "session_info_update", "title": " ".join(prompt_text.splitlines()[:1])[:80]},
                    turn_sequence=None,
                )
                update_session(key, lambda s: setattr(s, "title_sent", True))
            if state.active_turn_seq is None:
                enqueue_update(
                    key,
                    make_user_message(f"codex:prompt:{int(time.time() * 1000)}", prompt_text),
                    turn_sequence=None,
                )
                enqueue_turn_start(key)

        _flush_codex_transcript(load_session(key) or state, global_cfg)
        wake_bridge(key)
        if notes:
            return {
                "hookSpecificOutput": {
                    "hookEventName": event,
                    "additionalContext": "\n\n".join(notes),
                }
            }
        return {}

    if event == "PostToolUse":
        _flush_codex_transcript(state, global_cfg)
        wake_bridge(key)
        return {}

    if event == "Stop":
        _flush_codex_transcript(state, global_cfg)
        latest = load_session(key) or state
        _emit_idempotent_idle(latest)
        wake_bridge(key)
        if (
            latest.thread_id
            and latest.mode not in ("paused", "disabled")
            and not is_supervisor_alive()
            and not is_pid_alive(latest.bridge_pid)
            and has_pending_files(key)
        ):
            flush_outbox_once(key, max_batches=3)
        return {}

    return {}
