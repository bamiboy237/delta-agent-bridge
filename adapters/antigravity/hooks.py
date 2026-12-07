"""Antigravity lifecycle hook handler (`SessionStart`, `PreInvocation`, `PreToolUse`, `PostToolUse`, `PostInvocation`, `Stop`)."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

from delta_bridge.bridge import ensure_bridge_running
from delta_bridge.cli import DeltaError, check_contract, find_delta_bin, resolve_git_root
from delta_bridge.config import load_global_config, resolve_organization, resolve_sync_mode
from delta_bridge.outbox import enqueue_turn_start, enqueue_update
from delta_bridge.participants import register_participant
from delta_bridge.state import (
    SessionState,
    drain_inbox,
    get_or_create_session,
    load_cursor,
    load_session,
    save_cursor,
    session_key_for,
    update_session,
    wake_bridge,
)
from delta_bridge.subagents import record_spawned_subagent, resolve_child_for_startup

from .translator import translate_transcript_delta

SOURCE = "antigravity"
PRODUCER_NAME = "Antigravity"
_REMOTE_MARKER = "<!-- delta-remote-item -->"
_EDIT_TOOLS = {"edit_file", "write_file", "replace_file_content", "multi_replace_file_content"}


def _flush_transcript(state: SessionState, global_cfg: Dict[str, Any]) -> None:
    if not state.transcript_path or state.mode in ("paused", "disabled"):
        return
    if state.sync_mode == "manual" and not state.thread_id:
        return
    cursor = load_cursor(state.session_key)
    updates, new_cursor, title = translate_transcript_delta(
        state.transcript_path,
        cursor,
        global_cfg=global_cfg,
        repo_root=state.repo_root,
        title_already_sent=state.title_sent,
    )
    if not updates:
        if new_cursor != cursor:
            save_cursor(state.session_key, new_cursor)
        return

    # Split out user_message/session_info_update vs turn-scoped updates cleanly.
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


def _spawn_capture_async(
    subcmd: str,
    *,
    state: SessionState,
    tool_call_id: str,
    ts_ms: int,
) -> None:
    if not state.thread_id or not tool_call_id:
        return
    try:
        delta_bin = find_delta_bin()
    except DeltaError:
        return
    flag = "--started-at" if subcmd == "start" else "--ended-at"
    args = [
        delta_bin,
        "--json",
        "thread",
        "capture",
        subcmd,
        state.thread_id,
        "--source",
        state.source,
        "--external-id",
        state.external_id,
        "--tool-call-id",
        tool_call_id,
        flag,
        str(ts_ms),
    ]
    try:
        subprocess.Popen(
            args,
            cwd=state.cwd if state.cwd and os.path.isdir(state.cwd) else None,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
    except OSError:
        pass


def handle_hook(payload: Dict[str, Any]) -> Dict[str, Any]:
    """Execute one Antigravity lifecycle hook, failing open on errors."""
    if os.environ.get("DELTA_DISABLED") == "1":
        return {}
    global_cfg = load_global_config()
    if global_cfg.get("auto_record") is False:
        return {}

    event = str(payload.get("hookEventName") or "")
    conv_id = str(payload.get("conversationId") or "").strip()
    if not conv_id:
        return {}

    cwd = payload.get("cwd") if isinstance(payload.get("cwd"), str) else None
    if not cwd and isinstance(payload.get("workspacePaths"), list) and payload["workspacePaths"]:
        cwd = str(payload["workspacePaths"][0])
    transcript_path = payload.get("transcriptPath") if isinstance(payload.get("transcriptPath"), str) else None
    repo_root = resolve_git_root(cwd)
    sync_mode = resolve_sync_mode(repo_root, global_cfg)
    key = session_key_for(SOURCE, conv_id)

    if event == "SessionStart":
        try:
            check_contract(cwd=cwd)
        except DeltaError:
            return {}
        org_id = resolve_organization(repo_root, global_cfg, cwd=cwd)
        state = get_or_create_session(
            source=SOURCE,
            producer_name=PRODUCER_NAME,
            external_id=conv_id,
            cwd=cwd,
            repo_root=repo_root,
            transcript_path=transcript_path,
            org_id=org_id,
            sync_mode=sync_mode,
        )
        child_info = resolve_child_for_startup(conv_id, wait_ms=250)
        if child_info and child_info.get("child_reference"):
            update_session(
                key,
                lambda s: setattr(s, "thread_id", str(child_info["child_reference"])),
            )
            state = load_session(key) or state
        if state.sync_mode != "manual" or state.thread_id:
            ensure_bridge_running(key)
        return {
            "injectSteps": [
                {
                    "systemMessage": {
                        "systemMessage": f"Delta bridge active (session_id: {conv_id}).",
                        "metadata": {"user_markdown": ""},
                    }
                }
            ]
        }

    state = load_session(key)
    if state is None:
        org_id = resolve_organization(repo_root, global_cfg, cwd=cwd)
        state = get_or_create_session(
            source=SOURCE,
            producer_name=PRODUCER_NAME,
            external_id=conv_id,
            cwd=cwd,
            repo_root=repo_root,
            transcript_path=transcript_path,
            org_id=org_id,
            sync_mode=sync_mode,
        )
    else:
        def _touch(s: SessionState) -> None:
            s.last_activity_ts = time.time()
            if cwd:
                s.cwd = cwd
            if transcript_path:
                s.transcript_path = transcript_path
        state = update_session(key, _touch) or state

    if state.mode == "disabled":
        return {}

    if state.mode != "paused" and (state.sync_mode != "manual" or state.thread_id):
        ensure_bridge_running(key)
    model_name = payload.get("model") or os.environ.get("ANTIGRAVITY_MODEL")
    if state.thread_id and isinstance(model_name, str) and model_name.strip():
        register_participant(
            state.thread_id,
            source=SOURCE,
            producer_name=state.producer_name or PRODUCER_NAME,
            external_id=state.external_id,
            session_key=state.session_key,
            cwd=state.cwd,
            model=model_name.strip(),
        )

    is_turn_taken_over = (
        state.active_turn_seq is not None
        and (
            state.active_turn_seq in state.superseded_turns
            or state.active_turn_seq in state.fenced_turns
        )
    )
    if is_turn_taken_over:
        state = _clear_stale_turn(key, state.active_turn_seq) or state

    if event == "PreInvocation":
        # Drain inbox ONLY if non-empty to keep prompt caching intact on normal turns.
        inbox_entries = drain_inbox(key)
        inject_steps: List[Dict[str, Any]] = []
        for entry in inbox_entries:
            model_text = str(entry.get("model") or "").strip()
            user_md = str(entry.get("user_markdown") or "").strip()
            if not model_text and not user_md:
                continue
            sys_body = f"{_REMOTE_MARKER}\n{model_text}" if model_text else ""
            meta = {"user_markdown": user_md} if user_md else {}
            inject_steps.append(
                {
                    "systemMessage": {
                        "systemMessage": sys_body,
                        "metadata": meta,
                    }
                }
            )

        _flush_transcript(state, global_cfg)
        wake_bridge(key)
        if inject_steps:
            return {"injectSteps": inject_steps}
        return {}

    if event == "PreToolUse":
        if global_cfg.get("enable_edit_capture", True):
            tc = payload.get("toolCall") if isinstance(payload.get("toolCall"), dict) else {}
            tc_name = str(tc.get("name") or "")
            tc_id = str(tc.get("id") or "")
            if tc_name in _EDIT_TOOLS and tc_id:
                _spawn_capture_async("start", state=state, tool_call_id=tc_id, ts_ms=int(time.time() * 1000))
        return {"decision": "ask"}

    if event == "PostToolUse":
        tc = payload.get("toolCall") if isinstance(payload.get("toolCall"), dict) else {}
        tc_name = str(tc.get("name") or "")
        tc_id = str(tc.get("id") or "")
        if global_cfg.get("enable_edit_capture", True) and tc_name in _EDIT_TOOLS and tc_id:
            _spawn_capture_async("stop", state=state, tool_call_id=tc_id, ts_ms=int(time.time() * 1000))

        # Check for async subagent invocation.
        if tc_name == "invoke_subagent":
            tc_args = tc.get("args") if isinstance(tc.get("args"), dict) else {}
            sub_id = _extract_subagent_id_from_transcript(state.transcript_path)
            if sub_id:
                record_spawned_subagent(
                    subagent_id=sub_id,
                    parent_session=state,
                    role=str(tc_args.get("Role") or "Subagent"),
                    prompt=str(tc_args.get("Prompt") or ""),
                )

        _flush_transcript(state, global_cfg)
        wake_bridge(key)
        return {}

    if event == "PostInvocation":
        if is_turn_taken_over:
            _emit_idempotent_idle(state)
            wake_bridge(key)
            return {
                "injectSteps": [
                    {
                        "errorMessage": {
                            "userMessage": "Delta turn stopped: another collaborator took over this thread."
                        }
                    }
                ],
                "terminationBehavior": "terminate",
            }
        _flush_transcript(state, global_cfg)
        wake_bridge(key)
        return {}

    if event == "Stop":
        _flush_transcript(state, global_cfg)
        latest = load_session(key) or state
        _emit_idempotent_idle(latest)
        wake_bridge(key)
        return {}

    return {}


def _extract_subagent_id_from_transcript(transcript_path: Optional[str]) -> Optional[str]:
    """Read the tail of transcript.jsonl to find the latest `invoke_subagent` conversationId."""
    if not transcript_path:
        return None
    path = Path(transcript_path)
    if not path.is_file():
        return None
    try:
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()[-8:]
    except OSError:
        return None
    for raw in reversed(lines):
        if "conversationId" not in raw:
            continue
        try:
            step = json.loads(raw)
        except ValueError:
            continue
        content = step.get("content")
        if isinstance(content, str):
            try:
                parsed = json.loads(content)
                if isinstance(parsed, dict) and isinstance(parsed.get("conversationId"), str):
                    return parsed["conversationId"]
            except ValueError:
                pass
            import re

            m = re.search(r'"conversationId"\s*:\s*"([^"]+)"', content)
            if m:
                return m.group(1)
    return None
