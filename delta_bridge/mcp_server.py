"""Unified zero-dependency stdio MCP server for Delta (read, handoff, collaborate, record)."""

from __future__ import annotations

import json
import os
import shlex
import sys
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

from . import HARD_MAX_CHARS, MAX_MESSAGES_PER_CALL, __version__
from .bridge import ensure_bridge_running, stop_bridge
from .cli import (
    DeltaError,
    org_list,
    org_switch,
    resolve_git_root,
    run_delta,
    thread_append,
    thread_create,
    thread_fork,
    thread_invite,
    thread_send,
    thread_share,
    thread_status,
    thread_stop,
    thread_unshare,
)
from .config import load_global_config, resolve_organization, save_repo_policy
from .outbox import delete_confirmed_files, enqueue_update, list_pending_files, pending_count
from .state import (
    SessionState,
    drain_inbox,
    find_session_for_mcp,
    get_or_create_session,
    is_pid_alive,
    load_cursor,
    load_session,
    peek_inbox,
    save_cursor,
    session_dir_for,
    update_session,
    wake_bridge,
)

SERVER_NAME = "delta"
SERVER_VERSION = __version__
DEFAULT_PROTOCOL_VERSION = "2025-03-26"


def _validate_int(
    value: Any,
    name: str,
    *,
    minimum: int,
    maximum: Optional[int] = None,
) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise DeltaError(f"'{name}' must be an integer.")
    if value < minimum:
        raise DeltaError(f"'{name}' must be >= {minimum} (got {value}).")
    if maximum is not None and value > maximum:
        raise DeltaError(f"'{name}' must be <= {maximum} (got {value}).")
    return value


def _validate_bool(value: Any, name: str) -> bool:
    if not isinstance(value, bool):
        raise DeltaError(f"'{name}' must be a boolean.")
    return value


def _validate_nonempty_str(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise DeltaError(f"'{name}' must be a non-empty string.")
    return value.strip()


def _compact_thread_summary(
    item: Dict[str, Any],
    *,
    include_transcript_preview: bool,
    preview_chars: int,
    recent_index_count: int,
    include_all_index: bool,
) -> Dict[str, Any]:
    compacted: Dict[str, Any] = {}
    for key, val in item.items():
        if key not in ("messages", "transcript"):
            compacted[key] = val

    messages = item.get("messages")
    if not isinstance(messages, list):
        messages = []

    total_messages = len(messages)
    timestamps = [
        m.get("created_at_utc")
        for m in messages
        if isinstance(m, dict) and m.get("created_at_utc")
    ]

    if include_all_index:
        index_slice = messages
        index_truncated = False
    elif recent_index_count > 0:
        index_slice = messages[-recent_index_count:]
        index_truncated = total_messages > recent_index_count
    else:
        index_slice = []
        index_truncated = total_messages > 0

    compacted["total_messages"] = total_messages
    compacted["first_message_at"] = timestamps[0] if timestamps else None
    compacted["last_message_at"] = timestamps[-1] if timestamps else None
    compacted["messages_index"] = index_slice
    compacted["messages_index_truncated"] = index_truncated

    transcript = item.get("transcript")
    if include_transcript_preview and isinstance(transcript, str):
        if preview_chars > 0 and len(transcript) > preview_chars:
            compacted["transcript_preview"] = transcript[:preview_chars]
            compacted["transcript_preview_truncated"] = True
            compacted["transcript_preview_total_chars"] = len(transcript)
        else:
            compacted["transcript_preview"] = transcript
            compacted["transcript_preview_truncated"] = False

    return compacted


def _resolve_thread_id(entry: str, *, cwd: Optional[str]) -> str:
    if not entry.startswith(("http://", "https://", "thread_")):
        return entry
    data = run_delta(
        ["thread", "show", "--format", "summarize", entry],
        cwd=cwd,
        timeout=30,
    )
    items = data if isinstance(data, list) else ([data] if isinstance(data, dict) else [])
    if not items or not isinstance(items[0], dict) or not items[0].get("id"):
        raise DeltaError(f"Could not resolve canonical thread ID for '{entry}'.")
    return str(items[0]["id"])


def _resolve_session_from_args(args: Dict[str, Any]) -> Optional[SessionState]:
    session_id = args.get("session_id") or args.get("conversation_id")
    if session_id is not None:
        session_id = _validate_nonempty_str(session_id, "session_id")
    cwd = args.get("cwd")
    if cwd is not None and not isinstance(cwd, str):
        raise DeltaError("'cwd' must be a string path.")
    return find_session_for_mcp(session_id=session_id, cwd=cwd)


def _require_session(args: Dict[str, Any]) -> SessionState:
    sess = _resolve_session_from_args(args)
    if sess is None:
        raise DeltaError(
            "No active Delta bridge session found. Pass `session_id` or start a session with hooks enabled."
        )
    return sess


def _wait_for_outbox_drain(session_key: str, *, timeout_seconds: float = 4.0) -> int:
    wake_bridge(session_key)
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        rem = pending_count(session_key)
        if rem == 0:
            return 0
        time.sleep(0.1)
    return pending_count(session_key)


# ---------------------------------------------------------------------------
# Preserved 7 Read & Handoff Handlers
# ---------------------------------------------------------------------------

def handle_list_threads(args: Dict[str, Any]) -> Any:
    limit = _validate_int(args.get("limit", 25), "limit", minimum=1, maximum=200)
    subagents = _validate_bool(args.get("subagents", False), "subagents")
    cwd = args.get("cwd")

    cmd = ["thread", "list"]
    if subagents:
        cmd.append("--subagents")

    data = run_delta(cmd, cwd=cwd, timeout=30)
    if isinstance(data, list):
        sliced = data[:limit]
        return {
            "threads": sliced,
            "total_count": len(data),
            "returned_count": len(sliced),
            "truncated": len(data) > len(sliced),
        }
    if isinstance(data, dict):
        for key in ("threads", "items", "hits"):
            val = data.get(key)
            if isinstance(val, list):
                out = dict(data)
                out[key] = val[:limit]
                out["total_count"] = len(val)
                out["returned_count"] = len(out[key])
                out["truncated"] = len(val) > len(out[key])
                return out
    return data


def handle_search_threads(args: Dict[str, Any]) -> Any:
    query = args.get("query")
    if query is not None and not isinstance(query, str):
        raise DeltaError("'query' must be a string.")
    local = _validate_bool(args.get("local", False), "local")
    max_limit = 500 if local else 100
    limit = _validate_int(args.get("limit", 20), "limit", minimum=1, maximum=max_limit)
    subagents = _validate_bool(args.get("subagents", False), "subagents")
    similar_to = args.get("similar_to")
    if similar_to is not None:
        similar_to = _validate_nonempty_str(similar_to, "similar_to")
    cwd = args.get("cwd")

    cmd = ["thread", "search", "-n", str(limit)]
    if local:
        cmd.append("--local")
    if subagents:
        cmd.append("--subagents")
    if similar_to:
        cmd.extend(["--similar-to", similar_to])

    if query and query.strip():
        try:
            tokens = shlex.split(query)
        except ValueError:
            tokens = query.split()
        if tokens:
            cmd.append("--")
            cmd.extend(tokens)

    return run_delta(cmd, cwd=cwd, timeout=30)


def handle_get_thread_summary(args: Dict[str, Any]) -> Any:
    thread = _validate_nonempty_str(args.get("thread"), "thread")
    include_transcript_preview = _validate_bool(
        args.get("include_transcript_preview", True), "include_transcript_preview"
    )
    preview_chars = _validate_int(
        args.get("preview_chars", 6000), "preview_chars", minimum=0, maximum=200_000
    )
    recent_index_count = _validate_int(
        args.get("recent_index_count", 25), "recent_index_count", minimum=0, maximum=5000
    )
    include_all_index = _validate_bool(
        args.get("include_all_index", False), "include_all_index"
    )
    cwd = args.get("cwd")

    data = run_delta(
        ["thread", "show", "--format", "summarize", thread],
        cwd=cwd,
        timeout=30,
    )
    compact_kwargs = {
        "include_transcript_preview": include_transcript_preview,
        "preview_chars": preview_chars,
        "recent_index_count": recent_index_count,
        "include_all_index": include_all_index,
    }
    if isinstance(data, list):
        compacted = [
            _compact_thread_summary(item, **compact_kwargs)
            if isinstance(item, dict)
            else item
            for item in data
        ]
        return compacted[0] if len(compacted) == 1 else compacted
    if isinstance(data, dict):
        return _compact_thread_summary(data, **compact_kwargs)
    return data


def _resolve_message_range(
    thread: str,
    *,
    first: Any,
    last: Any,
    tail: Any,
    cwd: Optional[str],
) -> Tuple[Optional[int], Optional[int], Optional[Dict[str, Any]]]:
    has_range = first is not None or last is not None
    if tail is not None and has_range:
        raise DeltaError("Specify either 'tail' or 'first'/'last', not both.")
    if first is None and last is not None:
        raise DeltaError("'last' requires 'first'.")

    if tail is not None or not has_range:
        tail_count = _validate_int(
            10 if tail is None else tail,
            "tail",
            minimum=1,
            maximum=MAX_MESSAGES_PER_CALL,
        )
        summary_data = run_delta(
            ["thread", "show", "--format", "summarize", thread],
            cwd=cwd,
            timeout=30,
        )
        entry: Dict[str, Any] = {}
        if isinstance(summary_data, list) and summary_data and isinstance(summary_data[0], dict):
            entry = summary_data[0]
        elif isinstance(summary_data, dict):
            entry = summary_data
        messages = entry.get("messages") if isinstance(entry.get("messages"), list) else []
        total_messages = len(messages)
        if total_messages == 0:
            return None, None, {
                "id": entry.get("id"),
                "total_messages": 0,
                "returned_range": None,
                "messages": [],
            }
        resolved_last = total_messages
        resolved_first = max(1, total_messages - tail_count + 1)
        return resolved_first, resolved_last, None

    resolved_first = _validate_int(first, "first", minimum=1)
    resolved_last = (
        resolved_first + 9 if last is None else _validate_int(last, "last", minimum=1)
    )
    if resolved_last < resolved_first:
        raise DeltaError(
            f"'last' ({resolved_last}) must be >= 'first' ({resolved_first})."
        )
    count = resolved_last - resolved_first + 1
    if count > MAX_MESSAGES_PER_CALL:
        raise DeltaError(
            f"Requested {count} messages ({resolved_first}-{resolved_last}), "
            f"exceeding Delta CLI's maximum of {MAX_MESSAGES_PER_CALL} messages per call."
        )
    return resolved_first, resolved_last, None


def handle_get_thread_messages(args: Dict[str, Any]) -> Any:
    thread = _validate_nonempty_str(args.get("thread"), "thread")
    max_chars = _validate_int(
        args.get("max_chars", 60_000), "max_chars", minimum=0, maximum=HARD_MAX_CHARS
    )
    cwd = args.get("cwd")

    first, last, empty_result = _resolve_message_range(
        thread,
        first=args.get("first"),
        last=args.get("last"),
        tail=args.get("tail"),
        cwd=cwd,
    )
    if empty_result is not None:
        return empty_result

    range_spec = f"{first}-{last}"
    data = run_delta(
        ["thread", "show", "--format", "messages", "--messages", range_spec, thread],
        cwd=cwd,
        timeout=45,
    )
    payload = data[0] if isinstance(data, list) and len(data) == 1 else data
    if isinstance(payload, dict) and "returned_range" not in payload:
        payload = dict(payload)
        payload["returned_range"] = range_spec

    effective_limit = min(max_chars, HARD_MAX_CHARS) if max_chars > 0 else HARD_MAX_CHARS
    serialized = json.dumps(payload, indent=2, ensure_ascii=False)
    if len(serialized) <= effective_limit:
        return payload

    cut = max(0, effective_limit - 512)
    wrapper: Dict[str, Any] = {
        "truncated": True,
        "original_chars": len(serialized),
        "returned_range": range_spec,
        "hint": "Fetch a narrower message range or increase max_chars",
        "content": serialized[:cut],
    }
    while len(json.dumps(wrapper, indent=2, ensure_ascii=False)) > effective_limit and cut > 0:
        cut = max(0, cut - 512)
        wrapper["content"] = serialized[:cut]
    return wrapper


def handle_get_thread_tree(args: Dict[str, Any]) -> Any:
    thread = _validate_nonempty_str(args.get("thread"), "thread")
    cursor = _validate_int(args.get("cursor", 0), "cursor", minimum=0)
    cwd = args.get("cwd")
    return run_delta(
        ["thread", "tree", "--cursor", str(cursor), thread],
        cwd=cwd,
        timeout=30,
    )


def handle_ask_threads(args: Dict[str, Any]) -> Any:
    question = _validate_nonempty_str(args.get("question"), "question")
    threads = args.get("threads")
    if threads is not None:
        if not isinstance(threads, list) or not all(
            isinstance(t, str) and t.strip() for t in threads
        ):
            raise DeltaError("'threads' must be an array of non-empty strings.")
    from_query = args.get("from_query")
    if from_query is not None:
        from_query = _validate_nonempty_str(from_query, "from_query")
    local = _validate_bool(args.get("local", False), "local")
    limit = _validate_int(args.get("limit", 5), "limit", minimum=1, maximum=25)
    model = args.get("model")
    if model is not None:
        model = _validate_nonempty_str(model, "model")
    cwd = args.get("cwd")

    cmd = ["thread", "ask", "-n", str(limit)]
    if threads:
        for thread_ref in threads:
            cmd.extend(["--thread", thread_ref.strip()])
    if from_query:
        cmd.extend(["--from", from_query])
    if local:
        cmd.append("--local")
    if model:
        cmd.extend(["--model", model])
    cmd.extend(["--", question])

    return run_delta(cmd, cwd=cwd, timeout=90)


def handle_sync_threads(args: Dict[str, Any]) -> Any:
    thread_ids = args.get("thread_ids")
    if (
        not isinstance(thread_ids, list)
        or not thread_ids
        or not all(isinstance(t, str) and t.strip() for t in thread_ids)
    ):
        raise DeltaError("'thread_ids' must be a non-empty array of strings.")
    cwd = args.get("cwd")

    resolved_ids: List[str] = []
    for raw_ref in thread_ids:
        resolved = _resolve_thread_id(raw_ref.strip(), cwd=cwd)
        if resolved not in resolved_ids:
            resolved_ids.append(resolved)

    return run_delta(["thread", "sync", *resolved_ids], cwd=cwd, timeout=90)


# ---------------------------------------------------------------------------
# New Collaboration, Lifecycle, Policy & Org Handlers
# ---------------------------------------------------------------------------

def handle_recording_status(args: Dict[str, Any]) -> Any:
    sess = _resolve_session_from_args(args)
    if sess is None:
        return {"active": False, "message": "No Delta bridge session recorded yet for this context."}

    remote_status: Optional[Dict[str, Any]] = None
    if sess.thread_id:
        try:
            remote_status = thread_status(
                sess.thread_id,
                source=sess.source,
                external_id=sess.external_id,
                cwd=sess.cwd,
            )
        except DeltaError as exc:
            remote_status = {"error": str(exc)}

    return {
        "active": True,
        "session_key": sess.session_key,
        "source": sess.source,
        "external_id": sess.external_id,
        "mode": sess.mode,
        "sync_mode": sess.sync_mode,
        "thread_id": sess.thread_id,
        "share_link": sess.share_link,
        "parent_thread_id": sess.parent_thread_id,
        "org_id": sess.org_id,
        "worktree_ref": sess.worktree_ref,
        "mounted_dir": sess.mounted_dir,
        "checkouts": sess.checkouts,
        "repo_root": sess.repo_root,
        "delta_managed_checkout": sess.delta_managed_checkout,
        "pending_outbox_records": pending_count(sess.session_key),
        "unread_inbox_items": len(peek_inbox(sess.session_key)),
        "bridge_pid": sess.bridge_pid,
        "bridge_alive": is_pid_alive(sess.bridge_pid),
        "reload_required": sess.reload_required,
        "last_error": sess.last_error,
        "delta_status": remote_status,
    }


def handle_share_thread(args: Dict[str, Any]) -> Any:
    explicit_thread = args.get("thread")
    sess = _resolve_session_from_args(args)
    if explicit_thread is not None:
        thread_ref = _validate_nonempty_str(explicit_thread, "thread")
    else:
        if sess is None:
            raise DeltaError("No active session found; provide 'thread' or 'session_id'.")
        if not sess.thread_id:
            if sess.sync_mode == "manual":
                global_cfg = load_global_config()
                org_id = sess.org_id or resolve_organization(sess.repo_root, global_cfg, cwd=sess.cwd)
                if not org_id:
                    raise DeltaError("No Delta organization selected. Run `select_org` first.")
                created = thread_create(
                    source=sess.source,
                    external_id=sess.external_id,
                    organization=org_id,
                    visibility="organization",
                    cwd=sess.cwd,
                )
                tid = str(created.get("thread_id") or created.get("id") or "")
                update_session(
                    sess.session_key,
                    lambda s: (setattr(s, "thread_id", tid), setattr(s, "org_id", org_id)),
                )
                ensure_bridge_running(sess.session_key)
                sess = load_session(sess.session_key) or sess
            else:
                raise DeltaError("Session thread is not initialized yet; check `recording_status`.")
        _wait_for_outbox_drain(sess.session_key)
        thread_ref = str(sess.thread_id)

    res = thread_share(thread_ref, visibility="organization", cwd=sess.cwd if sess else args.get("cwd"))
    if sess and isinstance(res, dict):
        url = res.get("url") or res.get("share_link") or res.get("link")
        if isinstance(url, str) and url:
            update_session(sess.session_key, lambda s: setattr(s, "share_link", url))
    return res


def handle_unshare_thread(args: Dict[str, Any]) -> Any:
    explicit_thread = args.get("thread")
    sess = _resolve_session_from_args(args)
    if explicit_thread is not None:
        thread_ref = _validate_nonempty_str(explicit_thread, "thread")
    else:
        sess = sess or _require_session(args)
        if not sess.thread_id:
            raise DeltaError("Current session has no Delta thread yet.")
        thread_ref = sess.thread_id
    return thread_unshare(thread_ref, cwd=sess.cwd if sess else args.get("cwd"))


def handle_invite_to_thread(args: Dict[str, Any]) -> Any:
    emails = args.get("emails")
    if not isinstance(emails, list) or not emails or not all(isinstance(e, str) and e.strip() for e in emails):
        raise DeltaError("'emails' must be a non-empty array of email addresses.")
    clean_emails = [e.strip() for e in emails]

    explicit_thread = args.get("thread")
    sess = _resolve_session_from_args(args)
    if explicit_thread is not None:
        thread_ref = _validate_nonempty_str(explicit_thread, "thread")
    else:
        sess = sess or _require_session(args)
        if not sess.thread_id:
            raise DeltaError("Current session has no Delta thread yet.")
        _wait_for_outbox_drain(sess.session_key)
        thread_ref = sess.thread_id
    return thread_invite(thread_ref, clean_emails, cwd=sess.cwd if sess else args.get("cwd"))


def handle_join_thread(args: Dict[str, Any]) -> Any:
    thread_input = _validate_nonempty_str(args.get("thread"), "thread")
    cwd = args.get("cwd")
    sess = _resolve_session_from_args(args)
    if sess is None:
        # Allow joining even from a fresh or MCP-only session.
        fallback_id = str(
            args.get("session_id")
            or args.get("conversation_id")
            or os.environ.get("ANTIGRAVITY_CONVERSATION_ID")
            or os.environ.get("CODEX_SESSION_ID")
            or f"mcp-{int(time.time())}"
        )
        source = str(args.get("source") or "mcp-agent")
        sess = get_or_create_session(
            source=source,
            producer_name=source.capitalize(),
            external_id=fallback_id,
            cwd=cwd,
            repo_root=resolve_git_root(cwd),
            mode="joined",
        )

    canonical_id = _resolve_thread_id(thread_input, cwd=cwd or sess.cwd)
    # Verify access before mutating local state.
    status_info = thread_status(
        canonical_id,
        source=sess.source,
        external_id=sess.external_id,
        cwd=cwd or sess.cwd,
    )
    next_seq = status_info.get("next_sequence")
    start_seq = int(next_seq) if isinstance(next_seq, int) and next_seq >= 1 else 1

    # Clean mode transition: stop old bridge so old mount flushes and releases.
    stop_bridge(sess.session_key, wait_seconds=10.0)

    # Advance cursor to current EOF so NO private prior history leaks into joined thread.
    cursor = load_cursor(sess.session_key)
    if sess.transcript_path and os.path.isfile(sess.transcript_path):
        cursor["byte_offset"] = os.path.getsize(sess.transcript_path)
    cursor["open_tool_calls"] = []
    save_cursor(sess.session_key, cursor)

    # Clear pending outbox from prior mode.
    for _, path in list_pending_files(sess.session_key):
        try:
            path.unlink()
        except OSError:
            pass

    def _switch_to_joined(s: SessionState) -> None:
        s.mode = "joined"
        s.thread_id = canonical_id
        s.share_link = thread_input
        s.next_sequence = start_seq
        s.active_turn_seq = None
        s.mounted_dir = None
        s.checkouts = []
        s.last_error = None
        s.reload_required = False

    update_session(sess.session_key, _switch_to_joined)
    ensure_bridge_running(sess.session_key)

    # Wait up to 15s for thread mount's ready line.
    deadline = time.time() + 15.0
    latest = load_session(sess.session_key) or sess
    while time.time() < deadline:
        latest = load_session(sess.session_key) or latest
        if latest.mounted_dir or latest.last_error:
            break
        time.sleep(0.15)

    return {
        "session_key": latest.session_key,
        "thread_id": latest.thread_id,
        "share_link": latest.share_link,
        "mode": latest.mode,
        "mounted_directory": latest.mounted_dir,
        "checkouts": latest.checkouts,
        "next_sequence": latest.next_sequence,
        "last_error": latest.last_error,
        "note": (
            f"Operate inside `{latest.mounted_dir}` for this joined thread's files."
            if latest.mounted_dir
            else "Bridge is still mounting the thread; check `recording_status` shortly."
        ),
    }


def handle_leave_thread(args: Dict[str, Any]) -> Any:
    sess = _require_session(args)
    stop_bridge(sess.session_key, wait_seconds=10.0)
    update_session(
        sess.session_key,
        lambda s: (setattr(s, "mode", "paused"), setattr(s, "active_turn_seq", None)),
    )
    return {
        "session_key": sess.session_key,
        "mode": "paused",
        "thread_id": sess.thread_id,
        "message": "Stopped mount/watch cleanly; session is now paused.",
    }


def handle_pause_recording(args: Dict[str, Any]) -> Any:
    sess = _require_session(args)
    if sess.mode == "joined":
        raise DeltaError("Cannot pause a joined thread session; use `leave_thread` instead.")
    remaining = _wait_for_outbox_drain(sess.session_key, timeout_seconds=5.0)
    stop_bridge(sess.session_key, wait_seconds=10.0)
    update_session(sess.session_key, lambda s: setattr(s, "mode", "paused"))
    return {
        "session_key": sess.session_key,
        "mode": "paused",
        "thread_id": sess.thread_id,
        "remaining_outbox": remaining,
    }


def handle_resume_recording(args: Dict[str, Any]) -> Any:
    sess = _require_session(args)
    if sess.mode == "joined":
        raise DeltaError("Session is in `joined` mode; use `join_thread` to reconnect.")
    update_session(sess.session_key, lambda s: setattr(s, "mode", "recorded"))
    pid = ensure_bridge_running(sess.session_key)
    wake_bridge(sess.session_key)
    return {
        "session_key": sess.session_key,
        "mode": "recorded",
        "thread_id": sess.thread_id,
        "bridge_pid": pid,
    }


def handle_fork_thread(args: Dict[str, Any]) -> Any:
    explicit_thread = args.get("thread")
    sess = _resolve_session_from_args(args)
    if explicit_thread is not None:
        thread_ref = _validate_nonempty_str(explicit_thread, "thread")
    else:
        sess = sess or _require_session(args)
        if not sess.thread_id:
            raise DeltaError("Current session has no Delta thread to fork.")
        thread_ref = sess.thread_id
    name = args.get("name")
    if name is not None:
        name = _validate_nonempty_str(name, "name")
    subthread = _validate_bool(args.get("subthread", False), "subthread")
    return thread_fork(
        thread_ref,
        name=name,
        subthread=subthread,
        cwd=sess.cwd if sess else args.get("cwd"),
    )


def handle_send_to_thread(args: Dict[str, Any]) -> Any:
    target = _validate_nonempty_str(args.get("target_thread"), "target_thread")
    message = _validate_nonempty_str(args.get("message"), "message")
    from_thread = args.get("from_thread")
    sess = _resolve_session_from_args(args)
    if from_thread is not None:
        from_ref: Optional[str] = _validate_nonempty_str(from_thread, "from_thread")
    else:
        from_ref = sess.thread_id if sess else None
    return thread_send(
        target,
        message,
        from_thread=from_ref,
        cwd=args.get("cwd") or (sess.cwd if sess else None),
    )


def handle_stop_thread(args: Dict[str, Any]) -> Any:
    explicit_thread = args.get("thread")
    sess = _resolve_session_from_args(args)
    if explicit_thread is not None:
        thread_ref = _validate_nonempty_str(explicit_thread, "thread")
    else:
        sess = sess or _require_session(args)
        if not sess.thread_id:
            raise DeltaError("Current session has no Delta thread to stop.")
        thread_ref = sess.thread_id
    return thread_stop(thread_ref, cwd=args.get("cwd") or (sess.cwd if sess else None))


def handle_get_unread_updates(args: Dict[str, Any]) -> Any:
    sess = _require_session(args)
    consume = _validate_bool(args.get("consume", True), "consume")
    entries = drain_inbox(sess.session_key) if consume else peek_inbox(sess.session_key)
    return {
        "session_key": sess.session_key,
        "thread_id": sess.thread_id,
        "count": len(entries),
        "consumed": consume,
        "updates": [
            {
                "type": e.get("type"),
                "text": e.get("model"),
                "user_markdown": e.get("user_markdown"),
            }
            for e in entries
        ],
    }


def handle_post_thread_update(args: Dict[str, Any]) -> Any:
    message = _validate_nonempty_str(args.get("message"), "message")
    role = str(args.get("role") or "agent").lower()
    if role not in ("agent", "user"):
        raise DeltaError("'role' must be 'agent' or 'user'.")
    source = str(args.get("source") or "mcp-agent").strip() or "mcp-agent"
    producer_name = str(args.get("producer_name") or source.capitalize())
    cwd = args.get("cwd")
    thread_arg = args.get("thread")

    sess = _resolve_session_from_args(args)
    if thread_arg:
        thread_ref = _resolve_thread_id(_validate_nonempty_str(thread_arg, "thread"), cwd=cwd)
        ext_id = sess.external_id if sess else f"mcp-{int(time.time())}"
        st = thread_status(thread_ref, source=source, external_id=ext_id, cwd=cwd)
        seq = int(st.get("next_sequence") or 1)
        update = {
            "sessionUpdate": "user_message" if role == "user" else "agent_message",
            "messageId": f"{source}:{int(time.time() * 1000)}",
            "content": [{"type": "text", "text": message}],
        }
        envelope = {"schemaVersion": 1, "sequence": seq, "update": update}
        raw_out = thread_append(
            thread_ref,
            source=source,
            external_id=ext_id,
            producer_name=producer_name,
            jsonl_payload=json.dumps(envelope, ensure_ascii=False) + "\n",
            acknowledge="local",
            cwd=cwd,
        )
        return {"thread_id": thread_ref, "sequence": seq, "receipt": raw_out.strip()}

    if sess is None:
        repo_root = resolve_git_root(cwd)
        org_id = resolve_organization(repo_root, load_global_config(), cwd=cwd)
        if not org_id:
            raise DeltaError("No Delta organization selected; pass 'thread' or run `select_org`.")
        ext_id = str(args.get("session_id") or f"mcp-{int(time.time())}")
        sess = get_or_create_session(
            source=source,
            producer_name=producer_name,
            external_id=ext_id,
            cwd=cwd,
            repo_root=repo_root,
            org_id=org_id,
            sync_mode="private",
        )
        ensure_bridge_running(sess.session_key)

    update = {
        "sessionUpdate": "user_message" if role == "user" else "agent_message",
        "messageId": f"{sess.source}:{int(time.time() * 1000)}",
        "content": [{"type": "text", "text": message}],
    }
    seq = enqueue_update(sess.session_key, update, turn_sequence=sess.active_turn_seq)
    ensure_bridge_running(sess.session_key)
    wake_bridge(sess.session_key)
    return {
        "session_key": sess.session_key,
        "thread_id": sess.thread_id,
        "queued_sequence": seq,
    }


def handle_list_orgs(args: Dict[str, Any]) -> Any:
    return {"organizations": org_list(cwd=args.get("cwd"))}


def handle_select_org(args: Dict[str, Any]) -> Any:
    org_id = _validate_nonempty_str(args.get("organization_id"), "organization_id")
    cwd = args.get("cwd")
    res = org_switch(org_id, cwd=cwd)
    if args.get("save_repo_policy") is True and cwd:
        repo_root = resolve_git_root(cwd)
        if repo_root:
            from .config import load_repo_policy

            existing = load_repo_policy(repo_root)
            save_repo_policy(
                repo_root,
                sync_mode=str(existing.get("sync_mode") or "private"),
                organization_id=org_id,
            )
    return res


def handle_setup_repo(args: Dict[str, Any]) -> Any:
    sync_mode = _validate_nonempty_str(args.get("sync_mode"), "sync_mode")
    cwd = args.get("cwd") or os.getcwd()
    repo_root = resolve_git_root(cwd)
    if not repo_root:
        raise DeltaError(f"Not inside a Git repository: {cwd}")
    org_id = args.get("organization_id")
    if org_id is not None:
        org_id = _validate_nonempty_str(org_id, "organization_id")
    else:
        org_id = resolve_organization(repo_root, load_global_config(), cwd=cwd)
    settings_path = save_repo_policy(repo_root, sync_mode=sync_mode, organization_id=org_id)
    return {
        "repo_root": repo_root,
        "settings_path": str(settings_path),
        "sync_mode": sync_mode,
        "organization_id": org_id,
    }


# ---------------------------------------------------------------------------
# Tool Definitions & JSON-RPC 2.0 Stdio Loop
# ---------------------------------------------------------------------------

READ_ONLY_ANNOTATIONS = {
    "readOnlyHint": True,
    "destructiveHint": False,
    "idempotentHint": True,
    "openWorldHint": True,
}

SYNC_ANNOTATIONS = {
    "readOnlyHint": False,
    "destructiveHint": False,
    "idempotentHint": True,
    "openWorldHint": True,
}

WRITE_ANNOTATIONS = {
    "readOnlyHint": False,
    "destructiveHint": False,
    "idempotentHint": False,
    "openWorldHint": True,
}


def _session_props() -> Dict[str, Any]:
    return {
        "session_id": {"type": "string", "description": "Optional host session/conversation ID."},
        "cwd": {"type": "string", "description": "Optional workspace directory for session resolution."},
    }


TOOLS: List[Dict[str, Any]] = [
    {
        "name": "list_threads",
        "description": (
            "List persisted Delta threads and cached metadata (newest first). "
            "Use this to discover recent sessions when no thread URL or ID was provided."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "limit": {"type": "integer", "default": 25, "minimum": 1, "maximum": 200},
                "subagents": {"type": "boolean", "default": False},
                "cwd": {"type": "string"},
            },
            "additionalProperties": False,
        },
        "annotations": READ_ONLY_ANNOTATIONS,
    },
    {
        "name": "search_threads",
        "description": (
            "Search Delta threads using Delta query syntax (words, \"phrases\", AND/OR/NOT, "
            "title:, repo:, from:me, after:7d, -is:archived, and local-only body: or wrote:PATH#L1-L2)."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {"type": "string"},
                "local": {"type": "boolean", "default": False},
                "limit": {"type": "integer", "default": 20, "minimum": 1},
                "subagents": {"type": "boolean", "default": False},
                "similar_to": {"type": "string"},
                "cwd": {"type": "string"},
            },
            "additionalProperties": False,
        },
        "annotations": READ_ONLY_ANNOTATIONS,
    },
    {
        "name": "get_thread_summary",
        "description": (
            "Get a compact summary of a Delta thread: title, summary, keywords, intents, total_messages, "
            "bounded message index, and truncated transcript preview. Always call this before reading messages."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "thread": {"type": "string"},
                "include_transcript_preview": {"type": "boolean", "default": True},
                "preview_chars": {"type": "integer", "default": 6000, "minimum": 0},
                "recent_index_count": {"type": "integer", "default": 25, "minimum": 0},
                "include_all_index": {"type": "boolean", "default": False},
                "cwd": {"type": "string"},
            },
            "required": ["thread"],
            "additionalProperties": False,
        },
        "annotations": READ_ONLY_ANNOTATIONS,
    },
    {
        "name": "get_thread_messages",
        "description": (
            "Fetch up to 20 messages from a Delta thread by inclusive 1-based range (first/last) "
            "or by the final N messages (tail, default 10). Output is safely bounded by max_chars."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "thread": {"type": "string"},
                "first": {"type": "integer", "minimum": 1},
                "last": {"type": "integer", "minimum": 1},
                "tail": {"type": "integer", "minimum": 1, "maximum": 20},
                "max_chars": {"type": "integer", "default": 60000, "minimum": 0, "maximum": 850000},
                "cwd": {"type": "string"},
            },
            "required": ["thread"],
            "additionalProperties": False,
        },
        "annotations": READ_ONLY_ANNOTATIONS,
    },
    {
        "name": "get_thread_tree",
        "description": "Show the parent/child subagent thread tree containing a Delta thread.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "thread": {"type": "string"},
                "cursor": {"type": "integer", "default": 0, "minimum": 0},
                "cwd": {"type": "string"},
            },
            "required": ["thread"],
            "additionalProperties": False,
        },
        "annotations": READ_ONLY_ANNOTATIONS,
    },
    {
        "name": "ask_threads",
        "description": "Ask a natural-language question answered by Delta across specific threads or a search query.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "question": {"type": "string"},
                "threads": {"type": "array", "items": {"type": "string"}},
                "from_query": {"type": "string"},
                "local": {"type": "boolean", "default": False},
                "limit": {"type": "integer", "default": 5, "minimum": 1, "maximum": 25},
                "model": {"type": "string"},
                "cwd": {"type": "string"},
            },
            "required": ["question"],
            "additionalProperties": False,
        },
        "annotations": READ_ONLY_ANNOTATIONS,
    },
    {
        "name": "sync_threads",
        "description": "Synchronize selected Delta threads to pull latest remote messages locally before reading.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "thread_ids": {"type": "array", "items": {"type": "string"}, "minItems": 1},
                "cwd": {"type": "string"},
            },
            "required": ["thread_ids"],
            "additionalProperties": False,
        },
        "annotations": SYNC_ANNOTATIONS,
    },
    {
        "name": "recording_status",
        "description": "Inspect the current session's Delta recording/join mode, thread ID, upload status, outbox count, and mounted worktree.",
        "inputSchema": {"type": "object", "properties": _session_props(), "additionalProperties": False},
        "annotations": READ_ONLY_ANNOTATIONS,
    },
    {
        "name": "share_thread",
        "description": "Share the current session's thread (or a specified thread) with the Delta organization and return its URL.",
        "inputSchema": {
            "type": "object",
            "properties": {"thread": {"type": "string"}, **_session_props()},
            "additionalProperties": False,
        },
        "annotations": WRITE_ANNOTATIONS,
    },
    {
        "name": "unshare_thread",
        "description": "Make a shared Delta thread private while keeping sync active and retaining explicitly invited users.",
        "inputSchema": {
            "type": "object",
            "properties": {"thread": {"type": "string"}, **_session_props()},
            "additionalProperties": False,
        },
        "annotations": WRITE_ANNOTATIONS,
    },
    {
        "name": "invite_to_thread",
        "description": "Invite one or more people by email to a Delta thread.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "emails": {"type": "array", "items": {"type": "string"}, "minItems": 1},
                "thread": {"type": "string"},
                **_session_props(),
            },
            "required": ["emails"],
            "additionalProperties": False,
        },
        "annotations": WRITE_ANNOTATIONS,
    },
    {
        "name": "join_thread",
        "description": "Join an existing Delta thread (URL, share ID, or thread ID), mount its shared worktrees, and start watching remote activity.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "thread": {"type": "string"},
                "source": {"type": "string"},
                **_session_props(),
            },
            "required": ["thread"],
            "additionalProperties": False,
        },
        "annotations": WRITE_ANNOTATIONS,
    },
    {
        "name": "leave_thread",
        "description": "Leave/stop the current Delta thread watch and cleanly flush and release mounted worktrees.",
        "inputSchema": {"type": "object", "properties": _session_props(), "additionalProperties": False},
        "annotations": WRITE_ANNOTATIONS,
    },
    {
        "name": "pause_recording",
        "description": "Flush pending records and pause automatic Delta recording for the current session.",
        "inputSchema": {"type": "object", "properties": _session_props(), "additionalProperties": False},
        "annotations": WRITE_ANNOTATIONS,
    },
    {
        "name": "resume_recording",
        "description": "Resume automatic Delta recording for a paused session into the same Delta thread.",
        "inputSchema": {"type": "object", "properties": _session_props(), "additionalProperties": False},
        "annotations": WRITE_ANNOTATIONS,
    },
    {
        "name": "fork_thread",
        "description": "Fork a Delta thread and its worktrees into a new local thread (or subthread).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "thread": {"type": "string"},
                "name": {"type": "string"},
                "subthread": {"type": "boolean", "default": False},
                **_session_props(),
            },
            "additionalProperties": False,
        },
        "annotations": WRITE_ANNOTATIONS,
    },
    {
        "name": "send_to_thread",
        "description": "Send a message to another Delta thread's agent on behalf of the current thread.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "target_thread": {"type": "string"},
                "message": {"type": "string"},
                "from_thread": {"type": "string"},
                **_session_props(),
            },
            "required": ["target_thread", "message"],
            "additionalProperties": False,
        },
        "annotations": WRITE_ANNOTATIONS,
    },
    {
        "name": "stop_thread",
        "description": "End the active turn on a Delta thread without starting another.",
        "inputSchema": {
            "type": "object",
            "properties": {"thread": {"type": "string"}, **_session_props()},
            "additionalProperties": False,
        },
        "annotations": WRITE_ANNOTATIONS,
    },
    {
        "name": "get_unread_updates",
        "description": "Read (and optionally consume) compacted unread remote updates from the watched Delta thread's inbox. Useful for Zed, ChatGPT Dots, or MCP-only clients.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "consume": {"type": "boolean", "default": True},
                **_session_props(),
            },
            "additionalProperties": False,
        },
        "annotations": SYNC_ANNOTATIONS,
    },
    {
        "name": "post_thread_update",
        "description": "Explicitly append an agent or user message to a Delta thread. Enables hookless MCP clients (such as ChatGPT Dots or Zed) to record progress back into Delta.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "message": {"type": "string"},
                "thread": {"type": "string"},
                "role": {"type": "string", "enum": ["agent", "user"], "default": "agent"},
                "source": {"type": "string"},
                "producer_name": {"type": "string"},
                **_session_props(),
            },
            "required": ["message"],
            "additionalProperties": False,
        },
        "annotations": WRITE_ANNOTATIONS,
    },
    {
        "name": "list_orgs",
        "description": "List your Delta organizations/teams and show which one is currently selected.",
        "inputSchema": {
            "type": "object",
            "properties": {"cwd": {"type": "string"}},
            "additionalProperties": False,
        },
        "annotations": READ_ONLY_ANNOTATIONS,
    },
    {
        "name": "select_org",
        "description": "Switch the active Delta organization (and optionally save it in the current repo's .delta/settings.json).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "organization_id": {"type": "string"},
                "save_repo_policy": {"type": "boolean", "default": False},
                "cwd": {"type": "string"},
            },
            "required": ["organization_id"],
            "additionalProperties": False,
        },
        "annotations": WRITE_ANNOTATIONS,
    },
    {
        "name": "setup_repo",
        "description": "Configure per-repository Delta sync policy (.delta/settings.json: private, team, or manual) and keep it excluded in .git/info/exclude.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "sync_mode": {"type": "string", "enum": ["private", "team", "manual"]},
                "organization_id": {"type": "string"},
                "cwd": {"type": "string"},
            },
            "required": ["sync_mode"],
            "additionalProperties": False,
        },
        "annotations": WRITE_ANNOTATIONS,
    },
]

TOOL_HANDLERS: Dict[str, Callable[[Dict[str, Any]], Any]] = {
    "list_threads": handle_list_threads,
    "search_threads": handle_search_threads,
    "get_thread_summary": handle_get_thread_summary,
    "get_thread_messages": handle_get_thread_messages,
    "get_thread_tree": handle_get_thread_tree,
    "ask_threads": handle_ask_threads,
    "sync_threads": handle_sync_threads,
    "recording_status": handle_recording_status,
    "share_thread": handle_share_thread,
    "unshare_thread": handle_unshare_thread,
    "invite_to_thread": handle_invite_to_thread,
    "join_thread": handle_join_thread,
    "leave_thread": handle_leave_thread,
    "pause_recording": handle_pause_recording,
    "resume_recording": handle_resume_recording,
    "fork_thread": handle_fork_thread,
    "send_to_thread": handle_send_to_thread,
    "stop_thread": handle_stop_thread,
    "get_unread_updates": handle_get_unread_updates,
    "post_thread_update": handle_post_thread_update,
    "list_orgs": handle_list_orgs,
    "select_org": handle_select_org,
    "setup_repo": handle_setup_repo,
}


def _send_message(payload: Dict[str, Any]) -> None:
    sys.stdout.write(json.dumps(payload, ensure_ascii=False) + "\n")
    sys.stdout.flush()


def _send_result(req_id: Any, result: Any) -> None:
    _send_message({"jsonrpc": "2.0", "id": req_id, "result": result})


def _send_error(req_id: Any, code: int, message: str) -> None:
    _send_message({"jsonrpc": "2.0", "id": req_id, "error": {"code": code, "message": message}})


def handle_rpc_request(req: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Process one JSON-RPC request dict and return response dict (or None for notifications)."""
    has_id = "id" in req and req["id"] is not None
    req_id = req.get("id")
    method = req.get("method")
    params = req.get("params")

    if not isinstance(method, str):
        if has_id:
            return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32600, "message": "Invalid Request: missing method."}}
        return None

    if not has_id:
        return None

    if params is None:
        params = {}
    elif not isinstance(params, dict):
        return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32602, "message": "Invalid params: expected object."}}

    if method == "initialize":
        client_proto = params.get("protocolVersion")
        protocol_version = (
            client_proto if isinstance(client_proto, str) and client_proto else DEFAULT_PROTOCOL_VERSION
        )
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": protocol_version,
                "capabilities": {"tools": {}},
                "serverInfo": {"name": SERVER_NAME, "version": SERVER_VERSION},
            },
        }

    if method == "ping":
        return {"jsonrpc": "2.0", "id": req_id, "result": {}}

    if method == "tools/list":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": TOOLS}}

    if method == "tools/call":
        tool_name = params.get("name")
        raw_args = params.get("arguments")
        if raw_args is None:
            tool_args: Dict[str, Any] = {}
        elif isinstance(raw_args, dict):
            tool_args = raw_args
        else:
            return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32602, "message": "Invalid tool arguments: expected object."}}

        if not isinstance(tool_name, str) or tool_name not in TOOL_HANDLERS:
            return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32602, "message": f"Unknown tool: {tool_name!r}"}}

        try:
            output = TOOL_HANDLERS[tool_name](tool_args)
            text = output if isinstance(output, str) else json.dumps(output, indent=2, ensure_ascii=False)
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {"content": [{"type": "text", "text": text}], "isError": False},
            }
        except DeltaError as exc:
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {"content": [{"type": "text", "text": str(exc)}], "isError": True},
            }
        except Exception as exc:  # noqa: BLE001
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {"content": [{"type": "text", "text": f"Unexpected error in {tool_name}: {exc}"}], "isError": True},
            }

    return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": f"Method not found: {method}"}}


def main() -> int:
    for raw_line in sys.stdin:
        line = raw_line.strip()
        if not line:
            continue
        try:
            req = json.loads(line)
        except ValueError as exc:
            _send_error(None, -32700, f"Parse error: {exc}")
            continue
        if not isinstance(req, dict):
            _send_error(None, -32600, "Invalid Request: expected JSON object.")
            continue
        resp = handle_rpc_request(req)
        if resp is not None:
            _send_message(resp)
    return 0
