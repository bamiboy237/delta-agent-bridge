"""Unified zero-dependency stdio MCP server for Delta (read, handoff, collaborate, record)."""

from __future__ import annotations

import json
import os
import re
import shlex
import sys
import threading
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

from . import HARD_MAX_CHARS, MAX_MESSAGES_PER_CALL, __version__
from .bridge import ensure_bridge_running, flush_outbox_once, stop_bridge
from .cli import (
    DeltaCliError,
    DeltaError,
    append_direct_message,
    extract_next_sequence,
    org_list,
    org_switch,
    resolve_git_root,
    run_delta,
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
from .participants import (
    DEFAULT_MAX_HOPS,
    claim_wake_dispatch,
    default_handle_for_source,
    extract_ping_meta,
    format_ping_marker,
    format_roster_context,
    get_participant,
    list_participants,
    register_participant as registry_register_participant,
    update_thread_wake_settings,
)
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
from .supervisor import is_supervisor_alive
from .wake import wake_participant

SERVER_NAME = "delta"
SERVER_VERSION = __version__
DEFAULT_PROTOCOL_VERSION = "2025-03-26"

_CLIENT_INFO_NAME: Optional[str] = None

_SOURCE_TO_PRODUCER: Dict[str, str] = {
    "antigravity": "Antigravity",
    "codex": "Codex CLI",
    "zed": "Zed Agent",
    "cursor": "Cursor",
    "windsurf": "Windsurf",
    "gemini-cli": "Gemini CLI",
    "opencode": "OpenCode",
    "claude-code": "Claude Code",
    "chatgpt-dots": "ChatGPT Dots",
}

_CLIENT_NAME_MAP: Dict[str, Tuple[str, str]] = {
    "codex": ("codex", "Codex CLI"),
    "zed": ("zed", "Zed Agent"),
    "antigravity": ("antigravity", "Antigravity"),
    "claude": ("claude-code", "Claude Code"),
    "cursor": ("cursor", "Cursor"),
    "windsurf": ("windsurf", "Windsurf"),
    "gemini": ("gemini-cli", "Gemini CLI"),
    "opencode": ("opencode", "OpenCode"),
}


def _identity_from_client_name(client_name: str) -> Tuple[str, str]:
    lowered = client_name.lower()
    for needle, pair in _CLIENT_NAME_MAP.items():
        if needle in lowered:
            return pair
    cleaned = client_name.strip()
    slug = "".join(ch if ch.isalnum() or ch in "-_" else "-" for ch in lowered).strip("-") or "mcp-agent"
    return slug, cleaned


def _known_client_source(args: Dict[str, Any]) -> Optional[str]:
    explicit_source = str(args.get("source") or "").strip()
    if explicit_source:
        return explicit_source
    env_source = os.environ.get("DELTA_BRIDGE_SOURCE", "").strip()
    if env_source:
        return env_source
    if _CLIENT_INFO_NAME:
        src, _ = _identity_from_client_name(_CLIENT_INFO_NAME)
        return src
    return None


def _default_producer_for_source(source: str) -> str:
    return _SOURCE_TO_PRODUCER.get(source, source.capitalize() if source != "mcp-agent" else "MCP Agent")


def _default_identity(args: Dict[str, Any], sess: Optional[SessionState] = None) -> Tuple[str, str]:
    explicit_source = str(args.get("source") or "").strip()
    explicit_producer = str(args.get("producer_name") or "").strip()
    if explicit_source or explicit_producer:
        src = explicit_source or (sess.source if sess else "") or os.environ.get("DELTA_BRIDGE_SOURCE", "").strip() or "mcp-agent"
        prod = explicit_producer or _default_producer_for_source(src)
        return src, prod

    env_source = os.environ.get("DELTA_BRIDGE_SOURCE", "").strip()
    env_producer = os.environ.get("DELTA_BRIDGE_PRODUCER_NAME", "").strip()
    if env_source or env_producer:
        src = env_source or (sess.source if sess else "mcp-agent")
        prod = env_producer or _default_producer_for_source(src)
        return src, prod

    if _CLIENT_INFO_NAME:
        return _identity_from_client_name(_CLIENT_INFO_NAME)

    if sess is not None:
        return sess.source, (sess.producer_name or _default_producer_for_source(sess.source))

    return "mcp-agent", "MCP Agent"


def _sync_session_producer(sess: SessionState, source: str, producer_name: str) -> SessionState:
    if sess.source == source and producer_name and sess.producer_name != producer_name:
        updated = update_session(sess.session_key, lambda s: setattr(s, "producer_name", producer_name))
        if updated is not None:
            return updated
    return sess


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
    return find_session_for_mcp(session_id=session_id, source=_known_client_source(args), cwd=cwd)


def _require_session(args: Dict[str, Any]) -> SessionState:
    sess = _resolve_session_from_args(args)
    if sess is None:
        raise DeltaError(
            "No active Delta bridge session found. Pass `session_id` or start a session with hooks enabled."
        )
    return sess


def _ensure_bridge_and_wait(session_key: str, *, wait_seconds: float = 1.0) -> Optional[int]:
    pid = ensure_bridge_running(session_key)
    if pid is not None or wait_seconds <= 0 or not is_supervisor_alive():
        return pid
    deadline = time.time() + wait_seconds
    while time.time() < deadline:
        latest = load_session(session_key)
        if latest and is_pid_alive(latest.bridge_pid):
            return latest.bridge_pid
        time.sleep(0.05)
    return None


def _wait_for_outbox_drain(session_key: str, *, timeout_seconds: float = 4.0) -> int:
    _ensure_bridge_and_wait(session_key, wait_seconds=0.5)
    wake_bridge(session_key)
    start = time.time()
    deadline = start + timeout_seconds
    while time.time() < deadline:
        rem = pending_count(session_key)
        if rem == 0:
            return 0
        if time.time() - start >= 1.0:
            sess = load_session(session_key)
            if not (sess and is_pid_alive(sess.bridge_pid)):
                flush_outbox_once(session_key, max_batches=10)
                return pending_count(session_key)
        time.sleep(0.1)
    rem = pending_count(session_key)
    if rem > 0:
        sess = load_session(session_key)
        if not (sess and is_pid_alive(sess.bridge_pid)):
            flush_outbox_once(session_key, max_batches=10)
            rem = pending_count(session_key)
    return rem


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


_SEARCH_IGNORE_QUALIFIERS = {
    "repo",
    "after",
    "before",
    "during",
    "when",
    "around",
    "from",
    "is",
    "worktree",
    "wrote",
}


def _extract_search_terms(query: str) -> List[str]:
    if not query or not query.strip():
        return []
    try:
        tokens = shlex.split(query)
    except ValueError:
        tokens = query.split()
    terms: List[str] = []
    for raw in tokens:
        tok = raw.strip("() \t\r\n")
        if not tok or tok.upper() in ("AND", "OR", "NOT"):
            continue
        if tok.startswith("-"):
            tok = tok[1:].lstrip("(")
        if ":" in tok:
            prefix, rest = tok.split(":", 1)
            p_low = prefix.lower()
            if p_low in _SEARCH_IGNORE_QUALIFIERS:
                continue
            if p_low in ("body", "title"):
                tok = rest.strip()
        tok = tok.strip("\"'()").strip().lower()
        if tok and len(tok) >= 2:
            terms.append(tok)
    return terms


def _normalize_match_text(text: str) -> str:
    cleaned = text.replace("**", "")
    cleaned = re.sub(r"^[…\.\s]+|[…\.\s]+$", "", cleaned)
    return re.sub(r"\s+", " ", cleaned).strip().lower()


def _match_message_number(match: Any) -> Optional[int]:
    number = match.get("message_number") if isinstance(match, dict) else None
    return number if type(number) is int and number > 0 else None


def _bounded_match_snippet(text: str, terms: List[str], max_len: int = 240) -> str:
    collapsed = re.sub(r"\s+", " ", text).strip()
    if len(collapsed) <= max_len:
        return collapsed
    low = collapsed.lower()
    pos = -1
    for term in terms:
        if term:
            idx = low.find(term)
            if idx >= 0:
                pos = idx
                break
    if pos < 0:
        return collapsed[: max_len - 1] + "…"
    half = max_len // 2
    start = max(0, pos - half)
    end = min(len(collapsed), start + max_len)
    if end - start < max_len:
        start = max(0, end - max_len)
    prefix = "…" if start > 0 else ""
    suffix = "…" if end < len(collapsed) else ""
    return f"{prefix}{collapsed[start:end].strip()}{suffix}"


def _match_prose_entries(
    prose: List[Dict[str, Any]],
    matches: List[Dict[str, Any]],
    query: str,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    terms = _extract_search_terms(query)
    normalized_entries: List[Tuple[int, str, str, str]] = []
    for idx, entry in enumerate(prose):
        if not isinstance(entry, dict):
            continue
        text = str(entry.get("text") or "")
        if not text.strip():
            continue
        num = entry.get("number")
        entry_num = num if isinstance(num, int) else idx + 1
        role = str(entry.get("role") or "unknown")
        normalized_entries.append((entry_num, role, text, _normalize_match_text(text)))

    enriched_matches: List[Dict[str, Any]] = []
    matched_messages: List[Dict[str, Any]] = []
    seen_nums: set[int] = set()

    for m in matches:
        if not isinstance(m, dict):
            continue
        copy_m = dict(m)
        field = str(copy_m.get("field") or "")
        raw_snippet = str(copy_m.get("text") or "")
        bold_terms = [b.strip().lower() for b in re.findall(r"\*\*(.+?)\*\*", raw_snippet) if b.strip()]
        entry_num = _match_message_number(copy_m)
        role = copy_m.get("message_role") or (field if field in ("user", "assistant") else "unknown")

        if entry_num is None:
            norm_snippet = _normalize_match_text(raw_snippet)
            best_entry = None
            if len(norm_snippet) >= 6:
                best_entry = next((item for item in normalized_entries if norm_snippet in item[3]), None)

            if best_entry is None and field in ("body", "user", "assistant", "comment"):
                probe_terms = bold_terms or terms
                best_score = 0
                for item in normalized_entries:
                    score = sum(1 for term in probe_terms if term in item[3])
                    if score > best_score:
                        best_score = score
                        best_entry = item

            if best_entry is not None:
                entry_num, role, raw_snippet, _ = best_entry
                copy_m["message_number"] = entry_num
                copy_m["message_role"] = role

        if entry_num is not None and entry_num not in seen_nums and len(matched_messages) < 5:
            seen_nums.add(entry_num)
            matched_messages.append(
                {
                    "number": entry_num,
                    "role": role,
                    "snippet": _bounded_match_snippet(raw_snippet, bold_terms or terms),
                }
            )
        enriched_matches.append(copy_m)

    if not matched_messages and terms:
        for item in normalized_entries:
            if any(t in item[3] for t in terms):
                entry_num, role, raw_text, _ = item
                matched_messages.append(
                    {
                        "number": entry_num,
                        "role": role,
                        "snippet": _bounded_match_snippet(raw_text, terms),
                    }
                )
                if len(matched_messages) >= 5:
                    break

    return enriched_matches, matched_messages


def handle_search_threads(args: Dict[str, Any]) -> Any:
    query = args.get("query")
    if query is not None and not isinstance(query, str):
        raise DeltaError("'query' must be a string.")
    has_body = bool(query and re.search(r"(?i)(?:^|\s|\()body:", query))
    has_wrote = bool(query and re.search(r"(?i)(?:^|\s|\()wrote:", query))
    user_local = _validate_bool(args.get("local", False), "local")
    local = user_local or has_body or has_wrote
    auto_local = (not user_local) and local
    max_limit = 500 if local else 100
    limit_explicit = args.get("limit") is not None
    default_limit = 5 if (has_body and not limit_explicit) else 20
    limit = _validate_int(
        default_limit if not limit_explicit else args["limit"],
        "limit",
        minimum=1,
        maximum=max_limit,
    )
    subagents = _validate_bool(args.get("subagents", False), "subagents")
    locate_messages = _validate_bool(args.get("locate_messages", True), "locate_messages")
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
        cmd.extend(["--", query])

    try:
        data = run_delta(cmd, cwd=cwd, timeout=45 if local else 20, retry_ipc=False)
    except DeltaCliError as exc:
        if exc.code != "timeout":
            raise
        raise DeltaError(
            "search_threads timed out. Retry with a narrower query using repo: or after:, "
            "or set a smaller limit."
        ) from exc
    if isinstance(data, dict):
        result = dict(data)
        hits = result.get("hits")
        if locate_messages and isinstance(hits, list) and hits:
            hit_ids = []
            for hit in hits[:5]:
                if not isinstance(hit, dict) or not isinstance(hit.get("id"), str) or not hit["id"]:
                    continue
                matches = hit.get("matches")
                if isinstance(matches, list) and matches and all(_match_message_number(match) for match in matches):
                    continue
                hit_ids.append(hit["id"])
            prose_by_id: Dict[str, List[Dict[str, Any]]] = {}
            if hit_ids:
                try:
                    prose_raw = run_delta(
                        ["thread", "show", "--format", "prose", *hit_ids],
                        cwd=cwd,
                        timeout=10,
                        retry_ipc=False,
                    )
                    items = (
                        prose_raw
                        if isinstance(prose_raw, list)
                        else ([prose_raw] if isinstance(prose_raw, dict) else [])
                    )
                    for item in items:
                        if isinstance(item, dict) and isinstance(item.get("id"), str):
                            prose_list = item.get("prose")
                            if isinstance(prose_list, list):
                                prose_by_id[item["id"]] = prose_list
                except DeltaError:
                    prose_by_id = {}

            new_hits: List[Any] = []
            for idx, hit in enumerate(hits):
                if idx < 5 and isinstance(hit, dict):
                    hit_copy = dict(hit)
                    raw_matches = hit_copy.get("matches")
                    match_list = raw_matches if isinstance(raw_matches, list) else []
                    enriched_matches, matched_messages = _match_prose_entries(
                        prose_by_id.get(str(hit_copy.get("id") or ""), []),
                        match_list,
                        query or "",
                    )
                    if isinstance(raw_matches, list):
                        hit_copy["matches"] = enriched_matches
                    if matched_messages and not hit_copy.get("matched_messages"):
                        hit_copy["matched_messages"] = matched_messages
                    new_hits.append(hit_copy)
                else:
                    new_hits.append(hit)
            result["hits"] = new_hits
        if auto_local:
            result["auto_local"] = True
            notes = result.get("notes")
            note_msg = "Enabled local search for body: or wrote:."
            if isinstance(notes, list):
                result["notes"] = [*notes, note_msg]
            else:
                result["notes"] = [note_msg]
        return result
    return data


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


def handle_get_thread_prose(args: Dict[str, Any]) -> Any:
    thread = _validate_nonempty_str(args.get("thread"), "thread")
    fmt = str(args.get("format") or "prose").strip().lower()
    if fmt not in ("prose", "comments"):
        raise DeltaError("'format' must be 'prose' or 'comments'.")
    first = args.get("first")
    last = args.get("last")
    tail = args.get("tail")
    if tail is not None and (first is not None or last is not None):
        raise DeltaError("Specify either 'tail' or 'first'/'last', not both.")
    if first is None and last is not None:
        raise DeltaError("'last' requires 'first'.")

    first_num = _validate_int(first, "first", minimum=1) if first is not None else None
    last_num = _validate_int(last, "last", minimum=1) if last is not None else None
    if first_num is not None and last_num is not None and last_num < first_num:
        raise DeltaError(f"'last' ({last_num}) must be >= 'first' ({first_num}).")
    tail_count = _validate_int(tail, "tail", minimum=1, maximum=5000) if tail is not None else None
    max_chars = _validate_int(args.get("max_chars", 40_000), "max_chars", minimum=0, maximum=HARD_MAX_CHARS)
    cwd = args.get("cwd")

    raw = run_delta(["thread", "show", "--format", fmt, thread], cwd=cwd, timeout=30)
    if isinstance(raw, list):
        item = raw[0] if raw and isinstance(raw[0], dict) else {}
    elif isinstance(raw, dict):
        item = raw
    else:
        item = {}

    raw_entries = item.get(fmt)
    if not isinstance(raw_entries, list):
        fallback = item.get("messages")
        raw_entries = fallback if isinstance(fallback, list) else []

    indexed: List[Tuple[int, Dict[str, Any]]] = []
    for idx, entry in enumerate(raw_entries):
        if not isinstance(entry, dict):
            continue
        num = entry.get("number")
        entry_num = num if isinstance(num, int) else idx + 1
        indexed.append((entry_num, entry))

    if tail_count is not None:
        selected = [e for _, e in indexed[-tail_count:]]
    elif first_num is not None:
        selected = [
            e
            for num, e in indexed
            if num >= first_num and (last_num is None or num <= last_num)
        ]
    else:
        selected = [e for _, e in indexed]

    effective_limit = min(max_chars, HARD_MAX_CHARS) if max_chars > 0 else HARD_MAX_CHARS
    bounded: List[Dict[str, Any]] = []
    used_chars = 0
    truncated = False
    for entry in reversed(selected) if tail_count is not None else selected:
        entry_len = len(json.dumps(entry, ensure_ascii=False))
        if bounded and used_chars + entry_len > effective_limit:
            truncated = True
            break
        if not bounded and entry_len > effective_limit:
            clipped = dict(entry)
            txt = str(clipped.get("text") or "")
            clipped["text"] = txt[: max(0, effective_limit - 128)] + "…"
            bounded.append(clipped)
            truncated = True
            break
        bounded.append(entry)
        used_chars += entry_len
    if tail_count is not None:
        bounded.reverse()

    return {
        "id": item.get("id") or thread,
        "name": item.get("name"),
        "format": fmt,
        "total_entries": len(indexed),
        "returned_count": len(bounded),
        "truncated": truncated,
        "entries": bounded,
    }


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
        "producer_name": sess.producer_name,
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
        "supervisor_alive": is_supervisor_alive(),
        "reload_required": sess.reload_required,
        "last_error": sess.last_error,
        "delta_status": remote_status,
    }


def _activate_manual_session(
    sess: SessionState,
    *,
    visibility: str = "private",
) -> SessionState:
    """Create a Delta thread for an unattached/manual session and flush any existing transcript."""
    if sess.thread_id:
        _ensure_bridge_and_wait(sess.session_key, wait_seconds=1.0)
        return sess

    global_cfg = load_global_config()
    org_id = sess.org_id or resolve_organization(sess.repo_root, global_cfg, cwd=sess.cwd)
    if not org_id:
        raise DeltaError("No Delta organization selected. Run `select_org` first.")

    created = thread_create(
        source=sess.source,
        external_id=sess.external_id,
        organization=org_id,
        visibility=visibility,
        cwd=sess.cwd,
    )
    tid = str(created.get("thread_id") or created.get("id") or "")
    if not tid:
        raise DeltaError(f"Delta did not return a thread_id: {created!r}")

    update_session(
        sess.session_key,
        lambda s: (
            setattr(s, "thread_id", tid),
            setattr(s, "org_id", org_id),
            setattr(s, "mode", "recorded"),
        ),
    )
    updated = load_session(sess.session_key) or sess

    # Flush existing local transcript into the outbox if this session already had turns.
    if updated.transcript_path and os.path.isfile(updated.transcript_path):
        cursor = load_cursor(updated.session_key)
        updates: List[Dict[str, Any]] = []
        new_cursor = cursor
        title: Optional[str] = None
        if updated.source == "antigravity":
            from adapters.antigravity.translator import translate_transcript_delta

            updates, new_cursor, title = translate_transcript_delta(
                updated.transcript_path,
                cursor,
                global_cfg=global_cfg,
                repo_root=updated.repo_root,
                title_already_sent=updated.title_sent,
            )
        elif updated.source == "codex":
            from adapters.codex.translator import translate_codex_delta

            updates, new_cursor, title = translate_codex_delta(
                updated.transcript_path,
                cursor,
                global_cfg=global_cfg,
                repo_root=updated.repo_root,
                title_already_sent=updated.title_sent,
            )
        for upd in updates:
            enqueue_update(updated.session_key, upd, turn_sequence=None)
        if title and not updated.title_sent:
            update_session(updated.session_key, lambda s: setattr(s, "title_sent", True))
        save_cursor(updated.session_key, new_cursor)

    _ensure_bridge_and_wait(updated.session_key, wait_seconds=1.0)
    wake_bridge(updated.session_key)
    return load_session(updated.session_key) or updated


def handle_start_recording(args: Dict[str, Any]) -> Any:
    visibility = str(args.get("visibility") or "private").strip()
    if visibility not in ("private", "organization"):
        raise DeltaError("'visibility' must be 'private' or 'organization'.")
    cwd = args.get("cwd")
    sess = _resolve_session_from_args(args)
    if sess is None:
        ext_id = str(
            args.get("session_id")
            or args.get("conversation_id")
            or os.environ.get("ANTIGRAVITY_CONVERSATION_ID")
            or os.environ.get("CODEX_SESSION_ID")
            or f"mcp-{int(time.time())}"
        )
        source, producer_name = _default_identity(args)
        sess = get_or_create_session(
            source=source,
            producer_name=producer_name,
            external_id=ext_id,
            cwd=cwd,
            repo_root=resolve_git_root(cwd),
            sync_mode="private",
        )
    else:
        source, producer_name = _default_identity(args, sess)
        sess = _sync_session_producer(sess, source, producer_name)
    activated = _activate_manual_session(sess, visibility=visibility)
    if activated.thread_id:
        registry_register_participant(
            activated.thread_id,
            source=activated.source,
            producer_name=activated.producer_name,
            external_id=activated.external_id,
            session_key=activated.session_key,
            cwd=activated.cwd,
        )
    return {
        "session_key": activated.session_key,
        "thread_id": activated.thread_id,
        "visibility": visibility,
        "mode": activated.mode,
        "pending_outbox_records": pending_count(activated.session_key),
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
            sess = _activate_manual_session(sess, visibility="organization")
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
            sess = _activate_manual_session(sess, visibility="private")
        _wait_for_outbox_drain(sess.session_key)
        thread_ref = str(sess.thread_id)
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
        source, producer_name = _default_identity(args)
        sess = get_or_create_session(
            source=source,
            producer_name=producer_name,
            external_id=fallback_id,
            cwd=cwd,
            repo_root=resolve_git_root(cwd),
            mode="joined",
        )
    else:
        source, producer_name = _default_identity(args, sess)
        sess = _sync_session_producer(sess, source, producer_name)

    canonical_id = _resolve_thread_id(thread_input, cwd=cwd or sess.cwd)
    # Verify access before mutating local state.
    status_info = thread_status(
        canonical_id,
        source=sess.source,
        external_id=sess.external_id,
        cwd=cwd or sess.cwd,
    )
    start_seq = extract_next_sequence(status_info)

    update_session(sess.session_key, lambda s: setattr(s, "mode", "paused"))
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
        s.ended = False
        s.thread_id = canonical_id
        s.share_link = thread_input
        s.next_sequence = start_seq
        s.active_turn_seq = None
        s.fenced_turns = []
        s.superseded_turns = []
        s.idle_emitted_turns = []
        s.mounted_dir = None
        s.checkouts = []
        s.last_error = None
        s.reload_required = False

    update_session(sess.session_key, _switch_to_joined)
    _ensure_bridge_and_wait(sess.session_key, wait_seconds=1.0)

    # Wait up to 15s for thread mount's ready line.
    deadline = time.time() + 15.0
    latest = load_session(sess.session_key) or sess
    while time.time() < deadline:
        latest = load_session(sess.session_key) or latest
        if latest.mounted_dir or latest.last_error:
            break
        time.sleep(0.15)

    if latest.thread_id:
        registry_register_participant(
            latest.thread_id,
            source=latest.source,
            producer_name=latest.producer_name,
            external_id=latest.external_id,
            session_key=latest.session_key,
            cwd=latest.cwd or cwd,
        )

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
    update_session(
        sess.session_key,
        lambda s: (setattr(s, "mode", "paused"), setattr(s, "active_turn_seq", None)),
    )
    stop_bridge(sess.session_key, wait_seconds=10.0)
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
    update_session(sess.session_key, lambda s: setattr(s, "mode", "paused"))
    stop_bridge(sess.session_key, wait_seconds=10.0)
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
    update_session(sess.session_key, lambda s: (setattr(s, "mode", "recorded"), setattr(s, "ended", False)))
    pid = _ensure_bridge_and_wait(sess.session_key, wait_seconds=1.0)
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
    sess = _resolve_session_from_args(args)
    source, producer_name = _default_identity(args, sess)
    if sess is not None:
        sess = _sync_session_producer(sess, source, producer_name)
    cwd = args.get("cwd")
    thread_arg = args.get("thread")
    if thread_arg:
        thread_ref = _resolve_thread_id(_validate_nonempty_str(thread_arg, "thread"), cwd=cwd)
        ext_id = sess.external_id if sess else f"{source}-{int(time.time())}"
        res = append_direct_message(
            thread_ref,
            source=source,
            external_id=ext_id,
            producer_name=producer_name,
            text=message,
            role=role,
            cwd=cwd,
        )
        if sess is not None and sess.thread_id == thread_ref:
            next_val = int(res["next_sequence"])
            update_session(
                sess.session_key,
                lambda s: setattr(s, "next_sequence", max(int(s.next_sequence), next_val)),
            )
        return {
            "thread_id": thread_ref,
            "sequence": res["sequence"],
            "turn_sequence": res["turn_sequence"],
            "receipt": res["receipt"],
        }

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


def _resolve_target_thread(args: Dict[str, Any]) -> Tuple[str, Optional[SessionState], Optional[str]]:
    sess = _resolve_session_from_args(args)
    cwd = args.get("cwd") or (sess.cwd if sess else None)
    explicit = args.get("thread")
    if explicit is not None:
        thread_id = _resolve_thread_id(_validate_nonempty_str(explicit, "thread"), cwd=cwd)
        return thread_id, sess, cwd
    if sess is not None and sess.thread_id:
        return sess.thread_id, sess, cwd
    raise DeltaError("No active thread in session; provide 'thread' or join/start recording first.")


def handle_list_thread_participants(args: Dict[str, Any]) -> Any:
    thread_id, _, _ = _resolve_target_thread(args)
    doc = list_participants(thread_id)
    return {
        **doc,
        "roster_summary": format_roster_context(thread_id),
    }


def handle_register_participant(args: Dict[str, Any]) -> Any:
    thread_id, sess, cwd = _resolve_target_thread(args)
    source, producer_name = _default_identity(args, sess)
    handle_arg = args.get("handle")
    handle = _validate_nonempty_str(handle_arg, "handle") if handle_arg is not None else None
    model_arg = args.get("model")
    model = _validate_nonempty_str(model_arg, "model") if model_arg is not None else None
    aliases_arg = args.get("aliases")
    aliases: Optional[List[str]] = None
    if aliases_arg is not None:
        if not isinstance(aliases_arg, list) or not all(isinstance(a, str) and a.strip() for a in aliases_arg):
            raise DeltaError("'aliases' must be an array of non-empty strings.")
        aliases = [a.strip() for a in aliases_arg]
    ext_id = str(args.get("session_id") or (sess.external_id if sess else "") or "")
    participant = registry_register_participant(
        thread_id,
        source=source,
        producer_name=producer_name,
        external_id=ext_id,
        session_key=sess.session_key if sess else None,
        cwd=cwd,
        model=model,
        handle=handle,
        aliases=aliases,
    )
    return {
        "thread_id": thread_id,
        "participant": participant,
        "roster_summary": format_roster_context(thread_id),
    }


def handle_ping_agent(args: Dict[str, Any]) -> Any:
    target = _validate_nonempty_str(args.get("target"), "target").lstrip("@").strip().lower()
    message = _validate_nonempty_str(args.get("message"), "message")
    wake_now = _validate_bool(args.get("wake_now", True), "wake_now")
    wait_for_reply = _validate_bool(args.get("wait", False), "wait")
    thread_id, sess, cwd = _resolve_target_thread(args)
    sender_source, sender_producer = _default_identity(args, sess)
    sender_handle = default_handle_for_source(sender_source)

    participant = get_participant(thread_id, target)
    canonical_target = str(participant.get("handle") or target) if participant else target
    hop, _ = extract_ping_meta(message)
    mention_token = f"@{canonical_target}"
    body = message if re.search(rf"(?i)(?<![\w.-]){re.escape(mention_token)}\b", message) else f"{mention_token} {message}"

    if canonical_target == "delta" or (participant and participant.get("source") == "delta"):
        wake_res: Dict[str, Any] = {"status": "skipped", "reason": "wake_now_false"}
        if wake_now:
            wake_res = wake_participant(
                thread_id,
                canonical_target,
                sender_label=sender_producer,
                sender_handle=sender_handle,
                message_text=body,
                hop=hop,
                from_thread=sess.thread_id if sess else thread_id,
                force=True,
            )
        return {"thread_id": thread_id, "target": canonical_target, "wake": wake_res}

    marked_body = f"{body.rstrip()}\n\n{format_ping_marker(hop, sender_handle)}"
    ext_id = sess.external_id if sess else f"{sender_source}-ping-{int(time.time())}"
    msg_id = f"{sender_source}:ping:{int(time.time() * 1000)}"
    res = append_direct_message(
        thread_id,
        source=sender_source,
        external_id=ext_id,
        producer_name=sender_producer,
        text=marked_body,
        role="agent",
        message_id=msg_id,
        cwd=cwd,
    )
    seq = int(res["sequence"])
    if sess is not None and sess.thread_id == thread_id:
        next_val = int(res["next_sequence"])
        update_session(
            sess.session_key,
            lambda s: setattr(s, "next_sequence", max(int(s.next_sequence), next_val)),
        )

    wake_res = {"status": "posted_only", "handle": canonical_target}
    if wake_now and participant is not None:
        if not wait_for_reply and participant.get("wake_capable"):
            if sender_handle == canonical_target:
                wake_res = {"status": "skipped", "handle": canonical_target, "reason": "self_mention"}
            else:
                claimed, reason = claim_wake_dispatch(
                    thread_id,
                    msg_id,
                    canonical_target,
                    hop=hop,
                    require_auto_wake=False,
                )
                if not claimed:
                    wake_res = {"status": "skipped", "handle": canonical_target, "reason": reason}
                else:
                    reg = list_participants(thread_id)
                    from_tid = sess.thread_id if sess else thread_id

                    def _bg_wake() -> None:
                        try:
                            wake_participant(
                                thread_id,
                                canonical_target,
                                sender_label=sender_producer,
                                sender_handle=sender_handle,
                                message_text=body,
                                message_id=msg_id,
                                hop=hop,
                                from_thread=from_tid,
                                force=True,
                            )
                        except Exception:
                            pass

                    threading.Thread(target=_bg_wake, daemon=True).start()
                    wake_res = {
                        "status": "wake_started",
                        "handle": canonical_target,
                        "hop": hop + 1,
                        "wake_mode": str(reg.get("wake_mode") or "read_only"),
                        "max_hops": int(reg.get("max_hops") or DEFAULT_MAX_HOPS),
                    }
        else:
            wake_res = wake_participant(
                thread_id,
                canonical_target,
                sender_label=sender_producer,
                sender_handle=sender_handle,
                message_text=body,
                message_id=msg_id,
                hop=hop,
                from_thread=sess.thread_id if sess else thread_id,
                require_auto_wake=False,
            )
    elif wake_now and participant is None:
        wake_res = {
            "status": "not_registered",
            "handle": canonical_target,
            "reason": f"@{canonical_target} is not registered in thread {thread_id}; posted message into thread.",
        }
    return {
        "thread_id": thread_id,
        "target": canonical_target,
        "posted_sequence": seq,
        "wake": wake_res,
    }


def handle_configure_auto_wake(args: Dict[str, Any]) -> Any:
    thread_id, _, _ = _resolve_target_thread(args)
    auto_wake = _validate_bool(args["auto_wake"], "auto_wake") if "auto_wake" in args and args["auto_wake"] is not None else None
    wake_mode = _validate_nonempty_str(args["wake_mode"], "wake_mode") if "wake_mode" in args and args["wake_mode"] is not None else None
    max_hops = _validate_int(args["max_hops"], "max_hops", minimum=1, maximum=10) if "max_hops" in args and args["max_hops"] is not None else None
    return update_thread_wake_settings(
        thread_id,
        auto_wake=auto_wake,
        wake_mode=wake_mode,
        max_hops=max_hops,
    )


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
                "locate_messages": {
                    "type": "boolean",
                    "default": True,
                    "description": "Attach matching message_number and snippets to top search hits.",
                },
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
        "name": "get_thread_prose",
        "description": (
            "Read a thread's conversation prose or review comments without tool-call bloat "
            "(uses --format prose or --format comments). Supports first/last or tail filtering."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "thread": {"type": "string"},
                "format": {"type": "string", "enum": ["prose", "comments"], "default": "prose"},
                "first": {"type": "integer", "minimum": 1},
                "last": {"type": "integer", "minimum": 1},
                "tail": {"type": "integer", "minimum": 1, "maximum": 5000},
                "max_chars": {"type": "integer", "default": 40000, "minimum": 0, "maximum": 850000},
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
        "name": "start_recording",
        "description": "Activate Delta thread recording for the current manual/unattached session (private or organization visibility) and flush any local turns so far.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "visibility": {"type": "string", "enum": ["private", "organization"], "default": "private"},
                "source": {"type": "string"},
                **_session_props(),
            },
            "additionalProperties": False,
        },
        "annotations": WRITE_ANNOTATIONS,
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
    {
        "name": "list_thread_participants",
        "description": "List agents participating in a Delta thread with stable handles, live/previous models, and wake capability.",
        "inputSchema": {
            "type": "object",
            "properties": {"thread": {"type": "string"}, **_session_props()},
            "additionalProperties": False,
        },
        "annotations": READ_ONLY_ANNOTATIONS,
    },
    {
        "name": "register_participant",
        "description": "Register or update an agent participant profile (stable handle, current model, aliases) in a Delta thread.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "thread": {"type": "string"},
                "handle": {"type": "string"},
                "aliases": {"type": "array", "items": {"type": "string"}},
                "model": {"type": "string"},
                "source": {"type": "string"},
                "producer_name": {"type": "string"},
                **_session_props(),
            },
            "additionalProperties": False,
        },
        "annotations": WRITE_ANNOTATIONS,
    },
    {
        "name": "ping_agent",
        "description": "Mention another registered agent (@antigravity, @codex, @zed, @delta, etc.) in the Delta thread and wake its harness when supported.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "target": {"type": "string"},
                "message": {"type": "string"},
                "thread": {"type": "string"},
                "wake_now": {"type": "boolean", "default": True},
                "wait": {"type": "boolean", "default": False},
                "source": {"type": "string"},
                "producer_name": {"type": "string"},
                **_session_props(),
            },
            "required": ["target", "message"],
            "additionalProperties": False,
        },
        "annotations": WRITE_ANNOTATIONS,
    },
    {
        "name": "configure_auto_wake",
        "description": "Configure per-thread @mention auto-wake behavior (auto_wake on/off, read_only vs worktree_edit permission mode, and max_hops loop guard).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "thread": {"type": "string"},
                "auto_wake": {"type": "boolean"},
                "wake_mode": {"type": "string", "enum": ["read_only", "worktree_edit"]},
                "max_hops": {"type": "integer", "minimum": 1, "maximum": 10},
                **_session_props(),
            },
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
    "get_thread_prose": handle_get_thread_prose,
    "get_thread_tree": handle_get_thread_tree,
    "ask_threads": handle_ask_threads,
    "sync_threads": handle_sync_threads,
    "recording_status": handle_recording_status,
    "start_recording": handle_start_recording,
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
    "list_thread_participants": handle_list_thread_participants,
    "register_participant": handle_register_participant,
    "ping_agent": handle_ping_agent,
    "configure_auto_wake": handle_configure_auto_wake,
}


PROMPTS: List[Dict[str, Any]] = [
    {
        "name": "delta",
        "description": "Open the Delta action menu: join an existing thread, share this session, message another thread, or inspect status.",
        "arguments": [],
    },
    {
        "name": "delta-join",
        "description": "Join an existing Delta thread by URL, thread ID, or search query and pick up work there.",
        "arguments": [
            {
                "name": "thread",
                "description": "Delta share URL, thread ID, or search keywords (optional).",
                "required": False,
            }
        ],
    },
    {
        "name": "delta-share",
        "description": "Start recording/sharing the current session to Delta and return its link.",
        "arguments": [
            {
                "name": "emails",
                "description": "Optional comma-separated emails to invite instead of sharing org-wide.",
                "required": False,
            }
        ],
    },
]


def _render_prompt(name: str, arguments: Dict[str, Any]) -> Dict[str, Any]:
    if name == "delta":
        text = (
            "Check `recording_status` for the current session (passing `session_id` if known or `cwd`), "
            "list recent threads with `list_threads(limit=10)`, and ask the user whether they want to:\n"
            "1. Join an existing thread (`/delta-join`)\n"
            "2. Start recording / share this session (`/delta-share`)\n"
            "3. Post or send a message to another thread (`post_thread_update` / `send_to_thread`)\n"
            "4. Configure repo policy (`setup_repo`: manual, private, or team)\n"
            "Wait for their choice unless they already specified an action."
        )
        return {"description": PROMPTS[0]["description"], "messages": [{"role": "user", "content": {"type": "text", "text": text}}]}
    if name == "delta-join":
        target = str(arguments.get("thread") or "").strip()
        if target:
            text = (
                f"Join Delta thread `{target}`:\n"
                "1. If it is not a URL or thread ID, locate the thread with `search_threads` or `list_threads`.\n"
                "2. Call `join_thread` with `thread`, `session_id` (if known), and `cwd`.\n"
                "3. Call `get_thread_summary` and `get_thread_messages(tail=10)`.\n"
                "4. Verify git status inside `mounted_directory` if mounted, and summarize where the thread left off."
            )
        else:
            text = (
                "Call `list_threads(limit=10)` and show the user the most recent threads so they can pick one to join "
                "with `join_thread`."
            )
        return {"description": PROMPTS[1]["description"], "messages": [{"role": "user", "content": {"type": "text", "text": text}}]}
    if name == "delta-share":
        emails_raw = str(arguments.get("emails") or "").strip()
        if emails_raw:
            text = (
                f"Invite `{emails_raw}` to the current session's Delta thread using `invite_to_thread` "
                "(which activates recording privately if not started yet), then return the thread ID / URL."
            )
        else:
            text = (
                "Share the current session to Delta using `share_thread` (passing `session_id` if known or `cwd`) "
                "and return the resulting share URL."
            )
        return {"description": PROMPTS[2]["description"], "messages": [{"role": "user", "content": {"type": "text", "text": text}}]}
    raise DeltaError(f"Unknown prompt: {name!r}")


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
        global _CLIENT_INFO_NAME
        client_info = params.get("clientInfo")
        if isinstance(client_info, dict) and isinstance(client_info.get("name"), str) and client_info["name"].strip():
            _CLIENT_INFO_NAME = client_info["name"].strip()
        else:
            _CLIENT_INFO_NAME = None
        client_proto = params.get("protocolVersion")
        protocol_version = (
            client_proto if isinstance(client_proto, str) and client_proto else DEFAULT_PROTOCOL_VERSION
        )
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": protocol_version,
                "capabilities": {"tools": {}, "prompts": {}},
                "serverInfo": {"name": SERVER_NAME, "version": SERVER_VERSION},
            },
        }

    if method == "ping":
        return {"jsonrpc": "2.0", "id": req_id, "result": {}}

    if method == "tools/list":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": TOOLS}}

    if method == "prompts/list":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"prompts": PROMPTS}}

    if method == "prompts/get":
        prompt_name = params.get("name")
        prompt_args = params.get("arguments")
        if prompt_args is None:
            prompt_args = {}
        elif not isinstance(prompt_args, dict):
            return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32602, "message": "Invalid prompt arguments: expected object."}}
        if not isinstance(prompt_name, str):
            return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32602, "message": "Missing prompt name."}}
        try:
            return {"jsonrpc": "2.0", "id": req_id, "result": _render_prompt(prompt_name, prompt_args)}
        except DeltaError as exc:
            return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32602, "message": str(exc)}}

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
