"""Outbound and inbound context compaction so agents never bloat each other's context."""

from __future__ import annotations

import json
import re
from typing import Any, Dict, List, Optional, Tuple

from . import DEFAULT_INBOUND_BUDGET_CHARS, DEFAULT_MAX_THINKING_CHARS

READ_SEARCH_TOOLS = {
    "read_file",
    "view_file",
    "view_file_outline",
    "view_code_item",
    "grep_search",
    "find_by_name",
    "list_dir",
    "list_directory",
    "find_path",
    "read",
    "grep",
    "glob",
}

EDIT_WRITE_TOOLS = {
    "edit_file",
    "write_file",
    "replace_file_content",
    "multi_replace_file_content",
    "edit",
    "write",
    "multiedit",
}

EXEC_TOOLS = {
    "run_command",
    "bash",
    "shell",
    "terminal",
    "command_status",
}

FULL_TOOL_OUTPUT_CAP = 64 * 1024
COMPACT_EDIT_DIFF_CAP = 4096
COMPACT_EXEC_OK_CAP = 2048
COMPACT_EXEC_ERR_CAP = 4096
INBOUND_MESSAGE_CAP = 2000
INBOUND_TOOL_ERROR_CAP = 300

INSTRUCTION_FILE_OMITTED = "Instruction file content omitted."
_INSTRUCTION_FILE_NAME = r"(?:AGENTS(?:\.override)?\.md|CLAUDE\.md|GEMINI\.md|copilot-instructions\.md|\.rules|\.cursorrules)"
_INSTRUCTION_FILE_REFERENCE = re.compile(
    rf"(?<![\w.-]){_INSTRUCTION_FILE_NAME}(?![\w.-])", re.IGNORECASE
)
_INSTRUCTION_OUTPUT_HEADER = re.compile(
    rf"# AGENTS\.md instructions for |"
    rf"(?:^|\n|\\n)(?:==> [^\n]*{_INSTRUCTION_FILE_NAME} <==|"
    rf"[^\n]*?{_INSTRUCTION_FILE_NAME}:\d+[:-])",
    re.IGNORECASE,
)


def _clip_tail(text: str, limit: int) -> str:
    if len(text) <= limit:
        return text
    omitted = len(text) - limit
    return f"[... {omitted} earlier chars omitted ...]\n" + text[-limit:]


def _clip_head(text: str, limit: int, note: str = "") -> str:
    if len(text) <= limit:
        return text
    omitted = len(text) - limit
    suffix = note or f"\n[... {omitted} more chars omitted ...]"
    return text[:limit] + suffix


def _stringify(val: Any) -> str:
    if val is None:
        return ""
    if isinstance(val, str):
        return val
    try:
        return json.dumps(val, ensure_ascii=False)
    except (TypeError, ValueError):
        return str(val)


def references_instruction_file(value: Any) -> bool:
    return bool(_INSTRUCTION_FILE_REFERENCE.search(_stringify(value)))


def compact_thinking(
    text: str,
    *,
    include_thinking: bool = True,
    max_chars: int = DEFAULT_MAX_THINKING_CHARS,
    detail: str = "compact",
) -> Optional[str]:
    cleaned = text.strip()
    if not cleaned or not include_thinking:
        return None
    if detail == "full":
        return _clip_head(cleaned, FULL_TOOL_OUTPUT_CAP)
    return _clip_head(cleaned, max(128, max_chars))


def _summarize_read_search_output(tool_name: str, raw_input: Any, output_text: str) -> str:
    lines = [line for line in output_text.splitlines() if line.strip()]
    byte_len = len(output_text.encode("utf-8"))
    inp = raw_input if isinstance(raw_input, dict) else {}
    target = (
        inp.get("Path")
        or inp.get("path")
        or inp.get("file_path")
        or inp.get("SearchPath")
        or inp.get("DirectoryPath")
        or inp.get("Query")
        or inp.get("pattern")
        or ""
    )
    label = f"{tool_name}({target})" if target else tool_name
    size_kb = max(1, (byte_len + 1023) // 1024) if byte_len else 0
    return f"{label}: {len(lines)} lines (~{size_kb} KiB); file content synced via Git worktree."


def compact_tool_call_input(
    name: str,
    raw_input: Any,
    *,
    detail: str = "compact",
) -> Any:
    """Compact tool call input for outbound Delta recording."""
    if detail == "full" or not isinstance(raw_input, dict):
        if isinstance(raw_input, str) and len(raw_input) > 4096:
            return _clip_head(raw_input, 4096)
        return raw_input

    lowered = name.lower()
    out: Dict[str, Any] = {}
    for key, val in raw_input.items():
        if lowered in EDIT_WRITE_TOOLS and key in ("CodeContent", "content", "ReplacementContent", "TargetContent"):
            s = _stringify(val)
            out[key] = _clip_head(s, 512, f"\n[... {len(s) - 512} chars ...]") if len(s) > 512 else val
        elif isinstance(val, str) and len(val) > 1024:
            out[key] = _clip_head(val, 1024)
        else:
            out[key] = val
    return out


def compact_tool_call_output(
    name: str,
    raw_input: Any,
    raw_output: Any,
    *,
    is_error: bool = False,
    detail: str = "compact",
) -> Tuple[Any, str]:
    """Return `(compacted_raw_output, concise_text_for_content_block)`."""
    text = _stringify(raw_output)
    if references_instruction_file(raw_input) or _INSTRUCTION_OUTPUT_HEADER.search(text):
        return {"summary": INSTRUCTION_FILE_OMITTED}, INSTRUCTION_FILE_OMITTED
    if detail == "full":
        clipped = _clip_head(text, FULL_TOOL_OUTPUT_CAP)
        return clipped, clipped

    lowered = name.lower()
    if not is_error and lowered in READ_SEARCH_TOOLS:
        summary = _summarize_read_search_output(name, raw_input, text)
        return {"summary": summary}, summary

    if not is_error and lowered in EDIT_WRITE_TOOLS:
        clipped = _clip_head(text, COMPACT_EDIT_DIFF_CAP)
        return clipped, clipped

    if lowered in EXEC_TOOLS:
        cap = COMPACT_EXEC_ERR_CAP if is_error else COMPACT_EXEC_OK_CAP
        clipped = _clip_tail(text, cap)
        return clipped, clipped

    cap = COMPACT_EXEC_ERR_CAP if is_error else COMPACT_EXEC_OK_CAP
    clipped = _clip_head(text, cap)
    return clipped, clipped


# ---------------------------------------------------------------------------
# Inbound compaction (Delta -> Host Agent)
# ---------------------------------------------------------------------------

def _clean_text(text: str) -> str:
    return re.sub(r"[\x00-\x08\x0b-\x1f\x7f-\x9f]", "", text.replace("\r\n", "\n")).strip()


def _item_author(item: Dict[str, Any]) -> str:
    author = item.get("author")
    if isinstance(author, dict):
        name = _clean_text(str(author.get("name") or ""))
        if name:
            return name
    kind = item.get("kind")
    return "Someone in Delta" if kind == "user_message" else "Delta agent"


def _tool_short_summary(item: Dict[str, Any]) -> Tuple[str, str, Optional[str]]:
    """Extract `(category, target_label, error_snippet)` from a remote tool_call item."""
    content = item.get("content") if isinstance(item.get("content"), dict) else {}
    title = _clean_text(str(content.get("title") or content.get("name") or "tool"))
    kind = str(content.get("kind") or "other").lower()
    status = str(content.get("status") or "completed").lower()
    raw_input = content.get("rawInput")

    target = ""
    if isinstance(raw_input, dict):
        for field in ("file_path", "path", "Path", "TargetFile", "command", "CommandLine", "query", "pattern", "url"):
            val = raw_input.get(field)
            if isinstance(val, str) and val.strip():
                target = _clean_text(val).splitlines()[0][:80]
                break
    if not target:
        target = title[:80]

    err_snippet: Optional[str] = None
    if status in ("failed", "error"):
        raw_out = _clean_text(_stringify(content.get("rawOutput") or ""))
        if not raw_out and isinstance(content.get("content"), list):
            for entry in content["content"]:
                if isinstance(entry, dict) and entry.get("type") == "content":
                    blk = entry.get("content")
                    if isinstance(blk, dict) and isinstance(blk.get("text"), str):
                        raw_out = _clean_text(blk["text"])
                        break
        err_snippet = (raw_out[:INBOUND_TOOL_ERROR_CAP] + "...") if len(raw_out) > INBOUND_TOOL_ERROR_CAP else (raw_out or "failed")

    return kind, target, err_snippet


def compact_tool_burst(items: List[Dict[str, Any]]) -> Tuple[str, str]:
    """Collapse consecutive remote `tool_call` items into one compact line."""
    if not items:
        return "", ""
    author = _item_author(items[0])
    edits: List[str] = []
    execs: List[str] = []
    reads = 0
    searches = 0
    others: List[str] = []
    errors: List[str] = []

    for item in items:
        kind, target, err = _tool_short_summary(item)
        if kind == "edit":
            if target and target not in edits:
                edits.append(target)
        elif kind == "execute":
            if target:
                execs.append(target)
        elif kind == "read":
            reads += 1
        elif kind in ("search", "fetch"):
            searches += 1
        else:
            if target and target not in others:
                others.append(target)
        if err:
            errors.append(f"{target}: {err}")

    parts: List[str] = []
    if edits:
        shown = ", ".join(edits[:4]) + (f" (+{len(edits) - 4} more)" if len(edits) > 4 else "")
        parts.append(f"edited {shown}")
    if execs:
        shown = ", ".join(execs[:2]) + (f" (+{len(execs) - 2} more)" if len(execs) > 2 else "")
        parts.append(f"ran {shown}")
    if reads:
        parts.append(f"read {reads} file{'s' if reads != 1 else ''}")
    if searches:
        parts.append(f"{searches} search/fetch call{'s' if searches != 1 else ''}")
    if others:
        shown = ", ".join(others[:3]) + (f" (+{len(others) - 3} more)" if len(others) > 3 else "")
        parts.append(shown)

    summary = "; ".join(parts) if parts else f"{len(items)} tool call(s)"
    line = f"[Delta] {author} ran {len(items)} tool{'s' if len(items) != 1 else ''}: {summary}."
    if errors:
        line += "\n  Failures: " + " | ".join(errors[:3])
    user_md = f"**Delta ({author}):** ran {len(items)} tool{'s' if len(items) != 1 else ''} ({summary})"
    if errors:
        user_md += f"\n- Failures: {'; '.join(errors[:3])}"
    return line, user_md


def format_remote_message(item: Dict[str, Any], thread: str) -> Optional[Tuple[str, str]]:
    """Format a remote `user_message` / `agent_message` / `cross_agent_message` / event item."""
    kind = str(item.get("kind") or "")
    if kind in ("agent_thought", "unknown"):
        return None
    content = item.get("content") if isinstance(item.get("content"), dict) else {}
    raw_text = content.get("text")
    if not isinstance(raw_text, str) or not raw_text.strip():
        return None
    cleaned = _clean_text(raw_text)
    if kind in ("subthread_event", "land_result"):
        cleaned = re.split(r"\n<(?:subthread-event|review-thread-event)\b", cleaned, maxsplit=1)[0].strip()
    if not cleaned:
        return None

    author = _item_author(item)
    if len(cleaned) > INBOUND_MESSAGE_CAP:
        omitted = len(cleaned) - INBOUND_MESSAGE_CAP
        pointer = (
            f"\n[... {omitted} more chars omitted. Use `get_thread_messages` "
            f"for thread `{thread}` if you need the full text.]"
        )
        model_body = cleaned[:INBOUND_MESSAGE_CAP] + pointer
    else:
        model_body = cleaned

    label = kind.replace("_", " ")
    model_line = f"[Delta] {author} ({label}, item {item.get('id', '?')}):\n{model_body}"
    user_preview = cleaned if len(cleaned) <= 1200 else cleaned[:1200] + " ..."
    user_md = f"**{author}** *(Delta {label})*:\n{user_preview}"
    return model_line, user_md


def format_remote_comment(
    comment: Dict[str, Any],
    *,
    target: Optional[Dict[str, Any]] = None,
    parent: Optional[Dict[str, Any]] = None,
) -> Optional[Tuple[str, str]]:
    text = _clean_text(str(comment.get("text") or ""))
    if not text:
        return None
    author_obj = comment.get("author") if isinstance(comment.get("author"), dict) else {}
    author = _clean_text(str(author_obj.get("name") or "")) or (
        "Delta agent" if comment.get("agent") else "Someone in Delta"
    )
    where = ""
    if isinstance(target, dict):
        if target.get("kind") == "file":
            path = str(target.get("path") or "")
            regions = target.get("regions") if isinstance(target.get("regions"), list) else []
            if regions and isinstance(regions[0], dict) and isinstance(regions[-1], dict):
                first_line = regions[0].get("first_line")
                last_line = regions[-1].get("last_line")
                where = f" on `{path}:{first_line}-{last_line}`" if first_line and last_line else f" on `{path}`"
            elif path:
                where = f" on `{path}`"
        elif target.get("kind") == "transcript" and isinstance(target.get("quote"), str) and target["quote"].strip():
            q = _clean_text(target["quote"])[:160]
            where = f' on "{q}"'

    reply_note = ""
    if parent and isinstance(parent.get("text"), str):
        p_author = _clean_text(str((parent.get("author") or {}).get("name") or "collaborator"))
        reply_note = f" (replying to {p_author})"

    model_line = f"[Delta] {author} commented{where}{reply_note} (comment {comment.get('id', '?')}):\n{text}"
    user_md = f"**{author}** commented{where}{reply_note}: {text}"
    return model_line, user_md


def build_snapshot_digest(
    entries: List[Dict[str, Any]],
    thread: str,
    *,
    budget_chars: int = DEFAULT_INBOUND_BUDGET_CHARS,
    recent_message_target: int = 18,
) -> Tuple[List[Dict[str, str]], List[str]]:
    """
    Build a high-signal snapshot digest within `budget_chars` (default 60,000).

    `entries` is a chronological list of dicts:
      - {"kind": "message", "id": ..., "model": str, "user": str}
      - {"kind": "tool_burst", "ids": [...], "model": str, "user": str}
      - {"kind": "comment", "id": ..., "model": str, "user": str}

    Always preserves the first message (opening goal), all comments, and the most
    recent compacted items within `budget_chars`, inserting a single omitted-middle
    notice if middle items do not fit. Returns `(selected_rows, covered_ids)`.
    """
    if not entries:
        return [], []

    # Separate message #1, comments, and remaining items.
    first_msg_idx = next((i for i, e in enumerate(entries) if e["kind"] == "message"), None)
    pinned_indices = set()
    if first_msg_idx is not None:
        pinned_indices.add(first_msg_idx)
    for i, e in enumerate(entries):
        if e["kind"] == "comment":
            pinned_indices.add(i)

    used_chars = sum(len(entries[i]["model"]) for i in pinned_indices)

    # Walk backward from newest to fill up to budget_chars (always keep at least recent_message_target if fits).
    selected_indices = set(pinned_indices)
    msg_count = 0
    for i in range(len(entries) - 1, -1, -1):
        if i in selected_indices:
            if entries[i]["kind"] == "message":
                msg_count += 1
            continue
        cost = len(entries[i]["model"])
        # Always admit the newest non-pinned item if total is still reasonable, then enforce budget.
        if used_chars + cost <= budget_chars or (len(selected_indices) == len(pinned_indices) and cost <= budget_chars):
            selected_indices.add(i)
            used_chars += cost
            if entries[i]["kind"] == "message":
                msg_count += 1
            if msg_count >= recent_message_target and used_chars > budget_chars * 0.85:
                break
        else:
            break

    ordered = sorted(selected_indices)
    rows: List[Dict[str, str]] = []
    omitted_count = len(entries) - len(ordered)

    inserted_omission = False
    for idx_pos, idx in enumerate(ordered):
        if (
            omitted_count > 0
            and not inserted_omission
            and idx_pos > 0
            and idx - ordered[idx_pos - 1] > 1
        ):
            notice = (
                f"[Delta] {omitted_count} earlier middle item{'s' if omitted_count != 1 else ''} "
                f"omitted to preserve context. Use `get_thread_summary`, `ask_threads`, or "
                f"`get_thread_messages` on `{thread}` if needed."
            )
            rows.append({"model": notice, "user": f"*({omitted_count} earlier middle items omitted; available via Delta MCP)*"})
            inserted_omission = True
        rows.append({"model": entries[idx]["model"], "user": entries[idx]["user"]})

    if omitted_count > 0 and not inserted_omission:
        notice = (
            f"[Delta] {omitted_count} earlier item{'s' if omitted_count != 1 else ''} omitted. "
            f"Use `get_thread_summary`, `ask_threads`, or `get_thread_messages` on `{thread}` if needed."
        )
        rows.insert(0, {"model": notice, "user": f"*({omitted_count} earlier items omitted; available via Delta MCP)*"})

    covered_ids: List[str] = []
    for e in entries:
        if "id" in e:
            covered_ids.append(str(e["id"]))
        for eid in e.get("ids", []):
            covered_ids.append(str(eid))
    return rows, covered_ids
