"""Incremental Antigravity `transcript.jsonl` to ACP v2 translator."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from adapters.base import (
    make_agent_message,
    make_agent_thought,
    make_session_info_update,
    make_tool_call_result,
    make_tool_call_start,
    make_user_message,
    normalize_user_message,
    relative_path,
)

_USER_REQUEST_RE = re.compile(r"<USER_REQUEST>\s*(.*?)\s*</USER_REQUEST>", re.DOTALL)
_WRAPPER_BLOCK_RE = re.compile(
    r"<(?:ADDITIONAL_METADATA|USER_SETTINGS_CHANGE|SYSTEM_MESSAGE)>.*?</(?:ADDITIONAL_METADATA|USER_SETTINGS_CHANGE|SYSTEM_MESSAGE)>",
    re.DOTALL,
)
_DELTA_ECHO_MARKER = "<!-- delta-remote-item -->"


def extract_user_prompt(raw_content: str) -> str:
    """Strip Antigravity XML framing tags to recover the user's actual prompt."""
    match = _USER_REQUEST_RE.search(raw_content)
    if match:
        return match.group(1).strip()
    cleaned = _WRAPPER_BLOCK_RE.sub("", raw_content).strip()
    return cleaned


def tool_info_for_antigravity(
    name: str,
    raw_input: Any,
    *,
    root: Optional[str] = None,
) -> Tuple[str, str]:
    inp = raw_input if isinstance(raw_input, dict) else {}

    def _p(key: str) -> Optional[str]:
        val = inp.get(key)
        return relative_path(val, root) if isinstance(val, str) and val else None

    if name in ("read_file", "view_file"):
        path = _p("Path") or _p("AbsolutePath") or "file"
        start = inp.get("StartLine")
        end = inp.get("EndLine")
        rng = f" ({start}-{end})" if start is not None and end is not None else ""
        return f"Read {path}{rng}", "read"
    if name in ("edit_file", "replace_file_content", "multi_replace_file_content"):
        path = _p("Path") or _p("TargetFile") or "file"
        return f"Edit {path}", "edit"
    if name in ("write_file", "write_to_file"):
        path = _p("Path") or _p("TargetFile") or "file"
        return f"Write {path}", "edit"
    if name == "run_command":
        cmd = str(inp.get("CommandLine") or "Terminal")
        return cmd, "execute"
    if name in ("grep_search", "find_by_name", "list_dir"):
        target = _p("SearchPath") or _p("SearchDirectory") or _p("DirectoryPath") or ""
        query = str(inp.get("Query") or inp.get("Pattern") or "")
        return " ".join(p for p in [name, query, target] if p), "search"
    if name in ("search_web", "read_url_content"):
        target = str(inp.get("query") or inp.get("Url") or "")
        return f"{name} {target}".strip(), "fetch"
    if name == "invoke_subagent":
        role = str(inp.get("Role") or "Subagent")
        return f"Subagent: {role}", "think"
    return name or "Tool", "other"


def translate_transcript_delta(
    transcript_path: str,
    cursor: Dict[str, Any],
    *,
    global_cfg: Dict[str, Any],
    repo_root: Optional[str] = None,
    title_already_sent: bool = False,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any], Optional[str]]:
    """
    Read newly appended complete lines from Antigravity `transcript.jsonl`.

    Returns `(updates, updated_cursor, optional_title)`.
    """
    path = Path(transcript_path)
    if not path.is_file():
        return [], cursor, None

    byte_offset = int(cursor.get("byte_offset") or 0)
    last_step_index = int(cursor.get("last_step_index") or -1)
    emitted_ids: List[str] = list(cursor.get("emitted_ids") or [])
    emitted_set = set(emitted_ids)
    open_calls: List[Dict[str, Any]] = list(cursor.get("open_tool_calls") or [])

    file_size = path.stat().st_size
    if file_size < byte_offset:
        byte_offset = 0

    with path.open("rb") as handle:
        handle.seek(byte_offset)
        chunk = handle.read()

    if not chunk:
        return [], cursor, None

    # Only process up to the last complete newline so partial writes never fail JSON parsing.
    last_nl = chunk.rfind(b"\n")
    if last_nl < 0:
        return [], cursor, None
    complete_bytes = chunk[: last_nl + 1]
    new_offset = byte_offset + len(complete_bytes)

    detail = str(global_cfg.get("record_detail") or "compact")
    include_thinking = bool(global_cfg.get("include_thinking", True))
    max_thinking_chars = int(global_cfg.get("max_thinking_chars") or 2048)

    updates: List[Dict[str, Any]] = []
    discovered_title: Optional[str] = None

    for raw_line in complete_bytes.decode("utf-8", errors="replace").splitlines():
        s = raw_line.strip()
        if not s:
            continue
        try:
            step = json.loads(s)
        except ValueError:
            continue
        if not isinstance(step, dict):
            continue

        step_idx = step.get("step_index")
        if isinstance(step_idx, int):
            if step_idx <= last_step_index:
                continue
            last_step_index = step_idx
        else:
            step_idx = last_step_index + 1
            last_step_index = step_idx

        step_type = str(step.get("type") or "")
        source = str(step.get("source") or "")

        if step_type == "SYSTEM_MESSAGE":
            # Never re-record injected system messages or remote Delta items.
            continue

        if step_type == "USER_INPUT" and source == "USER_EXPLICIT":
            raw_content = str(step.get("content") or "")
            if _DELTA_ECHO_MARKER in raw_content:
                continue
            text = normalize_user_message(extract_user_prompt(raw_content))
            msg_id = f"ag:step-{step_idx}:user"
            if text and msg_id not in emitted_set:
                if not title_already_sent and discovered_title is None:
                    discovered_title = text
                    updates.append(make_session_info_update(text))
                updates.append(make_user_message(msg_id, text))
                emitted_set.add(msg_id)
                emitted_ids.append(msg_id)
            continue

        if step_type == "PLANNER_RESPONSE":
            thinking = step.get("thinking")
            if isinstance(thinking, str) and thinking.strip():
                t_id = f"ag:step-{step_idx}:thought"
                if t_id not in emitted_set:
                    thought_upd = make_agent_thought(
                        t_id,
                        thinking,
                        include_thinking=include_thinking,
                        max_chars=max_thinking_chars,
                        detail=detail,
                    )
                    if thought_upd:
                        updates.append(thought_upd)
                    emitted_set.add(t_id)
                    emitted_ids.append(t_id)

            content = step.get("content")
            if isinstance(content, str) and content.strip():
                m_id = f"ag:step-{step_idx}:message"
                if m_id not in emitted_set:
                    updates.append(make_agent_message(m_id, content))
                    emitted_set.add(m_id)
                    emitted_ids.append(m_id)

            tool_calls = step.get("tool_calls")
            if isinstance(tool_calls, list):
                for idx, tc in enumerate(tool_calls):
                    if not isinstance(tc, dict):
                        continue
                    tc_name = str(tc.get("name") or "Tool")
                    tc_args = tc.get("args")
                    if isinstance(tc_args, str):
                        try:
                            tc_args = json.loads(tc_args)
                        except ValueError:
                            pass
                    tc_id = str(tc.get("id") or f"ag:step-{step_idx}:tc-{idx}")
                    if tc_id in emitted_set:
                        continue
                    title, kind = tool_info_for_antigravity(tc_name, tc_args, root=repo_root)
                    updates.append(
                        make_tool_call_start(
                            tool_call_id=tc_id,
                            name=tc_name,
                            title=title,
                            kind=kind,
                            raw_input=tc_args,
                            detail=detail,
                        )
                    )
                    emitted_set.add(tc_id)
                    emitted_ids.append(tc_id)
                    open_calls.append({"id": tc_id, "name": tc_name, "args": tc_args})
            continue

        if step_type == "GENERIC" and open_calls:
            call_info = open_calls.pop(0)
            res_id = f"{call_info['id']}:result"
            if res_id not in emitted_set:
                raw_out = step.get("content")
                is_err = bool(step.get("error")) or (
                    isinstance(raw_out, str)
                    and ("Encountered error" in raw_out or "Command exited with code 1" in raw_out)
                )
                updates.append(
                    make_tool_call_result(
                        tool_call_id=call_info["id"],
                        name=call_info["name"],
                        raw_input=call_info.get("args"),
                        raw_output=raw_out,
                        is_error=is_err,
                        detail=detail,
                    )
                )
                emitted_set.add(res_id)
                emitted_ids.append(res_id)

    new_cursor = {
        "byte_offset": new_offset,
        "last_step_index": last_step_index,
        "emitted_ids": emitted_ids[-5000:],
        "open_tool_calls": open_calls[-100:],
    }
    return updates, new_cursor, discovered_title
