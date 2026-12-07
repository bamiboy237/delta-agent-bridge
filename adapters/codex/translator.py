"""Incremental OpenAI Codex CLI JSONL session log to ACP v2 translator."""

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

_DELTA_ECHO_MARKER = "<!-- delta-remote-item -->"
_IMAGE_WRAPPER = re.compile(
    r'^<image name=(\[Image #\d+\])\s+path="[^"\r\n]*"\s*>\s*</image>\s*',
    re.MULTILINE,
)


def normalize_codex_user_message(text: str) -> str:
    labels = _IMAGE_WRAPPER.findall(text)
    if labels:
        text = _IMAGE_WRAPPER.sub("", text).strip()
        missing_labels = [label for label in dict.fromkeys(labels) if label not in text]
        text = "\n".join([*missing_labels, text]).strip()
    return normalize_user_message(text)


def _is_codex_framing_message(text: str) -> bool:
    """Detect Codex-injected AGENTS.md instructions and environment preambles."""
    stripped = text.lstrip()
    if stripped.startswith("# AGENTS.md instructions for "):
        return True
    for tag in (
        "<environment_context>",
        "<permissions instructions>",
        "<collaboration_mode>",
        "<turn_aborted>",
        "<INSTRUCTIONS>",
    ):
        if stripped.startswith(tag):
            return True
    if "<INSTRUCTIONS>" in stripped and "</INSTRUCTIONS>" in stripped:
        return True
    return False


def _extract_content_text(content: Any) -> str:
    if isinstance(content, str):
        return content.strip()
    if not isinstance(content, list):
        return ""
    parts: List[str] = []
    for block in content:
        if isinstance(block, str):
            parts.append(block)
        elif isinstance(block, dict):
            btype = str(block.get("type") or "")
            if btype in ("text", "input_text", "output_text", "summary_text") and isinstance(block.get("text"), str):
                parts.append(block["text"])
    return "\n".join(p for p in parts if p.strip()).strip()


def _codex_tool_info(name: str, raw_input: Any, *, root: Optional[str] = None) -> Tuple[str, str]:
    inp = raw_input if isinstance(raw_input, dict) else {}
    lowered = name.lower()
    if lowered in ("shell", "bash", "exec_command", "local_shell", "run_command"):
        cmd = inp.get("command") or inp.get("cmd")
        if isinstance(cmd, list):
            cmd = " ".join(str(x) for x in cmd)
        return (str(cmd) if cmd else "Terminal"), "execute"
    if lowered in ("read_file", "read", "cat"):
        path = inp.get("path") or inp.get("file_path") or "file"
        return f"Read {relative_path(str(path), root)}", "read"
    if lowered in ("apply_patch", "edit_file", "write_file", "edit", "write"):
        path = inp.get("path") or inp.get("file_path") or ""
        return f"{name} {relative_path(str(path), root)}".strip(), "edit"
    if lowered in ("grep", "glob", "search", "find"):
        pat = inp.get("pattern") or inp.get("query") or ""
        return f"{name} {pat}".strip(), "search"
    return name or "Tool", "other"


def translate_codex_delta(
    transcript_path: str,
    cursor: Dict[str, Any],
    *,
    global_cfg: Dict[str, Any],
    repo_root: Optional[str] = None,
    title_already_sent: bool = False,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any], Optional[str]]:
    """Incrementally translate Codex JSONL rollout entries into ACP v2 updates."""
    path = Path(transcript_path)
    if not path.is_file():
        return [], cursor, None

    byte_offset = int(cursor.get("byte_offset") or 0)
    last_idx = int(cursor.get("last_step_index", -1))
    emitted_ids: List[str] = list(cursor.get("emitted_ids") or [])
    emitted_set = set(emitted_ids)
    call_meta: Dict[str, Dict[str, Any]] = dict(cursor.get("call_meta") or {})
    current_model: Optional[str] = cursor.get("current_model") if isinstance(cursor.get("current_model"), str) else None

    if path.stat().st_size < byte_offset:
        byte_offset = 0

    with path.open("rb") as handle:
        handle.seek(byte_offset)
        chunk = handle.read()

    if not chunk:
        return [], cursor, None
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

    for line in complete_bytes.decode("utf-8", errors="replace").splitlines():
        s = line.strip()
        if not s:
            continue
        try:
            row = json.loads(s)
        except ValueError:
            continue
        if not isinstance(row, dict):
            continue

        last_idx += 1
        row_type = str(row.get("type") or "")
        payload = row.get("payload") if isinstance(row.get("payload"), dict) else row
        ptype = str(payload.get("type") or row_type)
        role = str(payload.get("role") or "")

        if ptype in ("session_meta", "turn_context"):
            raw_model = payload.get("model")
            if not raw_model and isinstance(payload.get("info"), dict):
                raw_model = payload["info"].get("model")
            if isinstance(raw_model, str) and raw_model.strip():
                current_model = raw_model.strip()
            continue

        # User message
        if (ptype == "message" and role == "user") or ptype == "user_message" or (row_type == "user"):
            text = _extract_content_text(payload.get("content") or payload.get("message"))
            if not text or _DELTA_ECHO_MARKER in text or _is_codex_framing_message(text):
                continue
            text = normalize_codex_user_message(text)
            mid = f"codex:{last_idx}:user"
            if mid not in emitted_set:
                if not title_already_sent and discovered_title is None:
                    discovered_title = text
                    updates.append(make_session_info_update(text))
                updates.append(make_user_message(mid, text))
                emitted_set.add(mid)
                emitted_ids.append(mid)
            continue

        # Reasoning / thinking
        if ptype in ("reasoning", "agent_reasoning", "thinking"):
            text = _extract_content_text(payload.get("summary") or payload.get("content") or payload.get("text") or payload.get("message"))
            tid = f"codex:{last_idx}:thought"
            if text and tid not in emitted_set:
                thought = make_agent_thought(
                    tid,
                    text,
                    include_thinking=include_thinking,
                    max_chars=max_thinking_chars,
                    detail=detail,
                )
                if thought:
                    updates.append(thought)
                emitted_set.add(tid)
                emitted_ids.append(tid)
            continue

        # Assistant message
        if (ptype == "message" and role == "assistant") or ptype == "agent_message" or (row_type == "assistant"):
            text = _extract_content_text(payload.get("content") or payload.get("message"))
            mid = f"codex:{last_idx}:assistant"
            if text and mid not in emitted_set:
                updates.append(make_agent_message(mid, text))
                emitted_set.add(mid)
                emitted_ids.append(mid)
            continue

        # Tool / function call
        if ptype in ("function_call", "custom_tool_call", "tool_use"):
            name = str(payload.get("name") or "Tool")
            call_id = str(payload.get("call_id") or payload.get("id") or f"codex:{last_idx}:tc")
            raw_args = payload.get("arguments") if "arguments" in payload else payload.get("input")
            if isinstance(raw_args, str):
                try:
                    raw_args = json.loads(raw_args)
                except ValueError:
                    pass
            if call_id not in emitted_set:
                title, kind = _codex_tool_info(name, raw_args, root=repo_root)
                updates.append(
                    make_tool_call_start(
                        tool_call_id=call_id,
                        name=name,
                        title=title,
                        kind=kind,
                        raw_input=raw_args,
                        detail=detail,
                    )
                )
                emitted_set.add(call_id)
                emitted_ids.append(call_id)
                call_meta[call_id] = {"name": name, "args": raw_args}
            continue

        # Tool / function call output
        if ptype in ("function_call_output", "custom_tool_call_output", "tool_result"):
            call_id = str(payload.get("call_id") or payload.get("tool_use_id") or "")
            res_id = f"{call_id or last_idx}:result"
            if res_id not in emitted_set:
                meta = call_meta.pop(call_id, {"name": "Tool", "args": None})
                raw_out = payload.get("output") if "output" in payload else payload.get("content")
                is_err = bool(payload.get("is_error"))
                updates.append(
                    make_tool_call_result(
                        tool_call_id=call_id or f"codex:{last_idx}:tc",
                        name=str(meta.get("name") or "Tool"),
                        raw_input=meta.get("args"),
                        raw_output=raw_out,
                        is_error=is_err,
                        detail=detail,
                    )
                )
                emitted_set.add(res_id)
                emitted_ids.append(res_id)

    # Keep call_meta bounded.
    if len(call_meta) > 200:
        keys = list(call_meta.keys())[-200:]
        call_meta = {k: call_meta[k] for k in keys}

    new_cursor = {
        "byte_offset": new_offset,
        "last_step_index": last_idx,
        "emitted_ids": emitted_ids[-5000:],
        "call_meta": call_meta,
        "current_model": current_model,
    }
    return updates, new_cursor, discovered_title
