"""Host adapter base types and shared ACP v2 record builders."""

from __future__ import annotations

import json
import os
from typing import Any, Dict, List, Optional, Protocol

from delta_bridge.compaction import (
    INSTRUCTION_FILE_OMITTED,
    compact_thinking,
    compact_tool_call_input,
    compact_tool_call_output,
    references_instruction_file,
)

_QUESTION_REPLY_START = "<send_user_message_question_reply>"
_QUESTION_REPLY_END = "</send_user_message_question_reply>"


class HostAdapter(Protocol):
    source: str
    producer_name: str

    def handle_hook(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Handle a host lifecycle hook payload and return stdout JSON."""
        ...


def relative_path(path: str, root: Optional[str]) -> str:
    if not root:
        return path
    real_root = os.path.realpath(root).rstrip(os.sep)
    if path.startswith(real_root + os.sep):
        return path[len(real_root) + 1 :]
    raw_root = root.rstrip(os.sep)
    if path.startswith(raw_root + os.sep):
        return path[len(raw_root) + 1 :]
    return path


def normalize_user_message(text: str) -> str:
    """Render a client question reply without its transport metadata."""
    envelope = text.strip()
    if not (envelope.startswith(_QUESTION_REPLY_START) and envelope.endswith(_QUESTION_REPLY_END)):
        return text

    try:
        replies = json.loads(envelope[len(_QUESTION_REPLY_START) : -len(_QUESTION_REPLY_END)])
    except ValueError:
        return "Question reply unavailable."
    if not isinstance(replies, list):
        return "Question reply unavailable."

    pairs = []
    for reply in replies:
        if not isinstance(reply, dict):
            continue
        answer = reply.get("answer")
        question = reply.get("question")
        if not isinstance(answer, str) or not answer.strip():
            continue
        if isinstance(question, str) and question.strip():
            pairs.append(f"**{question.strip()}**\n\n{answer.strip()}")
        else:
            pairs.append(answer.strip())
    return "\n\n".join(pairs) or "Question reply unavailable."


def make_user_message(message_id: str, text: str) -> Dict[str, Any]:
    return {
        "sessionUpdate": "user_message",
        "messageId": message_id,
        "content": [{"type": "text", "text": text}],
    }


def make_agent_message(message_id: str, text: str) -> Dict[str, Any]:
    return {
        "sessionUpdate": "agent_message",
        "messageId": message_id,
        "content": [{"type": "text", "text": text}],
    }


def make_agent_thought(
    message_id: str,
    text: str,
    *,
    include_thinking: bool = True,
    max_chars: int = 2048,
    detail: str = "compact",
) -> Optional[Dict[str, Any]]:
    compacted = compact_thinking(
        text,
        include_thinking=include_thinking,
        max_chars=max_chars,
        detail=detail,
    )
    if not compacted:
        return None
    return {
        "sessionUpdate": "agent_thought",
        "messageId": message_id,
        "content": [{"type": "text", "text": compacted}],
    }


def make_session_info_update(title: str) -> Dict[str, Any]:
    first_line = " ".join(title.strip().splitlines()[:1]).strip()
    if len(first_line) > 80:
        first_line = first_line[:77] + "..."
    return {
        "sessionUpdate": "session_info_update",
        "title": first_line or "Agent session",
    }


def make_state_update(state: str) -> Dict[str, Any]:
    return {
        "sessionUpdate": "state_update",
        "state": state,
    }


def make_tool_call_start(
    *,
    tool_call_id: str,
    name: str,
    title: str,
    kind: str,
    raw_input: Any,
    detail: str = "compact",
) -> Dict[str, Any]:
    omit_input = references_instruction_file(raw_input) or references_instruction_file(title)
    return {
        "sessionUpdate": "tool_call_update",
        "toolCallId": tool_call_id,
        "name": name,
        "title": "Instruction file operation" if omit_input else (" ".join(title.split()).strip() or name),
        "kind": kind,
        "status": "in_progress",
        "rawInput": None if omit_input else compact_tool_call_input(name, raw_input, detail=detail),
    }


def make_tool_call_result(
    *,
    tool_call_id: str,
    name: str,
    raw_input: Any,
    raw_output: Any,
    is_error: bool = False,
    detail: str = "compact",
    diff_content: Optional[List[Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    compacted_out, text_summary = compact_tool_call_output(
        name,
        raw_input,
        raw_output,
        is_error=is_error,
        detail=detail,
    )
    content_blocks: List[Dict[str, Any]] = []
    if text_summary:
        content_blocks.append({"type": "content", "content": {"type": "text", "text": text_summary}})
    if diff_content and text_summary != INSTRUCTION_FILE_OMITTED and not references_instruction_file(diff_content):
        content_blocks.extend(diff_content)
    return {
        "sessionUpdate": "tool_call_update",
        "toolCallId": tool_call_id,
        "status": "failed" if is_error else "completed",
        "rawOutput": compacted_out,
        "content": content_blocks,
    }
