"""Async subagent child thread registration and parent attribution."""

from __future__ import annotations

import time
from typing import Any, Dict, Optional

from .cli import DeltaError, thread_append, thread_create
from .state import (
    SessionState,
    list_pending_children,
    lookup_child_mapping,
    mark_child_created,
    register_child_mapping,
)


def record_spawned_subagent(
    *,
    subagent_id: str,
    parent_session: SessionState,
    role: str,
    prompt: str,
) -> None:
    """Register a newly launched subagent from `PostToolUse` (never runs CLI synchronously)."""
    if not subagent_id:
        return
    register_child_mapping(
        subagent_id,
        {
            "parent_session_key": parent_session.session_key,
            "parent_external_id": parent_session.external_id,
            "parent_thread_id": parent_session.thread_id,
            "source": parent_session.source,
            "producer_name": parent_session.producer_name,
            "role": role or "Subagent",
            "prompt": prompt or "",
            "created": False,
            "child_reference": None,
        },
    )


def resolve_child_for_startup(subagent_id: str, *, wait_ms: int = 250) -> Optional[Dict[str, Any]]:
    """Wait briefly in case child `SessionStart` raced parent `PostToolUse`."""
    deadline = time.time() + (wait_ms / 1000.0)
    while True:
        mapping = lookup_child_mapping(subagent_id)
        if mapping is not None:
            return mapping
        if time.time() >= deadline:
            return None
        time.sleep(0.05)


def process_pending_children(parent_session: SessionState) -> int:
    """Create Delta child threads for any pending subagents spawned by `parent_session`."""
    if not parent_session.thread_id:
        return 0
    pending = list_pending_children(parent_session.external_id)
    created_count = 0
    for entry in pending:
        sub_id = str(entry.get("subagent_id") or "")
        if not sub_id:
            continue
        try:
            res = thread_create(
                source=parent_session.source,
                external_id=sub_id,
                parent=parent_session.thread_id,
                name=str(entry.get("role") or "Subagent"),
                shared_worktrees=True,
                cwd=parent_session.cwd,
            )
            child_ref = str(res.get("reference") or res.get("thread_id") or "")
            if not child_ref:
                continue
            prompt = str(entry.get("prompt") or "").strip()
            if prompt:
                import json

                record = {
                    "schemaVersion": 1,
                    "sequence": 1,
                    "update": {
                        "sessionUpdate": "user_message",
                        "messageId": f"subagent-{sub_id}-prompt-1",
                        "content": [{"type": "text", "text": prompt}],
                        "_meta": {
                            "delta": {
                                "sender": {"external_id": parent_session.external_id}
                            }
                        },
                    },
                }
                thread_append(
                    child_ref,
                    source=parent_session.source,
                    external_id=sub_id,
                    producer_name=parent_session.producer_name,
                    jsonl_payload=json.dumps(record, ensure_ascii=False) + "\n",
                    acknowledge="local",
                    cwd=parent_session.cwd,
                )
            mark_child_created(sub_id, child_ref)
            created_count += 1
        except DeltaError:
            continue
    return created_count
