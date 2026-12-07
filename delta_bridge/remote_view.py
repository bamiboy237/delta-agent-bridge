"""Delta `thread watch` consumer, RemoteView state, SHA-256 ledger, and inbox rendering."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from . import DEFAULT_INBOUND_BUDGET_CHARS
from .compaction import (
    build_snapshot_digest,
    compact_tool_burst,
    format_remote_comment,
    format_remote_message,
)
from .state import append_inbox_entry, atomic_write_json, read_json, session_dir_for

OMITTED_MARKER = "omitted"


def _fingerprint(obj: Any) -> str:
    encoded = json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()[:16]


def item_fingerprint(item: Dict[str, Any]) -> str:
    return _fingerprint({"kind": item.get("kind"), "content": item.get("content")})


def comment_fingerprint(comment: Dict[str, Any], target: Optional[Dict[str, Any]]) -> str:
    shown_target = target
    if isinstance(target, dict) and target.get("kind") == "transcript":
        shown_target = dict(target)
        shown_target["item_id"] = None
    return _fingerprint(
        {
            "text": comment.get("text"),
            "target": shown_target,
            "chain": comment.get("chain"),
            "routed_to": comment.get("routed_to"),
        }
    )


def load_ledger(session_key: str, thread_id: str) -> Dict[str, Any]:
    path = session_dir_for(session_key) / "ledger.json"
    raw = read_json(path, None)
    if isinstance(raw, dict) and raw.get("thread") == thread_id and isinstance(raw.get("items"), dict):
        return raw
    return {"thread": thread_id, "items": {}}


def save_ledger(session_key: str, ledger: Dict[str, Any]) -> None:
    path = session_dir_for(session_key) / "ledger.json"
    atomic_write_json(path, ledger)


def _ordered_items(items_by_id: Dict[str, Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Order items respecting `after_id` links while preserving arrival order as fallback."""
    if not items_by_id:
        return []
    children: Dict[Optional[str], List[Dict[str, Any]]] = {}
    for item in items_by_id.values():
        after = item.get("after_id")
        if after is not None and after not in items_by_id:
            after = None
        children.setdefault(after, []).append(item)

    ordered: List[Dict[str, Any]] = []
    visited = set()

    def walk(parent_id: Optional[str]) -> None:
        for node in children.get(parent_id, []):
            nid = str(node.get("id"))
            if nid in visited:
                continue
            visited.add(nid)
            ordered.append(node)
            walk(nid)

    walk(None)
    for item in items_by_id.values():
        nid = str(item.get("id"))
        if nid not in visited:
            visited.add(nid)
            ordered.append(item)
    return ordered


class RemoteView:
    """Maintains a watched Delta thread's snapshot + live updates with SHA-256 dedup."""

    def __init__(
        self,
        session_key: str,
        thread_id: str,
        *,
        budget_chars: int = DEFAULT_INBOUND_BUDGET_CHARS,
    ) -> None:
        self.session_key = session_key
        self.thread_id = thread_id
        self.budget_chars = budget_chars
        self.ledger = load_ledger(session_key, thread_id)
        self.items: Dict[str, Dict[str, Any]] = {}
        self.comments: Dict[str, Dict[str, Any]] = {}
        self.snapshot_done = False
        self.unsettled_items: List[str] = []
        self.unsettled_comments: List[str] = []
        self.removed_items: Dict[str, Optional[Dict[str, Any]]] = {}
        self.removed_comments: Dict[str, Optional[Dict[str, Any]]] = {}
        self.superseded_turns: List[int] = []
        self.worktrees_changed = False
        self.last_live_items: List[Dict[str, Any]] = []

    def reset(self) -> None:
        self.items.clear()
        self.comments.clear()
        self.snapshot_done = False
        self.unsettled_items.clear()
        self.unsettled_comments.clear()
        self.last_live_items.clear()
        self.removed_items.clear()
        self.removed_comments.clear()

    def handle_frame(self, frame: Dict[str, Any]) -> Dict[str, Any]:
        """Process one JSON frame from `delta --json thread watch`."""
        event = frame.get("type") or frame.get("event")
        result: Dict[str, Any] = {"superseded_turn": None, "worktrees_changed": False, "flush_inbox": False}

        if event == "ready":
            self.reset()
            return result

        if event == "item" and isinstance(frame.get("item"), dict):
            item = frame["item"]
            iid = str(item.get("id") or "")
            if iid:
                self.removed_items.pop(iid, None)
                self.items[iid] = item
                if self.snapshot_done and not item.get("open"):
                    if iid not in self.unsettled_items:
                        self.unsettled_items.append(iid)
                    result["flush_inbox"] = True
            return result

        if event == "item.append":
            iid = str(frame.get("id") or frame.get("item_id") or "")
            chunk = str(frame.get("text") or "")
            item = self.items.get(iid)
            if item and chunk:
                content = dict(item.get("content") or {})
                content["text"] = str(content.get("text") or "") + chunk
                updated = dict(item)
                updated["content"] = content
                self.items[iid] = updated
                if self.snapshot_done and not updated.get("open"):
                    if iid not in self.unsettled_items:
                        self.unsettled_items.append(iid)
                    result["flush_inbox"] = True
            return result

        if event == "remove":
            iid = str(frame.get("id") or frame.get("item_id") or "")
            if iid:
                last = self.items.pop(iid, None)
                self.removed_items[iid] = last
                if self.snapshot_done:
                    result["flush_inbox"] = True
            return result

        if event == "comment" and isinstance(frame.get("comment"), dict):
            comment = frame["comment"]
            cid = str(comment.get("id") or "")
            if cid:
                self.removed_comments.pop(cid, None)
                self.comments[cid] = comment
                if self.snapshot_done:
                    if cid not in self.unsettled_comments:
                        self.unsettled_comments.append(cid)
                    result["flush_inbox"] = True
            return result

        if event == "comment.remove":
            cid = str(frame.get("id") or frame.get("comment_id") or "")
            if cid:
                last = self.comments.pop(cid, None)
                self.removed_comments[cid] = last
                if self.snapshot_done:
                    result["flush_inbox"] = True
            return result

        if event == "live":
            self.snapshot_done = True
            result["flush_inbox"] = True
            return result

        if event == "worktrees":
            self.worktrees_changed = True
            result["worktrees_changed"] = True
            return result

        if event == "producer.turn":
            turn_obj = frame.get("turn") if isinstance(frame.get("turn"), dict) else frame
            state_val = turn_obj.get("state") or frame.get("state")
            turn_seq = turn_obj.get("turn_sequence") or frame.get("turn_sequence")
            if state_val == "superseded" and isinstance(turn_seq, int):
                if turn_seq not in self.superseded_turns:
                    self.superseded_turns.append(turn_seq)
                result["superseded_turn"] = turn_seq
            return result

        # Ignore unknown event types / presence / turn / children safely.
        return result

    def _comment_target(self, comment: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        chain = comment.get("chain")
        if chain == comment.get("id") or not chain:
            t = comment.get("target")
            return t if isinstance(t, dict) else None
        root = self.comments.get(str(chain))
        if root and isinstance(root.get("target"), dict):
            return root["target"]
        return None

    def _comment_parent(self, comment: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        after_id = comment.get("after_id")
        if not after_id:
            return None
        return self.comments.get(str(after_id))

    def flush_to_inbox(self) -> int:
        """Compute unseen/changed/removed rows, append to `inbox.jsonl`, and persist ledger."""
        self.last_live_items.clear()
        if not self.snapshot_done:
            return 0
        ledger_items: Dict[str, str] = self.ledger.setdefault("items", {})
        written = 0

        if not self.unsettled_items and not self.unsettled_comments and not self.removed_items and not self.removed_comments:
            # Snapshot reconciliation pass (runs on `live`).
            entries: List[Dict[str, Any]] = []
            pending_tools: List[Dict[str, Any]] = []
            pending_fingerprints: Dict[str, str] = {}

            def flush_tools() -> None:
                nonlocal pending_tools
                if not pending_tools:
                    return
                model_line, user_md = compact_tool_burst(pending_tools)
                if model_line:
                    entries.append(
                        {
                            "kind": "tool_burst",
                            "ids": [str(t.get("id")) for t in pending_tools],
                            "model": model_line,
                            "user": user_md,
                        }
                    )
                pending_tools = []

            for item in _ordered_items(self.items):
                iid = str(item.get("id") or "")
                if not iid or item.get("open"):
                    continue
                fp = item_fingerprint(item)
                known = ledger_items.get(iid)
                if known == OMITTED_MARKER or known == fp:
                    continue
                if item.get("kind") == "tool_call":
                    pending_tools.append(item)
                    pending_fingerprints[iid] = fp
                    continue
                flush_tools()
                formatted = format_remote_message(item, self.thread_id)
                if formatted is None:
                    ledger_items[iid] = fp
                    continue
                model_line, user_md = formatted
                pending_fingerprints[iid] = fp
                entries.append({"kind": "message", "id": iid, "model": model_line, "user": user_md})
            flush_tools()

            for cid, comment in self.comments.items():
                key = f"comment:{cid}"
                target = self._comment_target(comment)
                fp = comment_fingerprint(comment, target)
                known = ledger_items.get(key)
                if known == OMITTED_MARKER or known == fp:
                    continue
                formatted = format_remote_comment(comment, target=target, parent=self._comment_parent(comment))
                if formatted is None:
                    ledger_items[key] = fp
                    continue
                model_line, user_md = formatted
                pending_fingerprints[key] = fp
                entries.append({"kind": "comment", "id": key, "model": model_line, "user": user_md})

            if entries:
                rows, covered_ids = build_snapshot_digest(
                    entries,
                    self.thread_id,
                    budget_chars=self.budget_chars,
                )
                for row in rows:
                    append_inbox_entry(
                        self.session_key,
                        {"type": "remote_item", "model": row["model"], "user_markdown": row["user"]},
                    )
                    written += 1
                for eid in covered_ids:
                    if eid in pending_fingerprints:
                        ledger_items[eid] = pending_fingerprints[eid]
                    else:
                        ledger_items[eid] = OMITTED_MARKER
                save_ledger(self.session_key, self.ledger)
            return written

        # Incremental live updates after `live`.
        live_tools: List[Dict[str, Any]] = []
        for iid in self.unsettled_items:
            item = self.items.get(iid)
            if not item or item.get("open"):
                continue
            fp = item_fingerprint(item)
            if ledger_items.get(iid) == fp:
                continue
            if item.get("kind") == "tool_call":
                live_tools.append(item)
                ledger_items[iid] = fp
                continue
            if live_tools:
                model_line, user_md = compact_tool_burst(live_tools)
                if model_line:
                    append_inbox_entry(
                        self.session_key,
                        {"type": "remote_item", "model": model_line, "user_markdown": user_md},
                    )
                    written += 1
                live_tools = []
            formatted = format_remote_message(item, self.thread_id)
            ledger_items[iid] = fp
            if formatted is not None:
                append_inbox_entry(
                    self.session_key,
                    {"type": "remote_item", "model": formatted[0], "user_markdown": formatted[1]},
                )
                self.last_live_items.append(item)
                written += 1
        if live_tools:
            model_line, user_md = compact_tool_burst(live_tools)
            if model_line:
                append_inbox_entry(
                    self.session_key,
                    {"type": "remote_item", "model": model_line, "user_markdown": user_md},
                )
                written += 1
        self.unsettled_items.clear()

        for cid in self.unsettled_comments:
            comment = self.comments.get(cid)
            if not comment:
                continue
            key = f"comment:{cid}"
            target = self._comment_target(comment)
            fp = comment_fingerprint(comment, target)
            if ledger_items.get(key) == fp:
                continue
            formatted = format_remote_comment(comment, target=target, parent=self._comment_parent(comment))
            ledger_items[key] = fp
            if formatted is not None:
                append_inbox_entry(
                    self.session_key,
                    {"type": "remote_item", "model": formatted[0], "user_markdown": formatted[1]},
                )
                written += 1
        self.unsettled_comments.clear()

        for iid, _last in list(self.removed_items.items()):
            known = ledger_items.pop(iid, None)
            if known and known != OMITTED_MARKER:
                append_inbox_entry(
                    self.session_key,
                    {
                        "type": "remote_item",
                        "model": f"[Delta] An earlier item (item {iid}) was removed from the shared thread; disregard it.",
                        "user_markdown": f"*(Delta item `{iid}` was removed from the thread)*",
                    },
                )
                written += 1
        self.removed_items.clear()

        for cid, _last in list(self.removed_comments.items()):
            key = f"comment:{cid}"
            known = ledger_items.pop(key, None)
            if known and known != OMITTED_MARKER:
                append_inbox_entry(
                    self.session_key,
                    {
                        "type": "remote_item",
                        "model": f"[Delta] An earlier comment (comment {cid}) was withdrawn; disregard it.",
                        "user_markdown": f"*(Delta comment `{cid}` was withdrawn)*",
                    },
                )
                written += 1
        self.removed_comments.clear()

        if written:
            save_ledger(self.session_key, self.ledger)
        return written
