"""Per-thread participant registry, silent model-switch tracking, and ping hop guards."""

from __future__ import annotations

import re
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from .cli import DeltaError
from .config import data_dir
from .state import locked_file, read_json, sanitize_key, atomic_write_json

DEFAULT_MAX_HOPS = 5
VALID_WAKE_MODES = ("read_only", "worktree_edit")
WAKE_CAPABLE_SOURCES = frozenset({"antigravity", "codex", "claude-code", "delta"})

_DEFAULT_HANDLES: Dict[str, str] = {
    "antigravity": "antigravity",
    "codex": "codex",
    "zed": "zed",
    "opencode": "opencode",
    "cursor": "cursor",
    "windsurf": "windsurf",
    "gemini-cli": "gemini",
    "claude-code": "claude",
    "chatgpt-dots": "dots",
    "delta": "delta",
}

_MENTION_RE = re.compile(r"(?<![\w.-])@([a-zA-Z0-9][a-zA-Z0-9_-]{0,31})")
PING_MARKER_RE = re.compile(r"<!--\s*delta-ping\s+hop=(\d+)\s+from=([a-zA-Z0-9_-]+)\s*-->")


def _clean_handle(raw: str) -> str:
    stripped = raw.lstrip("@").strip().lower()
    cleaned = re.sub(r"[^a-z0-9_-]+", "-", stripped).strip("-")
    return cleaned[:32]


def default_handle_for_source(source: str) -> str:
    low = (source or "").strip().lower()
    if low in _DEFAULT_HANDLES:
        return _DEFAULT_HANDLES[low]
    return _clean_handle(low) or "agent"


def is_source_wake_capable(source: str) -> bool:
    return (source or "").strip().lower() in WAKE_CAPABLE_SOURCES


def thread_registry_path(thread_id: str) -> Path:
    root = data_dir() / "threads"
    root.mkdir(parents=True, exist_ok=True)
    return root / f"{sanitize_key(thread_id)}.json"


def _empty_registry(thread_id: str) -> Dict[str, Any]:
    return {
        "thread_id": thread_id,
        "auto_wake": False,
        "wake_mode": "read_only",
        "max_hops": DEFAULT_MAX_HOPS,
        "participants": {},
        "handled_messages": {},
    }


def _load_unlocked(path: Path, thread_id: str) -> Dict[str, Any]:
    raw = read_json(path, None)
    if not isinstance(raw, dict):
        return _empty_registry(thread_id)
    doc = _empty_registry(thread_id)
    doc["auto_wake"] = bool(raw.get("auto_wake", False))
    mode = str(raw.get("wake_mode") or "read_only")
    doc["wake_mode"] = mode if mode in VALID_WAKE_MODES else "read_only"
    max_hops = raw.get("max_hops")
    doc["max_hops"] = max_hops if isinstance(max_hops, int) and 1 <= max_hops <= 10 else DEFAULT_MAX_HOPS
    if isinstance(raw.get("participants"), dict):
        doc["participants"] = dict(raw["participants"])
    if isinstance(raw.get("handled_messages"), dict):
        doc["handled_messages"] = dict(raw["handled_messages"])
    return doc


def register_participant(
    thread_id: str,
    *,
    source: str,
    producer_name: str,
    external_id: str = "",
    session_key: Optional[str] = None,
    cwd: Optional[str] = None,
    model: Optional[str] = None,
    handle: Optional[str] = None,
    aliases: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """Create or update a thread participant while keeping identity stable across model switches."""
    clean_thread = (thread_id or "").strip()
    if not clean_thread:
        raise DeltaError("Cannot register participant without a thread_id.")
    clean_source = (source or "").strip() or "mcp-agent"
    clean_producer = (producer_name or "").strip() or clean_source.capitalize()
    key = _clean_handle(handle) if handle and _clean_handle(handle) else default_handle_for_source(clean_source)

    path = thread_registry_path(clean_thread)
    now = time.time()
    with locked_file(path.with_suffix(".lock")):
        doc = _load_unlocked(path, clean_thread)
        participants = doc["participants"]
        existing = participants.get(key)
        entry: Dict[str, Any] = dict(existing) if isinstance(existing, dict) else {}

        alias_set = {
            _clean_handle(a)
            for a in (entry.get("aliases") or [])
            if isinstance(a, str) and _clean_handle(a)
        }
        if aliases is not None:
            alias_set.update(_clean_handle(a) for a in aliases if isinstance(a, str) and _clean_handle(a))
        else:
            default_h = default_handle_for_source(clean_source)
            producer_slug = _clean_handle(clean_producer)
            if default_h and default_h != key:
                alias_set.add(default_h)
            if producer_slug and producer_slug != key:
                alias_set.add(producer_slug)
        alias_set.discard(key)

        clean_model = model.strip() if isinstance(model, str) and model.strip() else None
        prev_current = entry.get("current_model")
        prev_previous = entry.get("previous_model")
        history = list(entry.get("model_history") or [])

        if clean_model:
            if prev_current and prev_current != clean_model:
                prev_previous = prev_current
                history.append({"model": clean_model, "changed_at": now})
                history = history[-10:]
            elif not prev_current:
                history.append({"model": clean_model, "changed_at": now})
                history = history[-10:]
            current_model: Optional[str] = clean_model
        else:
            current_model = prev_current

        updated: Dict[str, Any] = {
            "handle": key,
            "source": clean_source,
            "producer_name": clean_producer,
            "external_id": external_id or str(entry.get("external_id") or ""),
            "session_key": session_key or entry.get("session_key"),
            "cwd": cwd or entry.get("cwd"),
            "current_model": current_model,
            "previous_model": prev_previous,
            "model_history": history,
            "aliases": sorted(alias_set),
            "wake_capable": is_source_wake_capable(clean_source),
            "registered_at": entry.get("registered_at") or now,
            "last_seen": now,
        }
        participants[key] = updated
        atomic_write_json(path, doc)
        return updated


def list_participants(thread_id: str) -> Dict[str, Any]:
    path = thread_registry_path(thread_id)
    with locked_file(path.with_suffix(".lock")):
        return _load_unlocked(path, thread_id)


def get_participant(thread_id: str, handle: str) -> Optional[Dict[str, Any]]:
    target = _clean_handle(handle)
    if not target:
        return None
    doc = list_participants(thread_id)
    participants = doc.get("participants") or {}
    if target in participants and isinstance(participants[target], dict):
        return participants[target]
    for item in participants.values():
        if not isinstance(item, dict):
            continue
        aliases = item.get("aliases") or []
        if target in aliases:
            return item
    return None


def update_thread_wake_settings(
    thread_id: str,
    *,
    auto_wake: Optional[bool] = None,
    wake_mode: Optional[str] = None,
    max_hops: Optional[int] = None,
) -> Dict[str, Any]:
    if wake_mode is not None and wake_mode not in VALID_WAKE_MODES:
        raise DeltaError(f"'wake_mode' must be one of {VALID_WAKE_MODES}, got {wake_mode!r}.")
    if max_hops is not None and (isinstance(max_hops, bool) or not isinstance(max_hops, int) or not (1 <= max_hops <= 10)):
        raise DeltaError("'max_hops' must be an integer between 1 and 10.")

    path = thread_registry_path(thread_id)
    with locked_file(path.with_suffix(".lock")):
        doc = _load_unlocked(path, thread_id)
        if auto_wake is not None:
            doc["auto_wake"] = bool(auto_wake)
        if wake_mode is not None:
            doc["wake_mode"] = wake_mode
        if max_hops is not None:
            doc["max_hops"] = max_hops
        atomic_write_json(path, doc)
        return doc


def format_roster_context(thread_id: str) -> str:
    doc = list_participants(thread_id)
    participants = doc.get("participants") or {}
    if not participants:
        return "No agents registered in this thread yet."
    lines: List[str] = []
    for key in sorted(participants):
        p = participants[key]
        if not isinstance(p, dict):
            continue
        cur_model = p.get("current_model")
        prev_model = p.get("previous_model")
        model_info = ""
        if cur_model and prev_model:
            model_info = f", model: {cur_model}, previously {prev_model}"
        elif cur_model:
            model_info = f", model: {cur_model}"
        capability = "wake-capable" if p.get("wake_capable") else "inbox-only"
        lines.append(f"- @{key} ({p.get('producer_name') or p.get('source')}{model_info}, {capability})")
    return "\n".join(lines)


def extract_mentions(text: str, participants: Dict[str, Any]) -> List[str]:
    if not text or not participants:
        return []
    alias_map: Dict[str, str] = {}
    for handle, info in participants.items():
        clean_h = _clean_handle(handle)
        if not clean_h:
            continue
        alias_map[clean_h] = clean_h
        if isinstance(info, dict):
            for alias in info.get("aliases") or []:
                if isinstance(alias, str):
                    ca = _clean_handle(alias)
                    if ca and ca not in alias_map:
                        alias_map[ca] = clean_h

    found: List[str] = []
    for match in _MENTION_RE.finditer(text):
        token = match.group(1).lower()
        canonical = alias_map.get(token)
        if canonical and canonical not in found:
            found.append(canonical)
    return found


def extract_ping_meta(text: str) -> Tuple[int, Optional[str]]:
    if not text:
        return 0, None
    matches = list(PING_MARKER_RE.finditer(text))
    if not matches:
        return 0, None
    last = matches[-1]
    return int(last.group(1)), last.group(2).lower()


def format_ping_marker(hop: int, from_handle: str) -> str:
    return f"<!-- delta-ping hop={hop} from={_clean_handle(from_handle) or 'agent'} -->"


def claim_wake_dispatch(
    thread_id: str,
    message_id: str,
    handle: str,
    *,
    hop: int,
    require_auto_wake: bool = True,
) -> Tuple[bool, str]:
    clean_h = _clean_handle(handle)
    path = thread_registry_path(thread_id)
    with locked_file(path.with_suffix(".lock")):
        doc = _load_unlocked(path, thread_id)
        if require_auto_wake and not doc.get("auto_wake", False):
            return False, "auto_wake_disabled"
        max_hops = int(doc.get("max_hops") or DEFAULT_MAX_HOPS)
        if hop >= max_hops:
            return False, f"hop_limit_reached ({hop}/{max_hops})"
        handled = doc.setdefault("handled_messages", {})
        claim_key = f"{message_id}:{clean_h}"
        if claim_key in handled:
            return False, "already_handled"
        handled[claim_key] = time.time()
        if len(handled) > 200:
            newest = sorted(handled.items(), key=lambda kv: float(kv[1]))[-200:]
            doc["handled_messages"] = dict(newest)
        atomic_write_json(path, doc)
        return True, "claimed"
