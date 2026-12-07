"""Background read-only watcher polling Zed `threads.db` into Delta sessions."""

from __future__ import annotations

import os
import signal
import time
from pathlib import Path
from typing import Any, Dict, Optional

from delta_bridge.bridge import ensure_bridge_running
from delta_bridge.cli import resolve_git_root
from delta_bridge.config import data_dir, load_global_config, resolve_organization, resolve_sync_mode
from delta_bridge.outbox import enqueue_update
from delta_bridge.participants import register_participant
from delta_bridge.state import (
    atomic_write_json,
    get_or_create_session,
    load_session,
    locked_file,
    read_json,
    session_key_for,
    update_session,
    wake_bridge,
)

from .reader import ZedThreadReader, default_zed_db_path, translate_zed_messages

SOURCE = "zed"
PRODUCER_NAME = "Zed Agent"


def _load_zed_state() -> Dict[str, Any]:
    path = data_dir() / "zed_state.json"
    raw = read_json(path, {})
    return raw if isinstance(raw, dict) else {}


def _save_zed_state(state: Dict[str, Any]) -> None:
    path = data_dir() / "zed_state.json"
    atomic_write_json(path, state)


def sync_zed_once(
    *,
    db_path: Optional[str] = None,
    spawn_bridge: bool = True,
    backfill: bool = False,
) -> Dict[str, Any]:
    """Scan Zed's `threads.db` once and enqueue new messages for updated threads."""
    resolved_db = db_path or default_zed_db_path()
    if not resolved_db or not os.path.isfile(resolved_db):
        return {"db_path": resolved_db, "baselined_threads": 0, "synced_threads": 0, "enqueued_records": 0}

    global_cfg = load_global_config()
    if global_cfg.get("auto_record") is False:
        return {"db_path": resolved_db, "baselined_threads": 0, "synced_threads": 0, "enqueued_records": 0}

    state_file = data_dir() / "zed_state.json"
    is_first_run = not state_file.is_file()
    zed_state = _load_zed_state()
    watermarks: Dict[str, str] = {}
    for tid, entry in zed_state.items():
        if isinstance(entry, dict) and isinstance(entry.get("updated_at"), str):
            watermarks[tid] = entry["updated_at"]

    reader = ZedThreadReader(resolved_db)
    updated_rows = reader.list_updated_threads(watermarks)

    if is_first_run and not backfill:
        for item in updated_rows:
            tid = item["id"]
            messages = item["thread"].get("messages")
            msg_count = len(messages) if isinstance(messages, list) else 0
            zed_state[tid] = {
                "updated_at": item["updated_at"],
                "exported_count": msg_count,
                "session_key": session_key_for(SOURCE, tid),
            }
        _save_zed_state(zed_state)
        return {
            "db_path": resolved_db,
            "baselined_threads": len(updated_rows),
            "synced_threads": 0,
            "enqueued_records": 0,
        }

    synced_threads = 0
    enqueued_records = 0

    for item in updated_rows:
        tid = item["id"]
        updated_at = item["updated_at"]
        repo_path = item.get("repo_path")
        repo_root = resolve_git_root(repo_path) if repo_path else None
        sync_mode = resolve_sync_mode(repo_root, global_cfg)

        prev_entry = zed_state.get(tid) if isinstance(zed_state.get(tid), dict) else {}
        start_idx = int(prev_entry.get("exported_count") or 0)

        key = session_key_for(SOURCE, tid)
        session = load_session(key)
        if session is None:
            # Do not retroactively export ancient threads that existed before install unless
            # they only have fresh activity — initialize watermark on first sight if `watermarks` is empty?
            # Actually if user starts watch-zed, record updated threads incrementally.
            org_id = resolve_organization(repo_root, global_cfg, cwd=repo_path)
            session = get_or_create_session(
                source=SOURCE,
                producer_name=PRODUCER_NAME,
                external_id=tid,
                cwd=repo_path,
                repo_root=repo_root,
                org_id=org_id,
                sync_mode=sync_mode,
            )

        if session.mode in ("paused", "disabled") or (session.sync_mode == "manual" and not session.thread_id):
            zed_state[tid] = {
                "updated_at": updated_at,
                "exported_count": start_idx,
                "session_key": key,
            }
            continue

        if session.thread_id:
            register_participant(
                session.thread_id,
                source=SOURCE,
                producer_name=PRODUCER_NAME,
                external_id=tid,
                session_key=key,
                cwd=repo_path,
                model=item.get("model"),
            )

        updates, new_count, discovered_title = translate_zed_messages(
            tid,
            item["thread"],
            start_index=start_idx,
            global_cfg=global_cfg,
            repo_root=repo_root,
            title_already_sent=session.title_sent,
        )
        if updates:
            for upd in updates:
                enqueue_update(key, upd, turn_sequence=None)
                enqueued_records += 1
            if discovered_title and not session.title_sent:
                update_session(key, lambda s: setattr(s, "title_sent", True))
            if spawn_bridge:
                ensure_bridge_running(key)
                wake_bridge(key)
            synced_threads += 1

        zed_state[tid] = {
            "updated_at": updated_at,
            "exported_count": new_count,
            "session_key": key,
        }

    _save_zed_state(zed_state)
    return {
        "db_path": resolved_db,
        "baselined_threads": 0,
        "synced_threads": synced_threads,
        "enqueued_records": enqueued_records,
    }


def run_zed_watcher(
    *,
    db_path: Optional[str] = None,
    poll_seconds: float = 3.0,
    once: bool = False,
    backfill: bool = False,
) -> int:
    """Poll `threads.db` mtime in read-only mode until terminated (or once)."""
    if once:
        sync_zed_once(db_path=db_path, spawn_bridge=True, backfill=backfill)
        return 0

    stop = False

    def _stop(_sig: int, _frame: Any) -> None:
        nonlocal stop
        stop = True

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    if hasattr(signal, "SIGCHLD"):
        signal.signal(signal.SIGCHLD, signal.SIG_IGN)

    lock_path = data_dir() / "zed_watcher.lock"
    with locked_file(lock_path, blocking=False) as acquired:
        if not acquired:
            return 0
        last_sig: Optional[tuple] = None
        first_poll = True
        while not stop:
            resolved = db_path or default_zed_db_path()
            if resolved and os.path.isfile(resolved):
                wal = resolved + "-wal"
                sig = (
                    os.stat(resolved).st_mtime,
                    os.stat(resolved).st_size,
                    os.stat(wal).st_mtime if os.path.isfile(wal) else 0.0,
                )
                if sig != last_sig:
                    try:
                        sync_zed_once(
                            db_path=resolved,
                            spawn_bridge=True,
                            backfill=backfill if first_poll else False,
                        )
                    except Exception:
                        pass
                    last_sig = sig
                    first_poll = False
            time.sleep(max(0.5, poll_seconds))
    return 0
