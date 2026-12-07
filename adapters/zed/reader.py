"""Read-only Zed `threads.db` SQLite + zstd reader and ACP v2 translator."""

from __future__ import annotations

import ctypes
import json
import os
import shutil
import sqlite3
import subprocess
import sys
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

DEFAULT_ZED_DB_PATHS = (
    os.path.expanduser("~/Library/Application Support/Zed/threads/threads.db"),
    os.path.expanduser("~/.local/share/zed/threads/threads.db"),
    os.path.expanduser("~/.var/app/dev.zed.Zed/data/zed/threads/threads.db"),
)


def default_zed_db_path() -> Optional[str]:
    for path in DEFAULT_ZED_DB_PATHS:
        if os.path.isfile(path):
            return path
    return None


def find_zstd_bin() -> Optional[str]:
    for candidate in (
        shutil.which("zstd"),
        "/opt/homebrew/bin/zstd",
        "/usr/local/bin/zstd",
        "/usr/bin/zstd",
    ):
        if candidate and os.path.isfile(candidate) and os.access(candidate, os.X_OK):
            return candidate
    return None


def decompress_zstd(blob: bytes) -> bytes:
    """Zero-dependency zstd decompression using Python 3.14+ stdlib, zstd CLI, or libzstd."""
    if sys.version_info >= (3, 14):
        try:
            from compression import zstd  # type: ignore[import-not-found]

            return zstd.decompress(blob)
        except Exception:
            pass

    zstd_bin = find_zstd_bin()
    if zstd_bin:
        proc = subprocess.run(
            [zstd_bin, "-d", "-c"],
            input=blob,
            capture_output=True,
            timeout=15,
            check=False,
        )
        if proc.returncode == 0:
            return proc.stdout
        raise RuntimeError(f"zstd CLI failed: {proc.stderr.decode('utf-8', errors='replace')}")

    for lib_name in ("libzstd.dylib", "libzstd.1.dylib", "libzstd.so", "libzstd.so.1"):
        try:
            lib = ctypes.CDLL(lib_name)
            get_size = lib.ZSTD_getFrameContentSize
            get_size.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
            get_size.restype = ctypes.c_uint64
            decomp = lib.ZSTD_decompress
            decomp.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p, ctypes.c_size_t]
            decomp.restype = ctypes.c_size_t
            is_err = lib.ZSTD_isError
            is_err.argtypes = [ctypes.c_size_t]
            is_err.restype = ctypes.c_uint
            cap = int(get_size(blob, len(blob)))
            if cap <= 0 or cap > 128 * 1024 * 1024:
                cap = max(len(blob) * 8, 64 * 1024)
            out_buf = ctypes.create_string_buffer(cap)
            written = decomp(out_buf, cap, blob, len(blob))
            if not is_err(written):
                return out_buf.raw[:written]
        except OSError:
            continue

    raise RuntimeError("Unable to decompress Zed zstd thread blob (install `zstd`).")


def _extract_zed_text(content: Any) -> str:
    if isinstance(content, str):
        return content.strip()
    if not isinstance(content, list):
        return ""
    parts: List[str] = []
    for item in content:
        if isinstance(item, dict):
            if isinstance(item.get("Text"), str):
                parts.append(item["Text"])
            elif isinstance(item.get("text"), str):
                parts.append(item["text"])
        elif isinstance(item, str):
            parts.append(item)
    return "\n".join(p for p in parts if p.strip()).strip()


def _zed_tool_info(name: str, raw_input: Any, *, root: Optional[str] = None) -> Tuple[str, str]:
    inp = raw_input if isinstance(raw_input, dict) else {}
    lowered = name.lower()
    if lowered in ("read_file",):
        path = inp.get("path") or "file"
        return f"Read {relative_path(str(path), root)}", "read"
    if lowered in ("edit_file", "create_file", "delete_path"):
        path = inp.get("path") or "file"
        return f"{name} {relative_path(str(path), root)}", "edit"
    if lowered in ("terminal", "bash"):
        cmd = inp.get("command") or "Terminal"
        return str(cmd), "execute"
    if lowered in ("grep", "find_path", "list_directory"):
        target = inp.get("path") or inp.get("glob") or inp.get("regex") or ""
        return f"{name} {target}".strip(), "search"
    return name or "Tool", "other"


def _extract_repo_path(thread_obj: Dict[str, Any], folder_paths: Optional[str]) -> Optional[str]:
    snap = thread_obj.get("initial_project_snapshot")
    if isinstance(snap, dict):
        wts = snap.get("worktree_snapshots")
        if isinstance(wts, list):
            for wt in wts:
                if isinstance(wt, dict) and isinstance(wt.get("worktree_path"), str):
                    p = wt["worktree_path"]
                    if os.path.isdir(p):
                        return p
    if folder_paths:
        for part in folder_paths.split(","):
            p = part.strip()
            if p and os.path.isdir(p):
                return p
    return None


def translate_zed_messages(
    thread_id: str,
    thread_obj: Dict[str, Any],
    *,
    start_index: int = 0,
    global_cfg: Dict[str, Any],
    repo_root: Optional[str] = None,
    title_already_sent: bool = False,
) -> Tuple[List[Dict[str, Any]], int, Optional[str]]:
    """Translate Zed thread messages from `start_index` onward into ACP v2 updates."""
    messages = thread_obj.get("messages")
    if not isinstance(messages, list) or start_index >= len(messages):
        return [], start_index, None

    detail = str(global_cfg.get("record_detail") or "compact")
    include_thinking = bool(global_cfg.get("include_thinking", True))
    max_thinking_chars = int(global_cfg.get("max_thinking_chars") or 2048)

    updates: List[Dict[str, Any]] = []
    title_candidate = thread_obj.get("title") or thread_obj.get("summary")
    discovered_title: Optional[str] = None
    if not title_already_sent and isinstance(title_candidate, str) and title_candidate.strip():
        discovered_title = title_candidate.strip()
        updates.append(make_session_info_update(discovered_title))

    for idx in range(start_index, len(messages)):
        msg = messages[idx]
        if not isinstance(msg, dict):
            continue

        if "User" in msg and isinstance(msg["User"], dict):
            user_obj = msg["User"]
            text = normalize_user_message(_extract_zed_text(user_obj.get("content")))
            if text:
                if not title_already_sent and discovered_title is None:
                    discovered_title = text
                    updates.append(make_session_info_update(text))
                uid = str(user_obj.get("id") or f"zed:{thread_id}:user:{idx}")
                updates.append(make_user_message(uid, text))
            continue

        if "Agent" in msg and isinstance(msg["Agent"], dict):
            agent_obj = msg["Agent"]
            content_list = agent_obj.get("content") if isinstance(agent_obj.get("content"), list) else []
            tool_results = agent_obj.get("tool_results") if isinstance(agent_obj.get("tool_results"), dict) else {}

            text_parts: List[str] = []
            thought_parts: List[str] = []
            tool_uses: List[Dict[str, Any]] = []

            for item in content_list:
                if not isinstance(item, dict):
                    continue
                if isinstance(item.get("Text"), str):
                    text_parts.append(item["Text"])
                elif "Thinking" in item:
                    th = item["Thinking"]
                    if isinstance(th, dict) and isinstance(th.get("text"), str):
                        thought_parts.append(th["text"])
                    elif isinstance(th, str):
                        thought_parts.append(th)
                elif "ToolUse" in item and isinstance(item["ToolUse"], dict):
                    tool_uses.append(item["ToolUse"])

            if thought_parts:
                thought_upd = make_agent_thought(
                    f"zed:{thread_id}:thought:{idx}",
                    "\n".join(thought_parts),
                    include_thinking=include_thinking,
                    max_chars=max_thinking_chars,
                    detail=detail,
                )
                if thought_upd:
                    updates.append(thought_upd)

            joined_text = "\n".join(p for p in text_parts if p.strip()).strip()
            if joined_text:
                updates.append(make_agent_message(f"zed:{thread_id}:agent:{idx}", joined_text))

            for t_idx, tu in enumerate(tool_uses):
                tu_id = str(tu.get("id") or f"zed:{thread_id}:tc:{idx}:{t_idx}")
                tu_name = str(tu.get("name") or "Tool")
                inp_obj = tu.get("input")
                if isinstance(inp_obj, dict) and "value" in inp_obj:
                    raw_inp = inp_obj["value"]
                elif tu.get("raw_input") is not None:
                    raw_inp = tu["raw_input"]
                    if isinstance(raw_inp, str):
                        try:
                            raw_inp = json.loads(raw_inp)
                        except ValueError:
                            pass
                else:
                    raw_inp = inp_obj
                title, kind = _zed_tool_info(tu_name, raw_inp, root=repo_root)
                updates.append(
                    make_tool_call_start(
                        tool_call_id=tu_id,
                        name=tu_name,
                        title=title,
                        kind=kind,
                        raw_input=raw_inp,
                        detail=detail,
                    )
                )
                res = tool_results.get(tu_id)
                if isinstance(res, dict):
                    raw_out = _extract_zed_text(res.get("content")) or res.get("output")
                    updates.append(
                        make_tool_call_result(
                            tool_call_id=tu_id,
                            name=tu_name,
                            raw_input=raw_inp,
                            raw_output=raw_out,
                            is_error=bool(res.get("is_error")),
                            detail=detail,
                        )
                    )

    return updates, len(messages), discovered_title


def _extract_zed_model(thread_obj: Dict[str, Any]) -> Optional[str]:
    model_val = thread_obj.get("model")
    if isinstance(model_val, str) and model_val.strip():
        return model_val.strip()
    if isinstance(model_val, dict):
        for key in ("model", "name", "id"):
            val = model_val.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()
    return None


class ZedThreadReader:
    """Strictly read-only reader over Zed's SQLite `threads.db`."""

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path

    def list_updated_threads(self, since_watermarks: Dict[str, str]) -> List[Dict[str, Any]]:
        if not os.path.isfile(self.db_path):
            return []
        con = sqlite3.connect(f"file:{self.db_path}?mode=ro", uri=True, timeout=2.0)
        try:
            cols = {row[1] for row in con.execute("PRAGMA table_info(threads)").fetchall()}
            has_folder_paths = "folder_paths" in cols
            select_cols = "id, summary, updated_at, data_type, data" + (", folder_paths" if has_folder_paths else "")
            rows = con.execute(f"SELECT {select_cols} FROM threads ORDER BY updated_at ASC").fetchall()
        finally:
            con.close()

        results: List[Dict[str, Any]] = []
        for row in rows:
            tid = str(row[0])
            summary = str(row[1] or "")
            updated_at = str(row[2] or "")
            data_type = str(row[3] or "")
            blob = row[4]
            folder_paths = str(row[5]) if has_folder_paths and row[5] is not None else None

            if since_watermarks.get(tid) == updated_at:
                continue

            raw_bytes = bytes(blob) if isinstance(blob, (bytes, bytearray, memoryview)) else str(blob).encode("utf-8")
            if data_type == "zstd":
                raw_bytes = decompress_zstd(raw_bytes)
            try:
                parsed = json.loads(raw_bytes.decode("utf-8"))
            except ValueError:
                continue
            if not isinstance(parsed, dict):
                continue

            results.append(
                {
                    "id": tid,
                    "summary": summary,
                    "updated_at": updated_at,
                    "repo_path": _extract_repo_path(parsed, folder_paths),
                    "model": _extract_zed_model(parsed),
                    "thread": parsed,
                }
            )
        return results
