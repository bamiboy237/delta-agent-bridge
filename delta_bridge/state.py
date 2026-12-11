"""Atomic per-session state, shared checkout mount ref-counting, and inbox/children stores."""

from __future__ import annotations

import contextlib
import fcntl
import json
import os
import re
import tempfile
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional

from .config import data_dir


def sanitize_key(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9._-]+", "_", value).strip("_") or "default"


def session_key_for(source: str, session_id: str) -> str:
    return f"{sanitize_key(source)}__{sanitize_key(session_id)}"


def sessions_root() -> Path:
    root = data_dir() / "sessions"
    root.mkdir(parents=True, exist_ok=True)
    return root


def session_dir_for(session_key: str) -> Path:
    path = sessions_root() / sanitize_key(session_key)
    path.mkdir(parents=True, exist_ok=True)
    (path / "outbox").mkdir(parents=True, exist_ok=True)
    return path


@contextlib.contextmanager
def locked_file(lock_path: Path, *, blocking: bool = True) -> Iterator[bool]:
    """Acquire an advisory POSIX flock on `lock_path`."""
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    handle = lock_path.open("a+", encoding="utf-8")
    flags = fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB)
    acquired = False
    try:
        try:
            fcntl.flock(handle.fileno(), flags)
            acquired = True
        except BlockingIOError:
            acquired = False
        yield acquired
    finally:
        if acquired:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            except OSError:
                pass
        handle.close()


def atomic_write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2, ensure_ascii=False)
            handle.write("\n")
        os.replace(tmp_name, path)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def read_json(path: Path, default: Any) -> Any:
    if not path.is_file():
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return default


def is_pid_alive(pid: Optional[int]) -> bool:
    if not isinstance(pid, int) or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    # Check for defunct zombie state so reaped/exited children don't fool callers.
    import subprocess

    try:
        proc = subprocess.run(
            ["ps", "-o", "stat=", "-p", str(pid)],
            capture_output=True,
            text=True,
            timeout=2,
            check=False,
        )
        stat_text = proc.stdout.strip()
        if not stat_text or stat_text.startswith("Z"):
            return False
    except (OSError, subprocess.TimeoutExpired):
        pass
    return True


@dataclass
class SessionState:
    session_key: str
    source: str
    producer_name: str
    external_id: str
    mode: str = "recorded"  # recorded | joined | paused | disabled
    thread_id: Optional[str] = None
    share_link: Optional[str] = None
    parent_thread_id: Optional[str] = None
    org_id: Optional[str] = None
    sync_mode: str = "private"
    worktree_ref: Optional[str] = None
    mounted_dir: Optional[str] = None
    checkouts: List[Dict[str, Any]] = field(default_factory=list)
    repo_root: Optional[str] = None
    cwd: Optional[str] = None
    transcript_path: Optional[str] = None
    next_sequence: int = 1
    active_turn_seq: Optional[int] = None
    idle_emitted_turns: List[int] = field(default_factory=list)
    fenced_turns: List[int] = field(default_factory=list)
    superseded_turns: List[int] = field(default_factory=list)
    bridge_pid: Optional[int] = None
    last_activity_ts: float = field(default_factory=time.time)
    ended: bool = False
    reload_required: bool = False
    last_error: Optional[str] = None
    delta_managed_checkout: bool = False
    title_sent: bool = False

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "SessionState":
        known = {f.name for f in cls.__dataclass_fields__.values()}  # type: ignore[attr-defined]
        filtered = {k: v for k, v in data.items() if k in known}
        return cls(**filtered)


def load_session(session_key: str) -> Optional[SessionState]:
    sdir = session_dir_for(session_key)
    raw = read_json(sdir / "session.json", None)
    if not isinstance(raw, dict):
        return None
    try:
        return SessionState.from_dict(raw)
    except TypeError:
        return None


def save_session(state: SessionState) -> SessionState:
    sdir = session_dir_for(state.session_key)
    with locked_file(sdir / "session.lock"):
        atomic_write_json(sdir / "session.json", state.to_dict())
    return state


def update_session(session_key: str, mutator: Any) -> Optional[SessionState]:
    """Atomically read-modify-write `session.json` under an advisory file lock."""
    sdir = session_dir_for(session_key)
    with locked_file(sdir / "session.lock"):
        raw = read_json(sdir / "session.json", None)
        if not isinstance(raw, dict):
            return None
        state = SessionState.from_dict(raw)
        mutator(state)
        atomic_write_json(sdir / "session.json", state.to_dict())
        return state


def get_or_create_session(
    *,
    source: str,
    producer_name: str,
    external_id: str,
    cwd: Optional[str] = None,
    repo_root: Optional[str] = None,
    transcript_path: Optional[str] = None,
    org_id: Optional[str] = None,
    sync_mode: str = "private",
    mode: str = "recorded",
) -> SessionState:
    key = session_key_for(source, external_id)
    sdir = session_dir_for(key)
    with locked_file(sdir / "session.lock"):
        raw = read_json(sdir / "session.json", None)
        if isinstance(raw, dict):
            state = SessionState.from_dict(raw)
            if producer_name and state.producer_name != producer_name:
                state.producer_name = producer_name
            if sync_mode and state.sync_mode != sync_mode:
                state.sync_mode = sync_mode
            if cwd:
                state.cwd = cwd
            if repo_root and not state.repo_root:
                state.repo_root = repo_root
            if transcript_path:
                state.transcript_path = transcript_path
            if org_id and not state.org_id:
                state.org_id = org_id
            state.last_activity_ts = time.time()
            state.ended = False
        else:
            state = SessionState(
                session_key=key,
                source=source,
                producer_name=producer_name,
                external_id=external_id,
                mode=mode,
                cwd=cwd,
                repo_root=repo_root,
                transcript_path=transcript_path,
                org_id=org_id,
                sync_mode=sync_mode,
            )
        atomic_write_json(sdir / "session.json", state.to_dict())
        return state


def list_sessions() -> List[SessionState]:
    results: List[SessionState] = []
    root = sessions_root()
    for child in root.iterdir():
        if not child.is_dir():
            continue
        raw = read_json(child / "session.json", None)
        if isinstance(raw, dict):
            try:
                results.append(SessionState.from_dict(raw))
            except TypeError:
                continue
    results.sort(key=lambda s: s.last_activity_ts, reverse=True)
    return results


def find_session_for_mcp(
    *,
    session_id: Optional[str] = None,
    source: Optional[str] = None,
    cwd: Optional[str] = None,
) -> Optional[SessionState]:
    """Resolve the active session for MCP tools when env vars aren't per-conversation."""
    all_sessions = list_sessions()
    if session_id:
        if source:
            exact = load_session(session_key_for(source, session_id))
            if exact:
                return exact
        for sess in all_sessions:
            if sess.external_id == session_id or sess.session_key == session_id:
                return sess

    sessions = [s for s in all_sessions if s.source == source] if source else all_sessions

    env_id = (
        os.environ.get("ANTIGRAVITY_CONVERSATION_ID")
        or os.environ.get("CODEX_SESSION_ID")
        or os.environ.get("DELTA_SESSION_ID")
    )
    if env_id:
        for sess in sessions:
            if sess.external_id == env_id:
                return sess

    if cwd:
        real_cwd = os.path.realpath(os.path.expanduser(cwd))
        for sess in sessions:
            for candidate in (sess.cwd, sess.repo_root, sess.mounted_dir):
                if candidate and os.path.realpath(candidate) == real_cwd:
                    return sess
        for sess in sessions:
            if sess.repo_root and real_cwd.startswith(os.path.realpath(sess.repo_root) + os.sep):
                return sess

    return sessions[0] if sessions else None


def load_cursor(session_key: str) -> Dict[str, Any]:
    sdir = session_dir_for(session_key)
    raw = read_json(sdir / "cursor.json", None)
    if isinstance(raw, dict):
        return raw
    return {
        "byte_offset": 0,
        "last_step_index": -1,
        "emitted_ids": [],
        "open_tool_calls": [],
    }


def save_cursor(session_key: str, cursor: Dict[str, Any]) -> None:
    sdir = session_dir_for(session_key)
    # Bound emitted_ids list so cursor.json stays compact on huge sessions.
    emitted = cursor.get("emitted_ids")
    if isinstance(emitted, list) and len(emitted) > 5000:
        cursor = dict(cursor)
        cursor["emitted_ids"] = emitted[-5000:]
    atomic_write_json(sdir / "cursor.json", cursor)


def append_inbox_entry(session_key: str, entry: Dict[str, Any]) -> None:
    """Append an inbox entry atomically under lock for PreInvocation/MCP consumption."""
    sdir = session_dir_for(session_key)
    inbox_path = sdir / "inbox.jsonl"
    line = json.dumps(entry, ensure_ascii=False) + "\n"
    with locked_file(sdir / "inbox.lock"):
        with inbox_path.open("a", encoding="utf-8") as handle:
            handle.write(line)


def peek_inbox(session_key: str) -> List[Dict[str, Any]]:
    sdir = session_dir_for(session_key)
    inbox_path = sdir / "inbox.jsonl"
    with locked_file(sdir / "inbox.lock"):
        if not inbox_path.is_file():
            return []
        lines = inbox_path.read_text(encoding="utf-8").splitlines()
    return _parse_inbox_lines(lines)


def drain_inbox(session_key: str) -> List[Dict[str, Any]]:
    sdir = session_dir_for(session_key)
    inbox_path = sdir / "inbox.jsonl"
    with locked_file(sdir / "inbox.lock"):
        if not inbox_path.is_file():
            return []
        raw = inbox_path.read_text(encoding="utf-8")
        inbox_path.unlink(missing_ok=True)
    return _parse_inbox_lines(raw.splitlines())


def _parse_inbox_lines(lines: List[str]) -> List[Dict[str, Any]]:
    entries: List[Dict[str, Any]] = []
    for line in lines:
        s = line.strip()
        if not s:
            continue
        try:
            obj = json.loads(s)
            if isinstance(obj, dict):
                entries.append(obj)
        except ValueError:
            continue
    return entries


def acquire_shared_mount(
    repo_root: str,
    session_key: str,
    *,
    worktree_ref: Optional[str] = None,
    mount_pid: Optional[int] = None,
) -> Dict[str, Any]:
    """Register or reuse a ref-counted `--existing-checkout` mount for `repo_root`."""
    real_root = os.path.realpath(repo_root)
    mounts_path = data_dir() / "mounts.json"
    with locked_file(data_dir() / "mounts.lock"):
        mounts = read_json(mounts_path, {})
        if not isinstance(mounts, dict):
            mounts = {}

        entry = mounts.get(real_root)
        if isinstance(entry, dict):
            holders = [
                h for h in entry.get("holders", [])
                if isinstance(h, dict) and (h.get("session_key") == session_key or is_pid_alive(h.get("bridge_pid")))
            ]
            owner_pid = entry.get("mount_pid")
            if holders and is_pid_alive(owner_pid):
                if not any(h.get("session_key") == session_key for h in holders):
                    holders.append({"session_key": session_key, "bridge_pid": os.getpid()})
                entry["holders"] = holders
                mounts[real_root] = entry
                atomic_write_json(mounts_path, mounts)
                return {
                    "reused": True,
                    "worktree_ref": entry.get("worktree_ref"),
                    "mount_pid": owner_pid,
                }

        if worktree_ref and mount_pid:
            mounts[real_root] = {
                "worktree_ref": worktree_ref,
                "mount_pid": mount_pid,
                "holders": [{"session_key": session_key, "bridge_pid": os.getpid()}],
            }
            atomic_write_json(mounts_path, mounts)
            return {
                "reused": False,
                "worktree_ref": worktree_ref,
                "mount_pid": mount_pid,
            }

        return {"reused": False, "worktree_ref": None, "mount_pid": None}


def release_shared_mount(repo_root: str, session_key: str) -> bool:
    """Decrement refcount for `repo_root`; returns True if this was the last live holder."""
    real_root = os.path.realpath(repo_root)
    mounts_path = data_dir() / "mounts.json"
    with locked_file(data_dir() / "mounts.lock"):
        mounts = read_json(mounts_path, {})
        if not isinstance(mounts, dict) or real_root not in mounts:
            return True
        entry = mounts[real_root]
        if not isinstance(entry, dict):
            del mounts[real_root]
            atomic_write_json(mounts_path, mounts)
            return True
        holders = [
            h
            for h in entry.get("holders", [])
            if isinstance(h, dict)
            and h.get("session_key") != session_key
            and is_pid_alive(h.get("bridge_pid"))
        ]
        if holders:
            entry["holders"] = holders
            mounts[real_root] = entry
            atomic_write_json(mounts_path, mounts)
            return False
        del mounts[real_root]
        atomic_write_json(mounts_path, mounts)
        return True


def register_child_mapping(subagent_id: str, record: Dict[str, Any]) -> None:
    path = data_dir() / "children.json"
    with locked_file(data_dir() / "children.lock"):
        data = read_json(path, {})
        if not isinstance(data, dict):
            data = {}
        data[subagent_id] = record
        atomic_write_json(path, data)


def lookup_child_mapping(subagent_id: str) -> Optional[Dict[str, Any]]:
    path = data_dir() / "children.json"
    with locked_file(data_dir() / "children.lock"):
        data = read_json(path, {})
        if not isinstance(data, dict):
            return None
        val = data.get(subagent_id)
        return dict(val) if isinstance(val, dict) else None


def list_pending_children(parent_external_id: str) -> List[Dict[str, Any]]:
    path = data_dir() / "children.json"
    with locked_file(data_dir() / "children.lock"):
        data = read_json(path, {})
        if not isinstance(data, dict):
            return []
        out: List[Dict[str, Any]] = []
        for sub_id, val in data.items():
            if (
                isinstance(val, dict)
                and val.get("parent_external_id") == parent_external_id
                and not val.get("created")
            ):
                entry = dict(val)
                entry["subagent_id"] = sub_id
                out.append(entry)
        return out


def mark_child_created(subagent_id: str, child_reference: str) -> None:
    path = data_dir() / "children.json"
    with locked_file(data_dir() / "children.lock"):
        data = read_json(path, {})
        if not isinstance(data, dict):
            return
        entry = data.get(subagent_id)
        if isinstance(entry, dict):
            entry["created"] = True
            entry["child_reference"] = child_reference
            data[subagent_id] = entry
            atomic_write_json(path, data)


def wake_bridge(session_key: str) -> None:
    """Signal `delta-bridge` to flush immediately if running."""
    import signal

    sdir = session_dir_for(session_key)
    (sdir / "wake").touch()
    state = load_session(session_key)
    if state and is_pid_alive(state.bridge_pid):
        try:
            os.kill(state.bridge_pid, signal.SIGUSR1)  # type: ignore[arg-type]
        except OSError:
            pass
