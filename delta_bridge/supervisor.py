"""Persistent per-user supervisor daemon spawning detached `delta-bridge` workers."""

from __future__ import annotations

import os
import signal
import subprocess
import threading
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

from .config import data_dir, load_global_config
from .outbox import list_pending_files
from .state import atomic_write_json, is_pid_alive, list_sessions, locked_file, read_json


def _supervisor_paths() -> Dict[str, Path]:
    root = data_dir()
    return {
        "root": root,
        "lock": root / "supervisor.lock",
        "info": root / "supervisor.json",
        "wake": root / "supervisor.wake",
        "log": root / "supervisor.log",
    }


def supervisor_pid() -> Optional[int]:
    """Return the PID of the active supervisor for `data_dir()`, or `None`."""
    info_path = _supervisor_paths()["info"]
    raw = read_json(info_path, None)
    if not isinstance(raw, dict):
        return None
    pid = raw.get("pid")
    if not isinstance(pid, int) or pid <= 0:
        return None
    if not is_pid_alive(pid):
        return None
    return pid


def is_supervisor_alive() -> bool:
    """Return `True` when a live supervisor owns `data_dir()`."""
    return supervisor_pid() is not None


def notify_supervisor(session_key: Optional[str] = None) -> bool:
    """Wake the active supervisor so it reconciles sessions immediately.

    Returns `True` if a live supervisor was signaled, `False` otherwise.
    """
    pid = supervisor_pid()
    if pid is None:
        return False
    wake_path = _supervisor_paths()["wake"]
    try:
        note = f"{time.time():.6f} {session_key or ''}\n"
        wake_path.write_text(note, encoding="utf-8")
    except OSError:
        pass
    try:
        os.kill(pid, signal.SIGUSR1)
    except OSError:
        return is_supervisor_alive()
    return True


class BridgeSupervisor:
    """Watches active Delta sessions and keeps `delta-bridge` workers alive."""

    def __init__(self) -> None:
        paths = _supervisor_paths()
        self.root = paths["root"]
        self.lock_path = paths["lock"]
        self.info_path = paths["info"]
        self.wake_path = paths["wake"]
        self.log_path = paths["log"]
        self.children: Dict[str, subprocess.Popen[Any]] = {}
        self.stop_event = threading.Event()
        self.wake_event = threading.Event()

    def log(self, msg: str) -> None:
        stamp = time.strftime("%Y-%m-%dT%H:%M:%S")
        line = f"[{stamp}] {msg}\n"
        try:
            with self.log_path.open("a", encoding="utf-8") as handle:
                handle.write(line)
        except OSError:
            pass

    def _handle_sigusr1(self, _signum: int, _frame: Any) -> None:
        self.wake_event.set()

    def _handle_stop(self, _signum: int, _frame: Any) -> None:
        self.stop_event.set()
        self.wake_event.set()

    def _reap_children(self) -> None:
        for key in list(self.children.keys()):
            proc = self.children[key]
            rc = proc.poll()
            if rc is not None:
                del self.children[key]

    def reconcile_once(self) -> List[str]:
        """Reap finished child handles and spawn bridges for eligible sessions."""
        from .bridge import spawn_bridge_process

        self._reap_children()
        global_cfg = load_global_config()
        idle_limit = int(global_cfg.get("idle_timeout_seconds") or 1800)
        now = time.time()
        spawned: List[str] = []

        for state in list_sessions():
            if state.mode in ("paused", "disabled"):
                continue
            if state.sync_mode == "manual" and not state.thread_id:
                continue

            existing = self.children.get(state.session_key)
            if existing is not None and existing.poll() is None:
                continue
            if is_pid_alive(state.bridge_pid):
                continue

            pending = list_pending_files(state.session_key)
            recent = (now - float(state.last_activity_ts or 0.0)) <= idle_limit
            if not pending and not recent:
                continue

            try:
                proc = spawn_bridge_process(state.session_key)
                self.children[state.session_key] = proc
                spawned.append(state.session_key)
                self.log(f"spawned bridge for {state.session_key} pid={proc.pid}")
            except Exception as exc:  # noqa: BLE001 - supervisor loop stays resilient
                self.log(f"failed spawning bridge for {state.session_key}: {exc}")

        return spawned

    def _cleanup_info(self) -> None:
        raw = read_json(self.info_path, None)
        if isinstance(raw, dict) and raw.get("pid") == os.getpid():
            try:
                self.info_path.unlink(missing_ok=True)
            except OSError:
                pass

    def run(self, poll_seconds: float = 1.0, once: bool = False) -> int:
        """Run the supervisor loop under `supervisor.lock` without killing active bridges on exit."""
        interval = max(0.1, float(poll_seconds))
        with locked_file(self.lock_path, blocking=False) as acquired:
            if not acquired:
                return 0

            if threading.current_thread() is threading.main_thread():
                signal.signal(signal.SIGUSR1, self._handle_sigusr1)
                signal.signal(signal.SIGTERM, self._handle_stop)
                signal.signal(signal.SIGINT, self._handle_stop)

            atomic_write_json(
                self.info_path,
                {
                    "pid": os.getpid(),
                    "started_at": time.time(),
                    "data_dir": str(self.root),
                },
            )
            self.log(f"supervisor started pid={os.getpid()} data_dir={self.root}")

            last_wake_mtime = 0.0
            try:
                if self.wake_path.is_file():
                    last_wake_mtime = self.wake_path.stat().st_mtime
            except OSError:
                pass

            try:
                if once:
                    self.reconcile_once()
                    return 0

                while not self.stop_event.is_set():
                    self.reconcile_once()
                    self.wake_event.wait(timeout=interval)
                    self.wake_event.clear()
                    try:
                        if self.wake_path.is_file():
                            mtime = self.wake_path.stat().st_mtime
                            if mtime != last_wake_mtime:
                                last_wake_mtime = mtime
                    except OSError:
                        pass
            finally:
                self._reap_children()
                self._cleanup_info()
                self.log("supervisor stopped")

        return 0
