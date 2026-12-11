"""Per-session background coordinator owning mounts, thread watch, and outbox flushing."""

from __future__ import annotations

import json
import os
import queue
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

from .cli import (
    DeltaCliError,
    DeltaError,
    check_contract,
    extract_next_sequence,
    find_delta_bin,
    thread_append,
    thread_create,
    thread_status,
    worktree_attach,
    worktree_create,
    worktree_list,
)
from .config import load_global_config, resolve_organization, resolve_sync_mode
from .outbox import (
    delete_confirmed_files,
    has_pending_files,
    list_pending_files,
    pack_batch,
    parse_append_receipts,
)
from .participants import (
    default_handle_for_source,
    extract_mentions,
    extract_ping_meta,
    list_participants,
    register_participant,
)
from .remote_view import RemoteView
from .wake import wake_participant
from .state import (
    SessionState,
    acquire_shared_mount,
    append_inbox_entry,
    is_pid_alive,
    load_session,
    locked_file,
    lookup_child_mapping,
    release_shared_mount,
    session_dir_for,
    update_session,
)
from .subagents import process_pending_children


def _append_outbox_batch(
    session_key: str,
    state: SessionState,
    pending: List[Tuple[int, Path]],
    *,
    log_fn: Optional[Callable[[str], None]] = None,
) -> Tuple[int, str, Optional[float]]:
    """Send one packed batch from `pending` via `delta thread append`.

    Returns `(confirmed_count, status, retry_delay_seconds)` where `status` is one of
    `'ok'`, `'empty'`, `'reload_required'`, `'retryable'`, `'error'`.
    """
    try:
        payload, records, files = pack_batch(pending)
    except DeltaError as exc:
        update_session(session_key, lambda s: setattr(s, "last_error", str(exc)))
        if log_fn:
            log_fn(f"outbox pack error: {exc}")
        return 0, "error", None

    if not records:
        return 0, "empty", None

    try:
        stdout = thread_append(
            state.thread_id or "",
            source=state.source,
            external_id=state.external_id,
            producer_name=state.producer_name,
            jsonl_payload=payload,
            acknowledge="local",
            cwd=state.cwd,
        )
        confirmed, fenced_turns = parse_append_receipts(stdout, state.thread_id or "", records)
        if confirmed > 0:
            delete_confirmed_files(files[:confirmed])
        if fenced_turns:
            def _mark_fenced(s: SessionState) -> None:
                for t in fenced_turns:
                    if t not in s.fenced_turns:
                        s.fenced_turns.append(t)
            update_session(session_key, _mark_fenced)
        return confirmed, ("ok" if confirmed >= len(records) else "partial"), None
    except DeltaCliError as exc:
        if exc.code == "reload_required" or "reload_required" in str(exc).lower():
            def _set_reload(s: SessionState) -> None:
                s.reload_required = True
                s.last_error = str(exc)
            update_session(session_key, _set_reload)
            return 0, "reload_required", None
        if exc.retryable:
            delay = (exc.retry_after_ms / 1000.0) if exc.retry_after_ms else None
            return 0, "retryable", delay
        update_session(session_key, lambda s: setattr(s, "last_error", str(exc)))
        if log_fn:
            log_fn(f"non-retryable append failure: {exc}")
        return 0, "error", None
    except DeltaError as exc:
        update_session(session_key, lambda s: setattr(s, "last_error", str(exc)))
        if log_fn:
            log_fn(f"append failure: {exc}")
        return 0, "error", None


class BridgeCoordinator:
    """Runs the lifecycle loop for a single session."""

    def __init__(self, session_key: str) -> None:
        self.session_key = session_key
        self.sdir = session_dir_for(session_key)
        self.log_path = self.sdir / "bridge.log"
        self.stop_event = threading.Event()
        self.wake_event = threading.Event()
        self.mount_proc: Optional[subprocess.Popen[str]] = None
        self.watch_proc: Optional[subprocess.Popen[str]] = None
        self.watch_thread: Optional[threading.Thread] = None
        self.remote_view: Optional[RemoteView] = None
        self._mounted_repo_root: Optional[str] = None
        self._shared_mount_pid: Optional[int] = None
        self._contract_ready = False
        self._next_contract_check = 0.0
        self._next_mount_attempt = 0.0
        self._next_watch_attempt = 0.0
        self._remount_requested = threading.Event()
        self._registered_identity: Optional[Tuple[Any, ...]] = None
        self._reload_notice_sent = False
        self._next_status_probe = 0.0
        self._next_flush_retry = 0.0
        self._backoff_seconds = 1.0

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

    def _is_delta_managed_checkout(self, repo_root: str) -> Optional[str]:
        """Return existing worktree ref if `repo_root` is already mounted by Delta."""
        try:
            entries = worktree_list(cwd=repo_root)
        except DeltaError:
            return None
        if not isinstance(entries, list):
            return None
        real_root = os.path.realpath(repo_root)
        for item in entries:
            if not isinstance(item, dict):
                continue
            for field in ("checkout", "directory", "path", "mounted_path"):
                val = item.get(field)
                if isinstance(val, str) and os.path.realpath(val) == real_root:
                    return str(item.get("reference") or item.get("id") or "")
        return None

    def _find_reusable_worktree_ref(self, repo_root: str) -> Optional[str]:
        try:
            entries = worktree_list(cwd=repo_root)
        except DeltaError:
            return None
        if not isinstance(entries, list):
            return None
        real_root = os.path.realpath(repo_root)
        for item in entries:
            if not isinstance(item, dict):
                continue
            for field in ("checkout", "directory", "path", "source_path"):
                val = item.get(field)
                if isinstance(val, str) and os.path.realpath(val) == real_root:
                    ref = item.get("reference")
                    if isinstance(ref, str) and ref:
                        return ref
        return None

    def _start_existing_checkout_mount(self, state: SessionState) -> None:
        if not state.repo_root or not state.thread_id or self.mount_proc is not None:
            return
        real_root = os.path.realpath(state.repo_root)
        shared = acquire_shared_mount(real_root, self.session_key)
        if shared.get("reused") and shared.get("worktree_ref"):
            ref = str(shared["worktree_ref"])
            try:
                worktree_attach(ref, state.thread_id, cwd=real_root)
            except DeltaError as exc:
                self.log(f"worktree attach reuse warning: {exc}")
            self._mounted_repo_root = real_root
            self._shared_mount_pid = shared["mount_pid"]
            self._next_mount_attempt = time.monotonic() + 5.0
            update_session(self.session_key, lambda s: setattr(s, "worktree_ref", ref))
            return

        ref = state.worktree_ref or self._find_reusable_worktree_ref(real_root)
        if not ref:
            created = worktree_create(real_root, cwd=real_root)
            ref = str(created.get("reference") or "")
        if not ref:
            return
        update_session(self.session_key, lambda s: setattr(s, "worktree_ref", ref))
        worktree_attach(ref, state.thread_id, cwd=real_root)
        proc, _ = self._start_mount(
            ["worktree", "mount", ref, real_root, "--existing-checkout"],
            cwd=real_root,
        )
        self.mount_proc = proc
        self._mounted_repo_root = real_root
        acquire_shared_mount(real_root, self.session_key, worktree_ref=ref, mount_pid=proc.pid)

    @staticmethod
    def _stop_process(proc: subprocess.Popen[str]) -> None:
        if proc.poll() is not None:
            return
        try:
            proc.terminate()
            proc.wait(timeout=2)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=2)

    def _start_mount(
        self,
        args: List[str],
        *,
        cwd: Optional[str] = None,
        ready: Callable[[Dict[str, Any]], bool] = bool,
        timeout: float = 15.0,
    ) -> Tuple[subprocess.Popen[str], Dict[str, Any]]:
        proc = subprocess.Popen([find_delta_bin(), "--json", *args], cwd=cwd, stdout=subprocess.PIPE, text=True)
        result: queue.Queue[Optional[Dict[str, Any]]] = queue.Queue()

        def read_output() -> None:
            assert proc.stdout is not None
            sent = False
            with proc.stdout:
                for line in proc.stdout:
                    if sent:
                        continue
                    try:
                        info = json.loads(line)
                    except ValueError:
                        continue
                    if isinstance(info, dict) and ready(info):
                        result.put(info)
                        sent = True
            if not sent:
                result.put(None)

        threading.Thread(target=read_output, daemon=True).start()
        try:
            info = result.get(timeout=timeout)
        except queue.Empty:
            self._stop_process(proc)
            raise DeltaError(f"Delta mount did not become ready within {timeout:g}s.") from None
        if info is None:
            self._stop_process(proc)
            raise DeltaError("Delta mount closed before reporting readiness; see bridge.log for its output.")
        return proc, info

    def _ensure_joined_mount(self, state: SessionState) -> SessionState:
        target = state.share_link or state.thread_id
        if not target:
            return state
        previous = self.mount_proc
        mounted = previous is not None and previous.poll() is None
        replacing = self._remount_requested.is_set()
        if not mounted and (state.mounted_dir or state.checkouts):
            def clear_mount(s: SessionState) -> None:
                s.mounted_dir = None
                s.checkouts = []
            state = update_session(self.session_key, clear_mount) or state
        if (mounted and not replacing) or time.monotonic() < self._next_mount_attempt:
            return state

        self._remount_requested.clear()
        self._next_mount_attempt = time.monotonic() + 3.0
        try:
            self.mount_proc, info = self._start_mount(
                ["thread", "mount", target, "--owner", state.external_id, "--join"],
                ready=lambda item: isinstance(item.get("directory"), str) and bool(item["directory"]),
            )
        except (DeltaError, OSError) as exc:
            self._next_mount_attempt = time.monotonic() + 3.0
            if mounted:
                self._remount_requested.set()
            error = f"Delta mount: {exc}"
            self.log(error)
            if state.last_error != error and not state.reload_required:
                return update_session(self.session_key, lambda s: setattr(s, "last_error", error)) or state
            return state

        if mounted and previous is not None:
            self._stop_process(previous)
        checkouts = info.get("checkouts")
        def save_mount(s: SessionState) -> None:
            s.mounted_dir = info["directory"]
            s.checkouts = checkouts if isinstance(checkouts, list) else []
            if s.last_error and s.last_error.startswith("Delta mount:"):
                s.last_error = None
        state = update_session(self.session_key, save_mount) or state
        self.log(f"joined thread mounted at {info['directory']}")
        if replacing:
            append_inbox_entry(self.session_key, {
                "type": "notice",
                "model": f"[Delta] Thread worktrees changed. Updated mount directory is `{info['directory']}`.",
                "user_markdown": "*(Delta thread worktrees updated)*",
            })
        try:
            status = thread_status(
                state.thread_id or target,
                source=state.source,
                external_id=state.external_id,
                cwd=state.cwd,
            )
            seq = extract_next_sequence(status)
            if seq > state.next_sequence:
                state = update_session(
                    self.session_key, lambda s: setattr(s, "next_sequence", max(s.next_sequence, seq))
                ) or state
        except DeltaError as exc:
            self.log(f"could not refresh joined sequence: {exc}")
        return state

    def _verify_contract(self, state: SessionState) -> bool:
        if self._contract_ready:
            return True
        if time.monotonic() < self._next_contract_check:
            return False
        try:
            check_contract(cwd=state.cwd)
        except DeltaError as exc:
            self._next_contract_check = time.monotonic() + 5.0
            error = f"Delta contract check failed: {exc}"
            if state.last_error != error:
                update_session(self.session_key, lambda s: setattr(s, "last_error", error))
                self.log(error)
            return False
        self._contract_ready = True
        if state.last_error and state.last_error.startswith("Delta contract check failed:"):
            update_session(self.session_key, lambda s: setattr(s, "last_error", None))
        return True

    def _bootstrap_session(self, state: SessionState, global_cfg: Dict[str, Any]) -> Optional[SessionState]:
        if state.ended and state.thread_id:
            return state
        if state.mode == "joined":
            return self._ensure_joined_mount(state)

        if not state.thread_id:
            sync_mode = resolve_sync_mode(state.repo_root, global_cfg)
            if sync_mode == "manual":
                return state
            child_mapping = lookup_child_mapping(state.external_id)
            if child_mapping and child_mapping.get("child_reference"):
                ref = str(child_mapping["child_reference"])
                def _bind_child(s: SessionState) -> None:
                    s.thread_id = ref
                    s.parent_thread_id = str(child_mapping.get("parent_thread_id") or "")
                update_session(self.session_key, _bind_child)
                state = load_session(self.session_key) or state
            else:
                org_id = state.org_id or resolve_organization(state.repo_root, global_cfg, cwd=state.cwd)
                if not org_id:
                    msg = "No Delta organization selected. Run `delta org switch <ORG_ID>` or configure `default_organization`."
                    update_session(self.session_key, lambda s: setattr(s, "last_error", msg))
                    self.log(msg)
                    return None
                visibility = "organization" if sync_mode == "team" else "private"
                try:
                    created = thread_create(
                        source=state.source,
                        external_id=state.external_id,
                        organization=org_id,
                        visibility=visibility,
                        cwd=state.cwd,
                    )
                    tid = str(created.get("thread_id") or created.get("id") or "")
                    if tid:
                        def _bind(s: SessionState) -> None:
                            s.thread_id = tid
                            s.org_id = org_id
                            s.sync_mode = sync_mode
                            s.last_error = None
                        update_session(self.session_key, _bind)
                        state = load_session(self.session_key) or state
                        self.log(f"created/bound thread {tid} ({visibility})")
                except DeltaError as exc:
                    update_session(self.session_key, lambda s: setattr(s, "last_error", str(exc)))
                    self.log(f"thread_create error: {exc}")
                    return None

        if self.mount_proc is not None and self.mount_proc.poll() is not None:
            self.mount_proc = None
            if self._mounted_repo_root:
                release_shared_mount(self._mounted_repo_root, self.session_key)
                self._mounted_repo_root = None
        if self._shared_mount_pid is not None and time.monotonic() >= self._next_mount_attempt:
            if is_pid_alive(self._shared_mount_pid):
                self._next_mount_attempt = time.monotonic() + 5.0
            else:
                self._shared_mount_pid = None
                if self._mounted_repo_root:
                    release_shared_mount(self._mounted_repo_root, self.session_key)
                    self._mounted_repo_root = None
        if (
            not state.ended and state.thread_id and state.repo_root and not state.parent_thread_id
            and not state.delta_managed_checkout and self.mount_proc is None and not self._mounted_repo_root
            and time.monotonic() >= self._next_mount_attempt
        ):
            self._next_mount_attempt = time.monotonic() + 3.0
            if self._is_delta_managed_checkout(state.repo_root):
                state = update_session(self.session_key, lambda s: setattr(s, "delta_managed_checkout", True)) or state
            else:
                try:
                    self._start_existing_checkout_mount(state)
                except (DeltaError, OSError) as exc:
                    self._next_mount_attempt = time.monotonic() + 3.0
                    self.log(f"checkout mount error: {exc}")
        return state

    def _extract_item_text(self, item: Dict[str, Any]) -> str:
        content = item.get("content")
        if isinstance(content, str):
            return content.strip()
        if isinstance(content, dict):
            txt = content.get("text")
            return txt.strip() if isinstance(txt, str) else ""
        if isinstance(content, list):
            parts = [str(b.get("text")) for b in content if isinstance(b, dict) and isinstance(b.get("text"), str)]
            return "\n".join(parts).strip()
        return ""

    def _maybe_dispatch_mentions(self, state: SessionState, item: Dict[str, Any]) -> None:
        if not state.thread_id:
            return
        text = self._extract_item_text(item)
        if not text:
            return
        hop, from_handle = extract_ping_meta(text)
        my_handle = default_handle_for_source(state.source)
        if from_handle and from_handle == my_handle:
            return

        author = item.get("author") if isinstance(item.get("author"), dict) else {}
        sender_name = str(
            item.get("producer_name")
            or author.get("name")
            or item.get("producer")
            or item.get("source")
            or "Collaborator"
        )
        item_source = str(item.get("source") or item.get("producer") or "").strip().lower()
        if item_source == state.source.lower() or sender_name.strip().lower() == state.producer_name.strip().lower():
            return

        reg = list_participants(state.thread_id)
        if not reg.get("auto_wake", False):
            return
        mentions = extract_mentions(text, reg.get("participants") or {})
        if my_handle not in mentions:
            return

        msg_id = str(item.get("id") or f"watch:{hash(text)}")

        def _worker() -> None:
            try:
                outcome = wake_participant(
                    state.thread_id or "",
                    my_handle,
                    sender_label=sender_name,
                    sender_handle=from_handle,
                    message_text=text,
                    message_id=msg_id,
                    hop=hop,
                )
                self.log(f"mention wake @{my_handle}: {outcome.get('status')} ({outcome.get('reason', 'ok')})")
            except Exception as exc:
                self.log(f"mention wake @{my_handle} error: {exc}")

        threading.Thread(target=_worker, daemon=True).start()

    def _ensure_watch_running(self, state: SessionState, global_cfg: Dict[str, Any]) -> None:
        if not state.thread_id:
            return
        identity = (state.thread_id, state.source, state.producer_name, state.external_id, state.cwd)
        if identity != self._registered_identity:
            try:
                register_participant(
                    state.thread_id,
                    source=state.source,
                    producer_name=state.producer_name,
                    external_id=state.external_id,
                    session_key=state.session_key,
                    cwd=state.cwd,
                )
                self._registered_identity = identity
            except DeltaError as exc:
                self.log(f"could not register participant: {exc}")
        if self.watch_thread and self.watch_thread.is_alive():
            return
        if time.monotonic() < self._next_watch_attempt:
            return
        self._next_watch_attempt = time.monotonic() + 3.0

        budget = int(global_cfg.get("inbound_budget_chars") or 60_000)
        self.remote_view = RemoteView(self.session_key, state.thread_id, budget_chars=budget)
        cmd = [
            "--json",
            "thread",
            "watch",
            state.thread_id,
            "--source",
            state.source,
            "--external-id",
            state.external_id,
            "--participate",
            state.producer_name,
            "--owner-pid",
            str(os.getpid()),
        ]
        try:
            self.watch_proc = subprocess.Popen(
                [find_delta_bin(), *cmd],
                cwd=state.cwd if state.cwd and os.path.isdir(state.cwd) else None,
                stdout=subprocess.PIPE,
                text=True,
            )
        except (DeltaError, OSError) as exc:
            self.log(f"failed to start thread watch: {exc}")
            return

        proc = self.watch_proc

        def _reader() -> None:
            assert proc.stdout is not None
            assert self.remote_view is not None
            for raw_line in proc.stdout:
                if self.stop_event.is_set():
                    break
                line = raw_line.strip()
                if not line:
                    continue
                try:
                    frame = json.loads(line)
                except ValueError:
                    continue
                if not isinstance(frame, dict):
                    continue
                res = self.remote_view.handle_frame(frame)
                if res.get("superseded_turn") is not None:
                    turn_seq = int(res["superseded_turn"])
                    def _mark_sup(s: SessionState) -> None:
                        if turn_seq not in s.superseded_turns:
                            s.superseded_turns.append(turn_seq)
                    update_session(self.session_key, _mark_sup)
                    self.log(f"turn {turn_seq} superseded by collaborator")
                if res.get("worktrees_changed"):
                    self._remount_requested.set()
                    self.wake_event.set()
                if res.get("flush_inbox"):
                    count = self.remote_view.flush_to_inbox()
                    if count:
                        self.log(f"queued {count} remote inbox item(s)")
                    if self.remote_view.last_live_items:
                        latest_state = load_session(self.session_key) or state
                        for live_item in list(self.remote_view.last_live_items):
                            self._maybe_dispatch_mentions(latest_state, live_item)
            proc.stdout.close()
            proc.wait()

        self.watch_thread = threading.Thread(target=_reader, daemon=True)
        self.watch_thread.start()

    def _flush_outbox(self, state: SessionState) -> None:
        if not state.thread_id or state.mode in ("paused", "disabled"):
            return
        now = time.time()
        if state.reload_required:
            if now < self._next_status_probe:
                return
            self._next_status_probe = now + 15.0
            try:
                st = thread_status(
                    state.thread_id,
                    source=state.source,
                    external_id=state.external_id,
                    cwd=state.cwd,
                )
                upload = st.get("upload") if isinstance(st.get("upload"), dict) else {}
                if upload.get("state") != "failed":
                    def _clear_reload(s: SessionState) -> None:
                        s.reload_required = False
                        s.last_error = None
                    update_session(self.session_key, _clear_reload)
                    self._reload_notice_sent = False
                    self.log("reload_required resolved; resuming flush")
                else:
                    return
            except DeltaError:
                return

        if now < self._next_flush_retry:
            return

        pending = list_pending_files(self.session_key)
        if not pending:
            self._backoff_seconds = 1.0
            return

        while pending and not self.stop_event.is_set():
            confirmed, status, retry_delay = _append_outbox_batch(
                self.session_key,
                state,
                pending,
                log_fn=self.log,
            )
            if status == "empty":
                break
            if status == "reload_required":
                if not self._reload_notice_sent:
                    append_inbox_entry(
                        self.session_key,
                        {
                            "type": "notice",
                            "model": (
                                "[Delta] Sync paused (`reload_required`): remote thread diverged while offline. "
                                "Open the thread in Delta and choose Fork & Restore or Discard Changes, or run "
                                "`delta thread fork` then `delta thread discard --force`."
                            ),
                            "user_markdown": "**Delta sync paused (`reload_required`):** resolve the offline conflict in Delta (`Fork & Restore` or `Discard Changes`).",
                        },
                    )
                    self._reload_notice_sent = True
                return
            if status == "retryable":
                delay = retry_delay if retry_delay is not None else self._backoff_seconds
                self._next_flush_retry = time.time() + min(60.0, delay)
                self._backoff_seconds = min(60.0, self._backoff_seconds * 2.0)
                return
            if status == "error":
                return
            self._backoff_seconds = 1.0
            if status != "ok" or confirmed == 0:
                break
            pending = list_pending_files(self.session_key)

    def _shutdown_children(self) -> None:
        for proc in (self.watch_proc, self.mount_proc):
            if proc and proc.poll() is None:
                try:
                    proc.terminate()
                except OSError:
                    pass
        for proc in (self.watch_proc, self.mount_proc):
            if not proc:
                continue
            if proc.poll() is None:
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    try:
                        proc.kill()
                        proc.wait(timeout=2)
                    except OSError:
                        pass
            for stream in (proc.stdout, proc.stderr):
                if stream:
                    try:
                        stream.close()
                    except OSError:
                        pass
        if self._mounted_repo_root:
            release_shared_mount(self._mounted_repo_root, self.session_key)
            self._mounted_repo_root = None

    def _run_locked(self) -> int:
        signal.signal(signal.SIGUSR1, self._handle_sigusr1)
        signal.signal(signal.SIGTERM, self._handle_stop)
        signal.signal(signal.SIGINT, self._handle_stop)

        update_session(self.session_key, lambda s: setattr(s, "bridge_pid", os.getpid()))
        self.log(f"bridge started pid={os.getpid()}")

        try:
            while not self.stop_event.is_set():
                state = load_session(self.session_key)
                if state is None or state.mode in ("paused", "disabled"):
                    break
                if state.ended and not has_pending_files(self.session_key):
                    break
                global_cfg = load_global_config()
                idle_limit = int(global_cfg.get("idle_timeout_seconds") or 1800)

                if self._verify_contract(state):
                    current = self._bootstrap_session(state, global_cfg)
                    if current and current.thread_id:
                        if not current.ended:
                            self._ensure_watch_running(current, global_cfg)
                            process_pending_children(current)
                        self._flush_outbox(current)

                idle = state.mode != "joined" and (time.time() - state.last_activity_ts) > idle_limit
                if (state.ended or idle) and not has_pending_files(self.session_key):
                    self.log("idle timeout reached with empty outbox; exiting cleanly")
                    break

                self.wake_event.wait(timeout=0.5)
                self.wake_event.clear()
        finally:
            self._shutdown_children()
            update_session(
                self.session_key,
                lambda s: setattr(s, "bridge_pid", None) if s.bridge_pid == os.getpid() else None,
            )
            self.log("bridge stopped")
        return 0

    def run(self) -> int:
        deadline = time.time() + 2.0
        while True:
            with locked_file(self.sdir / "bridge.lock", blocking=False) as acquired:
                if acquired:
                    return self._run_locked()
            if time.time() >= deadline:
                return 0
            time.sleep(0.1)


def spawn_bridge_process(session_key: str) -> subprocess.Popen[Any]:
    """Spawn `bin/delta-bridge` directly for `session_key` and record its PID."""
    repo_root = Path(__file__).resolve().parent.parent
    bridge_bin = repo_root / "bin" / "delta-bridge"
    sdir = session_dir_for(session_key)
    env = dict(os.environ)
    env.pop("PLUGIN_DATA", None)
    env["DELTA_BRIDGE_DATA"] = str(sdir.parent.parent)

    log_path = sdir / "bridge.log"
    with log_path.open("a", encoding="utf-8") as log_handle:
        proc = subprocess.Popen(
            [sys.executable, str(bridge_bin), "--session-key", session_key],
            cwd=str(repo_root),
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=log_handle,
            stderr=log_handle,
            start_new_session=True,
        )
    update_session(session_key, lambda s: setattr(s, "bridge_pid", proc.pid))
    return proc


def ensure_bridge_running(
    session_key: str,
    *,
    wait_for_supervisor: float = 0.0,
) -> Optional[int]:
    """Ensure a `delta-bridge` worker is running, delegating to the supervisor when active."""
    state = load_session(session_key)
    if state and is_pid_alive(state.bridge_pid):
        return state.bridge_pid

    from .supervisor import notify_supervisor

    if notify_supervisor(session_key):
        if wait_for_supervisor > 0:
            deadline = time.time() + wait_for_supervisor
            while time.time() < deadline:
                latest = load_session(session_key)
                if latest and is_pid_alive(latest.bridge_pid):
                    return latest.bridge_pid
                time.sleep(0.05)
        latest = load_session(session_key)
        if latest and is_pid_alive(latest.bridge_pid):
            return latest.bridge_pid
        return None

    proc = spawn_bridge_process(session_key)
    return proc.pid


def flush_outbox_once(session_key: str, *, max_batches: int = 5) -> int:
    """Synchronously drain up to `max_batches` when no live bridge holds `bridge.lock`."""
    state = load_session(session_key)
    if (
        state is None
        or not state.thread_id
        or state.mode in ("paused", "disabled")
        or state.reload_required
        or is_pid_alive(state.bridge_pid)
    ):
        return 0

    sdir = session_dir_for(session_key)
    total_confirmed = 0
    with locked_file(sdir / "bridge.lock", blocking=False) as acquired:
        if not acquired:
            return 0
        for _ in range(max(1, int(max_batches))):
            pending = list_pending_files(session_key)
            if not pending:
                break
            confirmed, status, _ = _append_outbox_batch(session_key, state, pending)
            total_confirmed += confirmed
            if confirmed == 0 or status != "ok":
                break
    return total_confirmed


def stop_bridge(session_key: str, *, wait_seconds: float = 10.0) -> None:
    """Ask a session's `delta-bridge` to stop cleanly via SIGTERM, escalating to SIGKILL."""
    state = load_session(session_key)
    if not state or not is_pid_alive(state.bridge_pid):
        if state and state.bridge_pid is not None:
            update_session(session_key, lambda s: setattr(s, "bridge_pid", None))
        return
    pid = int(state.bridge_pid)  # type: ignore[arg-type]
    try:
        os.kill(pid, signal.SIGTERM)
    except OSError:
        update_session(session_key, lambda s: setattr(s, "bridge_pid", None) if s.bridge_pid == pid else None)
        return
    deadline = time.time() + wait_seconds
    while time.time() < deadline:
        if not is_pid_alive(pid):
            update_session(session_key, lambda s: setattr(s, "bridge_pid", None) if s.bridge_pid == pid else None)
            return
        time.sleep(0.1)
    try:
        os.kill(pid, signal.SIGKILL)
    except OSError:
        pass
    kill_deadline = time.time() + 2.0
    while time.time() < kill_deadline:
        if not is_pid_alive(pid):
            break
        time.sleep(0.1)
    update_session(session_key, lambda s: setattr(s, "bridge_pid", None) if s.bridge_pid == pid else None)
