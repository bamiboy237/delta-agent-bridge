"""Integration tests for delta_bridge.bridge against fake delta CLI."""

from __future__ import annotations

import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path

from delta_bridge.bridge import BridgeCoordinator, ensure_bridge_running, flush_outbox_once, stop_bridge
from delta_bridge.config import data_dir, load_global_config, save_global_config
from delta_bridge.outbox import enqueue_update, list_pending_files
from delta_bridge.state import (
    acquire_shared_mount,
    atomic_write_json,
    drain_inbox,
    get_or_create_session,
    is_pid_alive,
    load_session,
    locked_file,
    release_shared_mount,
    session_dir_for,
    update_session,
)
from delta_bridge.supervisor import BridgeSupervisor
from tests.fakes import install_fake_delta


class TestBridge(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self.tmp.name)
        self.orig_env = dict(os.environ)
        os.environ["DELTA_BRIDGE_DATA"] = str(self.tmp_path / "data")

    def tearDown(self) -> None:
        os.environ.clear()
        os.environ.update(self.orig_env)
        self.tmp.cleanup()

    def test_bridge_flushes_outbox_handles_reload_and_watch(self) -> None:
        repo = self.tmp_path / "repo"
        repo.mkdir()
        subprocess.run(["git", "-C", str(repo), "init", "-q"], check=True)

        delta_bin, state_path = install_fake_delta(
            self.tmp_path,
            {
                "contract": {"operation": "contract", "min": 8, "max": 13},
                "orgs": [{"id": "org_1", "name": "Test Org", "current": True}],
                "threads": {},
                "worktrees": [],
                "append_mode": "ok",
                "watch_frames": [
                    {"type": "ready"},
                    {
                        "type": "item",
                        "item": {
                            "id": "remote_1",
                            "kind": "user_message",
                            "author": {"name": "Teammate"},
                            "content": {"text": "Hey from Delta"},
                        },
                    },
                    {"type": "live"},
                ],
                "calls": [],
            },
        )
        os.environ["DELTA_BIN"] = str(delta_bin)
        os.environ["FAKE_DELTA_STATE"] = str(state_path)

        sess = get_or_create_session(
            source="antigravity",
            producer_name="Antigravity",
            external_id="bridge-conv-1",
            cwd=str(repo),
            repo_root=str(repo),
            org_id="org_1",
        )
        enqueue_update(
            sess.session_key,
            {"sessionUpdate": "user_message", "messageId": "m1", "content": [{"type": "text", "text": "Hello"}]},
        )

        save_global_config({"default_sync_mode": "private"})
        coord = BridgeCoordinator(sess.session_key)
        cfg = load_global_config()
        booted = coord._bootstrap_session(load_session(sess.session_key), cfg)  # type: ignore[arg-type]
        self.assertIsNotNone(booted)
        assert booted is not None
        self.assertTrue(str(booted.thread_id).startswith("thread_"))

        coord._ensure_watch_running(booted, cfg)
        coord._flush_outbox(booted)
        if coord.watch_thread:
            coord.watch_thread.join(timeout=3.0)
        coord._shutdown_children()

        self.assertEqual(list_pending_files(sess.session_key), [])
        inbox = drain_inbox(sess.session_key)
        self.assertTrue(any("Hey from Delta" in e.get("model", "") for e in inbox))

        # Test reload_required pauses and notifies
        fake_st = json.loads(state_path.read_text(encoding="utf-8"))
        fake_st["append_mode"] = "reload_required"
        state_path.write_text(json.dumps(fake_st), encoding="utf-8")

        enqueue_update(
            sess.session_key,
            {"sessionUpdate": "user_message", "messageId": "m2", "content": [{"type": "text", "text": "Offline edit"}]},
        )
        coord._flush_outbox(load_session(sess.session_key))  # type: ignore[arg-type]
        after_err = load_session(sess.session_key)
        assert after_err is not None
        self.assertTrue(after_err.reload_required)
        self.assertEqual(len(list_pending_files(sess.session_key)), 1)
        notices = drain_inbox(sess.session_key)
        self.assertTrue(any("reload_required" in n.get("model", "") for n in notices))

    def test_shared_checkout_mount_refcounting(self) -> None:
        repo = self.tmp_path / "shared_repo"
        repo.mkdir()
        first = acquire_shared_mount(str(repo), "s1", worktree_ref="wt_1", mount_pid=os.getpid())
        self.assertFalse(first["reused"])
        second = acquire_shared_mount(str(repo), "s2")
        self.assertTrue(second["reused"])
        self.assertEqual(second["worktree_ref"], "wt_1")
        self.assertFalse(release_shared_mount(str(repo), "s1"))
        self.assertTrue(release_shared_mount(str(repo), "s2"))

    def test_is_pid_alive_treats_zombie_as_dead_and_bridge_writes_log(self) -> None:
        from unittest.mock import MagicMock, patch

        fake_zombie = MagicMock(returncode=0, stdout="Z\n")
        fake_alive = MagicMock(returncode=0, stdout="S\n")
        with patch("delta_bridge.state.os.kill", return_value=None):
            with patch("subprocess.run", return_value=fake_zombie):
                self.assertFalse(is_pid_alive(os.getpid()))
            with patch("subprocess.run", return_value=fake_alive):
                self.assertTrue(is_pid_alive(os.getpid()))

        sess = get_or_create_session(
            source="zed",
            producer_name="Zed Agent",
            external_id="zed-log-1",
            cwd=str(self.tmp_path),
            sync_mode="private",
        )
        fake_proc = MagicMock(pid=999999)
        with patch("delta_bridge.bridge.subprocess.Popen", return_value=fake_proc) as popen_mock:
            pid = ensure_bridge_running(sess.session_key)
        self.assertEqual(pid, 999999)
        popen_mock.assert_called_once()
        self.assertTrue((session_dir_for(sess.session_key) / "bridge.log").is_file())

    def test_stop_bridge_escalates_to_sigkill_and_clears_pid(self) -> None:
        import signal as sig
        from unittest.mock import patch

        sess = get_or_create_session(
            source="antigravity",
            producer_name="Antigravity",
            external_id="kill-1",
            cwd=str(self.tmp_path),
            sync_mode="private",
        )
        from delta_bridge.state import update_session

        update_session(sess.session_key, lambda s: setattr(s, "bridge_pid", 424242))
        alive_calls = [True, False]

        def _fake_alive(_pid):
            return alive_calls.pop(0) if alive_calls else False

        with patch("delta_bridge.bridge.is_pid_alive", side_effect=_fake_alive), patch(
            "delta_bridge.bridge.os.kill"
        ) as kill_mock, patch("delta_bridge.bridge.time.sleep", return_value=None):
            stop_bridge(sess.session_key, wait_seconds=0.0)

        self.assertEqual(kill_mock.call_args_list[0][0], (424242, sig.SIGTERM))
        self.assertEqual(kill_mock.call_args_list[1][0], (424242, sig.SIGKILL))
        reloaded = load_session(sess.session_key)
        assert reloaded is not None
        self.assertIsNone(reloaded.bridge_pid)

    def test_ensure_bridge_running_delegates_to_live_supervisor(self) -> None:
        from unittest.mock import patch

        atomic_write_json(
            data_dir() / "supervisor.json",
            {"pid": os.getpid(), "started_at": 1.0, "data_dir": str(data_dir())},
        )
        sess = get_or_create_session(
            source="antigravity",
            producer_name="Antigravity",
            external_id="sup-delegate-1",
            cwd=str(self.tmp_path),
            sync_mode="private",
        )
        with patch("delta_bridge.bridge.spawn_bridge_process") as spawn_mock, patch(
            "delta_bridge.supervisor.is_pid_alive",
            return_value=True,
        ), patch("delta_bridge.supervisor.os.kill") as kill_mock:
            pid = ensure_bridge_running(sess.session_key)

        self.assertIsNone(pid)
        spawn_mock.assert_not_called()
        kill_mock.assert_called_once()
        self.assertTrue((data_dir() / "supervisor.wake").is_file())

    def test_supervisor_reconcile_spawns_reaps_and_filters(self) -> None:
        from unittest.mock import MagicMock, patch
        import time

        now = time.time()
        # Eligible: recorded session with recent activity
        s_active = get_or_create_session(
            source="antigravity",
            producer_name="Antigravity",
            external_id="sup-active",
            cwd=str(self.tmp_path),
            sync_mode="private",
        )
        # Ineligible: paused session
        s_paused = get_or_create_session(
            source="antigravity",
            producer_name="Antigravity",
            external_id="sup-paused",
            cwd=str(self.tmp_path),
            sync_mode="private",
            mode="paused",
        )
        # Ineligible: manual without thread_id
        s_manual = get_or_create_session(
            source="codex",
            producer_name="Codex CLI",
            external_id="sup-manual",
            cwd=str(self.tmp_path),
            sync_mode="manual",
        )
        # Ineligible: stale idle session with empty outbox
        s_stale = get_or_create_session(
            source="codex",
            producer_name="Codex CLI",
            external_id="sup-stale",
            cwd=str(self.tmp_path),
            sync_mode="private",
        )
        update_session(s_stale.session_key, lambda s: setattr(s, "last_activity_ts", now - 7200))
        # Eligible via non-empty outbox even if old
        s_pending = get_or_create_session(
            source="codex",
            producer_name="Codex CLI",
            external_id="sup-pending",
            cwd=str(self.tmp_path),
            sync_mode="private",
        )
        update_session(s_pending.session_key, lambda s: setattr(s, "last_activity_ts", now - 7200))
        enqueue_update(s_pending.session_key, {"sessionUpdate": "user_message", "messageId": "m1", "content": [{"type": "text", "text": "queued"}]})

        sup = BridgeSupervisor()
        stale_child = MagicMock()
        stale_child.poll.return_value = 0
        sup.children["exited__old"] = stale_child

        procs = {}

        def _fake_spawn(session_key: str):
            p = MagicMock()
            p.pid = 50000 + len(procs)
            p.poll.return_value = None
            procs[session_key] = p
            update_session(session_key, lambda s, pid=p.pid: setattr(s, "bridge_pid", pid))
            return p

        with patch("delta_bridge.bridge.spawn_bridge_process", side_effect=_fake_spawn), patch(
            "delta_bridge.supervisor.is_pid_alive",
            side_effect=lambda pid: isinstance(pid, int) and pid >= 50000,
        ):
            spawned = sup.reconcile_once()
            self.assertNotIn("exited__old", sup.children)
            self.assertEqual(set(spawned), {s_active.session_key, s_pending.session_key})
            self.assertNotIn(s_paused.session_key, spawned)
            self.assertNotIn(s_manual.session_key, spawned)
            self.assertNotIn(s_stale.session_key, spawned)

            # Second pass skips already-running children
            spawned2 = sup.reconcile_once()
            self.assertEqual(spawned2, [])

    def test_flush_outbox_once_drains_or_skips_when_locked(self) -> None:
        repo = self.tmp_path / "sync_repo"
        repo.mkdir()
        subprocess.run(["git", "-C", str(repo), "init", "-q"], check=True)
        delta_bin, state_path = install_fake_delta(
            self.tmp_path,
            {
                "contract": {"operation": "contract", "min": 8, "max": 13},
                "orgs": [{"id": "org_1", "name": "Test Org", "current": True}],
                "threads": {"thread_sync_1": {"title": "Sync", "messages": []}},
                "worktrees": [],
                "append_mode": "ok",
                "calls": [],
            },
        )
        os.environ["DELTA_BIN"] = str(delta_bin)
        os.environ["FAKE_DELTA_STATE"] = str(state_path)

        sess = get_or_create_session(
            source="antigravity",
            producer_name="Antigravity",
            external_id="sync-flush-1",
            cwd=str(repo),
            repo_root=str(repo),
            mode="recorded",
            sync_mode="private",
        )
        update_session(sess.session_key, lambda s: setattr(s, "thread_id", "thread_sync_1"))
        enqueue_update(sess.session_key, {"sessionUpdate": "user_message", "messageId": "m1", "content": [{"type": "text", "text": "Hello"}]})
        enqueue_update(sess.session_key, {"sessionUpdate": "agent_message", "messageId": "m2", "content": [{"type": "text", "text": "World"}]})

        # Skips if bridge.lock is already held
        lock_path = session_dir_for(sess.session_key) / "bridge.lock"
        with locked_file(lock_path, blocking=False) as acquired:
            self.assertTrue(acquired)
            self.assertEqual(flush_outbox_once(sess.session_key), 0)
        self.assertEqual(len(list_pending_files(sess.session_key)), 2)

        # Drains synchronously once lock is free and bridge is dead
        confirmed = flush_outbox_once(sess.session_key)
        self.assertEqual(confirmed, 2)
        self.assertEqual(list_pending_files(sess.session_key), [])


if __name__ == "__main__":
    unittest.main()
