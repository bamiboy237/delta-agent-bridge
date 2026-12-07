"""Integration tests for delta_bridge.bridge against fake delta CLI."""

from __future__ import annotations

import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path

from delta_bridge.bridge import BridgeCoordinator, ensure_bridge_running, stop_bridge
from delta_bridge.config import load_global_config, save_global_config
from delta_bridge.outbox import enqueue_update, list_pending_files
from delta_bridge.state import (
    acquire_shared_mount,
    drain_inbox,
    get_or_create_session,
    is_pid_alive,
    load_session,
    release_shared_mount,
    session_dir_for,
)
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


if __name__ == "__main__":
    unittest.main()
