from __future__ import annotations

import os
import subprocess
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from adapters.codex.hooks import handle_hook
from delta_bridge import bridge, cli, mcp_server
from delta_bridge.config import load_global_config
from delta_bridge.outbox import enqueue_update
from delta_bridge.state import get_or_create_session, load_session, update_session
from delta_bridge.supervisor import BridgeSupervisor
from tests.fakes import install_fake_delta


class TestBridgeRecovery(unittest.TestCase):
    def setUp(self) -> None:
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        env = patch.dict(os.environ, {
            "DELTA_BRIDGE_DATA": str(self.root / "data"),
            "DELTA_DISABLED": "0",
        })
        env.start()
        self.addCleanup(env.stop)

    def session(self, name: str, *, mode: str = "recorded", ended: bool = False):
        original = get_or_create_session(
            source="codex", producer_name="Codex CLI", external_id=name,
            cwd=str(self.root), repo_root=str(self.root), mode=mode,
        )
        def bind(state):
            state.thread_id = f"thread_{name}"
            state.last_activity_ts = time.time() - 7200
            state.ended = ended
        return update_session(original.session_key, bind)

    def test_idle_worker_does_not_repeat_startup_calls(self) -> None:
        state = self.session("connected")
        worker = bridge.BridgeCoordinator(state.session_key)
        worker.mount_proc = MagicMock()
        worker.mount_proc.poll.return_value = None
        worker.watch_thread = MagicMock()
        worker.watch_thread.is_alive.return_value = True
        with patch.object(bridge, "check_contract") as contract, patch.object(
            bridge, "worktree_list"
        ) as worktrees, patch.object(bridge, "register_participant") as register:
            for _ in range(10):
                self.assertTrue(worker._verify_contract(state))
                active = worker._bootstrap_session(state, load_global_config())
                worker._ensure_watch_running(active, load_global_config())
        contract.assert_called_once()
        worktrees.assert_not_called()
        register.assert_called_once()

    def test_contract_failure_is_retried_without_bootstrapping(self) -> None:
        state = self.session("incompatible")
        worker = bridge.BridgeCoordinator(state.session_key)
        with patch.object(bridge, "check_contract", side_effect=[cli.DeltaError("offline"), {}]) as contract:
            self.assertFalse(worker._verify_contract(state))
            self.assertFalse(worker._verify_contract(state))
            contract.assert_called_once()
            worker._next_contract_check = 0
            self.assertTrue(worker._verify_contract(load_session(state.session_key)))
        self.assertIsNone(load_session(state.session_key).last_error)

    def test_silent_mount_times_out_and_stops_child(self) -> None:
        state = self.session("silent", mode="joined")
        worker = bridge.BridgeCoordinator(state.session_key)
        mount = self.root / "silent"
        mount.write_text("#!/bin/sh\nexec sleep 10\n", encoding="utf-8")
        mount.chmod(0o700)
        real_popen = subprocess.Popen
        children = []
        def spawn(*args, **kwargs):
            proc = real_popen(*args, **kwargs)
            children.append(proc)
            return proc
        with patch.object(bridge, "find_delta_bin", return_value=str(mount)), patch.object(
            bridge.subprocess, "Popen", side_effect=spawn
        ):
            with self.assertRaisesRegex(cli.DeltaError, "did not become ready"):
                worker._start_mount(["thread", "mount", "synthetic"], timeout=0.15)
        self.assertEqual(len(children), 1)
        self.assertIsNotNone(children[0].poll())

    def test_dropped_mount_rejoins_the_same_saved_thread(self) -> None:
        state = self.session("rejoin", mode="joined")
        delta, _ = install_fake_delta(self.root, {"threads": {}, "calls": []})
        worker = bridge.BridgeCoordinator(state.session_key)
        self.addCleanup(worker._shutdown_children)
        with patch.object(bridge, "find_delta_bin", return_value=str(delta)), patch.object(
            bridge, "thread_status", return_value={"producer": {"next_sequence": 7}}
        ) as status, patch.dict(os.environ, {"FAKE_DELTA_STATE": str(self.root / "fake_delta_state.json")}):
            joined = worker._ensure_joined_mount(state)
            self.assertTrue(joined.mounted_dir)
            self.assertEqual(joined.next_sequence, 7)
            first = worker.mount_proc
            first.terminate()
            first.wait(timeout=3)

            disconnected = worker._ensure_joined_mount(joined)
            self.assertIsNone(disconnected.mounted_dir)
            self.assertIs(worker.mount_proc, first)
            worker._next_mount_attempt = 0
            recovered = worker._ensure_joined_mount(disconnected)
            self.assertTrue(recovered.mounted_dir)
            self.assertEqual(recovered.thread_id, state.thread_id)
            self.assertNotEqual(worker.mount_proc.pid, first.pid)
        self.assertEqual([call.args[0] for call in status.call_args_list], [state.thread_id] * 2)

    def test_disconnected_watch_is_restarted_for_the_saved_thread(self) -> None:
        state = self.session("watch", mode="joined")
        delta, delta_state = install_fake_delta(self.root, {"calls": [], "watch_frames": [{"type": "ready"}]})
        worker = bridge.BridgeCoordinator(state.session_key)
        self.addCleanup(worker._shutdown_children)
        with patch.object(bridge, "find_delta_bin", return_value=str(delta)), patch.dict(
            os.environ, {"FAKE_DELTA_STATE": str(delta_state)}
        ):
            worker._ensure_watch_running(state, load_global_config())
            first = worker.watch_proc
            worker.watch_thread.join(timeout=3)
            self.assertIsNotNone(first.poll())
            worker._next_watch_attempt = 0
            worker._ensure_watch_running(state, load_global_config())
            worker.watch_thread.join(timeout=3)
            self.assertNotEqual(worker.watch_proc.pid, first.pid)
        self.assertEqual(worker.remote_view.thread_id, state.thread_id)

    def test_daemon_revives_joined_sessions_but_does_not_revive_closed_or_left_ones(self) -> None:
        joined = self.session("joined", mode="joined")
        self.session("closed", mode="joined", ended=True)
        self.session("left", mode="paused")
        closing = self.session("draining", mode="joined", ended=True)
        enqueue_update(closing.session_key, {"sessionUpdate": "state_update", "state": "idle"})
        with patch.object(bridge, "spawn_bridge_process", side_effect=lambda key: MagicMock(pid=123)):
            resumed = BridgeSupervisor().reconcile_once()
        self.assertEqual(set(resumed), {joined.session_key, closing.session_key})

    def test_spawn_does_not_publish_pid_before_worker_handles_wake_signals(self) -> None:
        state = self.session("starting", mode="joined")
        child = MagicMock(pid=1234)
        with patch.object(bridge.subprocess, "Popen", return_value=child):
            self.assertIs(bridge.spawn_bridge_process(state.session_key), child)
        self.assertIsNone(load_session(state.session_key).bridge_pid)

    def test_codex_close_preserves_the_join_for_native_resume(self) -> None:
        state = self.session("codex-life", mode="joined")
        payload = {"session_id": state.external_id, "cwd": str(self.root)}
        with patch("adapters.codex.hooks.ensure_bridge_running") as start, patch(
            "adapters.codex.hooks.stop_bridge"
        ) as stop, patch("adapters.codex.hooks.is_supervisor_alive", return_value=True), patch(
            "adapters.codex.hooks.check_contract"
        ), patch("adapters.codex.hooks.resolve_organization", return_value="org_test"):
            handle_hook({**payload, "hook_event_name": "SessionEnd"})
            self.assertTrue(load_session(state.session_key).ended)
            stop.assert_not_called()
            start.assert_not_called()
            handle_hook({**payload, "hook_event_name": "SessionStart"})
            start.assert_called_once_with(state.session_key)
        resumed = load_session(state.session_key)
        self.assertFalse(resumed.ended)
        self.assertEqual((resumed.mode, resumed.thread_id), ("joined", state.thread_id))

    def test_normal_pre_tool_hook_skips_repo_lookup_and_state_write(self) -> None:
        state = self.session("quiet-hook")
        with patch("adapters.codex.hooks.resolve_git_root") as root, patch(
            "adapters.codex.hooks.update_session"
        ) as write:
            self.assertEqual(handle_hook({"session_id": state.external_id, "hook_event_name": "PreToolUse"}), {})
        root.assert_not_called()
        write.assert_not_called()

    def test_disconnected_thread_status_retries_a_read(self) -> None:
        failure = subprocess.CompletedProcess([], 1, "", "disconnected")
        success = subprocess.CompletedProcess([], 0, '{"producer":{"next_sequence":3}}', "")
        with patch.object(cli, "find_delta_bin", return_value="delta"), patch.object(
            cli.subprocess, "run", side_effect=[failure, success]
        ) as call, patch.object(cli.time, "sleep"):
            status = cli.thread_status("thread_example", source="codex", external_id="test")
        self.assertEqual(call.call_count, 2)
        self.assertEqual(cli.extract_next_sequence(status), 3)

    def test_small_recent_prose_budget_keeps_the_newest_reply(self) -> None:
        with patch.object(mcp_server, "run_delta", return_value={"prose": [
            {"number": 1, "text": "long " * 400},
            {"number": 2, "text": "recent question"},
            {"number": 3, "text": "latest reply"},
        ]}):
            result = mcp_server.handle_get_thread_prose({"thread": "test", "tail": 3, "max_chars": 120})
        self.assertTrue(result["truncated"])
        self.assertEqual([entry["number"] for entry in result["entries"]], [2, 3])
