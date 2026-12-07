"""Tests for the unified JSON-RPC 2.0 MCP server (`delta_bridge.mcp_server`)."""

from __future__ import annotations

import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from delta_bridge.mcp_server import TOOLS, handle_rpc_request
from delta_bridge.outbox import enqueue_update, list_pending_files
from delta_bridge.state import append_inbox_entry, get_or_create_session, load_cursor, load_session
from tests.fakes import install_fake_delta


class TestMcpServer(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self.tmp.name)
        self.orig_env = dict(os.environ)
        os.environ["DELTA_BRIDGE_DATA"] = str(self.tmp_path / "data")
        delta_bin, state_path = install_fake_delta(self.tmp_path)
        os.environ["DELTA_BIN"] = str(delta_bin)
        os.environ["FAKE_DELTA_STATE"] = str(state_path)

    def tearDown(self) -> None:
        os.environ.clear()
        os.environ.update(self.orig_env)
        self.tmp.cleanup()

    def _call(self, name: str, arguments: dict) -> dict:
        resp = handle_rpc_request(
            {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": name, "arguments": arguments}}
        )
        assert resp is not None
        self.assertFalse(resp["result"]["isError"], resp["result"]["content"][0]["text"])
        return json.loads(resp["result"]["content"][0]["text"])

    def test_tools_list_has_all_23_tools(self) -> None:
        resp = handle_rpc_request({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}})
        assert resp is not None
        names = {t["name"] for t in resp["result"]["tools"]}
        self.assertEqual(len(TOOLS), 23)
        for required in (
            "list_threads",
            "search_threads",
            "get_thread_summary",
            "get_thread_messages",
            "get_thread_tree",
            "ask_threads",
            "sync_threads",
            "recording_status",
            "share_thread",
            "join_thread",
            "leave_thread",
            "get_unread_updates",
            "post_thread_update",
            "setup_repo",
        ):
            self.assertIn(required, names)

    def test_preserved_read_tools_and_new_collaboration_tools(self) -> None:
        listed = self._call("list_threads", {"limit": 10})
        self.assertIn("threads", listed)

        summary = self._call("get_thread_summary", {"thread": "thread_1"})
        self.assertEqual(summary["total_messages"], 2)

        msgs = self._call("get_thread_messages", {"thread": "thread_1", "tail": 2})
        self.assertEqual(len(msgs["messages"]), 2)

        # Create a repo and test setup_repo
        repo = self.tmp_path / "repo"
        repo.mkdir()
        subprocess.run(["git", "-C", str(repo), "init", "-q"], check=True)
        policy = self._call("setup_repo", {"sync_mode": "private", "cwd": str(repo)})
        self.assertEqual(policy["sync_mode"], "private")

        # Create a recorded session with prior transcript & pending outbox, then join_thread
        transcript = self.tmp_path / "transcript.jsonl"
        transcript.write_text('{"step_index":0,"content":"private secret"}\n', encoding="utf-8")
        sess = get_or_create_session(
            source="antigravity",
            producer_name="Antigravity",
            external_id="mcp-conv-1",
            cwd=str(repo),
            repo_root=str(repo),
            transcript_path=str(transcript),
        )
        enqueue_update(
            sess.session_key,
            {"sessionUpdate": "user_message", "messageId": "m1", "content": [{"type": "text", "text": "private"}]},
        )

        with patch("delta_bridge.mcp_server.stop_bridge", return_value=None), patch(
            "delta_bridge.mcp_server.ensure_bridge_running",
            side_effect=lambda k: load_session(k) and os.getpid(),
        ):
            # Pre-populate mounted_dir as if bridge mounted it
            with patch("delta_bridge.mcp_server.time.sleep", side_effect=lambda _: None):
                # Trigger join_thread; cursor must advance to EOF & outbox must clear
                joined = self._call(
                    "join_thread",
                    {"thread": "https://delta.dev/join/thread_99", "session_id": "mcp-conv-1"},
                )
        self.assertEqual(joined["thread_id"], "thread_99")
        self.assertEqual(joined["mode"], "joined")
        self.assertEqual(list_pending_files(sess.session_key), [])
        self.assertEqual(load_cursor(sess.session_key)["byte_offset"], transcript.stat().st_size)

        # Test get_unread_updates and post_thread_update
        append_inbox_entry(sess.session_key, {"type": "remote_item", "model": "[Delta] Dot: hello", "user_markdown": "**Dot**: hello"})
        unread = self._call("get_unread_updates", {"session_id": "mcp-conv-1", "consume": True})
        self.assertEqual(unread["count"], 1)
        self.assertEqual(unread["updates"][0]["text"], "[Delta] Dot: hello")

        posted = self._call(
            "post_thread_update",
            {"thread": "thread_99", "message": "Finished tests from ChatGPT Dot", "source": "chatgpt-dots"},
        )
        self.assertEqual(posted["thread_id"], "thread_99")


if __name__ == "__main__":
    unittest.main()
