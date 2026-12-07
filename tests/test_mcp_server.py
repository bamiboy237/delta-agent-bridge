"""Tests for the unified JSON-RPC 2.0 MCP server (`delta_bridge.mcp_server`)."""

from __future__ import annotations

import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from delta_bridge.cli import DeltaCliError
from delta_bridge.mcp_server import TOOLS, handle_rpc_request
from delta_bridge.outbox import enqueue_update, list_pending_files
from delta_bridge.state import append_inbox_entry, get_or_create_session, load_cursor, load_session, update_session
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

    def test_tools_list_has_all_29_tools(self) -> None:
        resp = handle_rpc_request({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}})
        assert resp is not None
        names = {t["name"] for t in resp["result"]["tools"]}
        self.assertEqual(len(TOOLS), 29)
        for required in (
            "list_threads",
            "search_threads",
            "get_thread_summary",
            "get_thread_messages",
            "get_thread_prose",
            "get_thread_tree",
            "ask_threads",
            "sync_threads",
            "recording_status",
            "start_recording",
            "share_thread",
            "join_thread",
            "leave_thread",
            "get_unread_updates",
            "post_thread_update",
            "setup_repo",
            "list_thread_participants",
            "register_participant",
            "ping_agent",
            "configure_auto_wake",
        ):
            self.assertIn(required, names)

    def test_prompts_and_start_recording_and_identity_isolation(self) -> None:
        prompts_resp = handle_rpc_request({"jsonrpc": "2.0", "id": 10, "method": "prompts/list", "params": {}})
        assert prompts_resp is not None
        prompt_names = {p["name"] for p in prompts_resp["result"]["prompts"]}
        self.assertEqual(prompt_names, {"delta", "delta-join", "delta-share"})

        got_prompt = handle_rpc_request(
            {
                "jsonrpc": "2.0",
                "id": 11,
                "method": "prompts/get",
                "params": {"name": "delta-join", "arguments": {"thread": "thread_1"}},
            }
        )
        assert got_prompt is not None
        self.assertIn("thread_1", got_prompt["result"]["messages"][0]["content"]["text"])

        repo = self.tmp_path / "iso_repo"
        repo.mkdir()
        subprocess.run(["git", "-C", str(repo), "init", "-q"], check=True)
        get_or_create_session(
            source="antigravity",
            producer_name="Antigravity",
            external_id="ag-1",
            cwd=str(repo),
            repo_root=str(repo),
        )

        # Simulate Codex CLI initializing without env override
        handle_rpc_request(
            {
                "jsonrpc": "2.0",
                "id": 12,
                "method": "initialize",
                "params": {"protocolVersion": "2025-03-26", "clientInfo": {"name": "codex-mcp-client"}},
            }
        )
        status_as_codex = self._call("recording_status", {"cwd": str(repo)})
        self.assertFalse(status_as_codex["active"])

        with patch("delta_bridge.mcp_server.ensure_bridge_running", return_value=None):
            started = self._call("start_recording", {"cwd": str(repo), "visibility": "private"})
        self.assertEqual(started["mode"], "recorded")
        self.assertTrue(str(started["thread_id"]).startswith("thread_"))
        codex_sess = load_session(started["session_key"])
        assert codex_sess is not None
        self.assertEqual(codex_sess.source, "codex")
        self.assertEqual(codex_sess.producer_name, "Codex CLI")

        # Verify OpenCode env identity stamps producer_name="OpenCode" on thread append
        with patch.dict(
            os.environ,
            {"DELTA_BRIDGE_SOURCE": "opencode", "DELTA_BRIDGE_PRODUCER_NAME": "OpenCode"},
        ):
            self._call("post_thread_update", {"thread": "thread_1", "message": "Hi from OpenCode"})
        fake_state = json.loads(Path(os.environ["FAKE_DELTA_STATE"]).read_text(encoding="utf-8"))
        append_calls = [c for c in fake_state["calls"] if c[:2] == ["thread", "append"]]
        self.assertIn("--producer-name", append_calls[-1])
        idx = append_calls[-1].index("--producer-name")
        self.assertEqual(append_calls[-1][idx + 1], "OpenCode")

        # Reset _CLIENT_INFO_NAME cleanly for subsequent calls
        handle_rpc_request({"jsonrpc": "2.0", "id": 13, "method": "initialize", "params": {}})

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

    def test_search_threads_preserves_quoted_query(self) -> None:
        query = 'body:"lock order" -title:"draft notes"'
        result = self._call("search_threads", {"query": query})
        self.assertEqual(result["query"], query)
        self.assertTrue(result["auto_local"])

    def test_search_threads_prefers_delta_message_numbers(self) -> None:
        search = {"hits": [{"id": "thread_doorbell", "matches": [
            {"field": "assistant", "text": "**doorbell**", "message_number": 10},
        ]}]}
        prose = [{"id": "thread_doorbell", "prose": [
            {"number": 4, "role": "assistant", "text": "The doorbell rang."},
            {"number": 10, "role": "assistant", "text": "Test the doorbell again."},
        ]}]
        with patch("delta_bridge.mcp_server.run_delta", side_effect=[search, prose]) as run:
            hit = self._call("search_threads", {"query": "body:doorbell"})["hits"][0]
        self.assertEqual(hit["matches"][0]["message_number"], 10)
        self.assertEqual(hit["matched_messages"][0]["number"], 10)
        run.assert_called_once()

    def test_search_timeout_suggests_narrower_mcp_query(self) -> None:
        with patch("delta_bridge.mcp_server.run_delta", side_effect=DeltaCliError("Timed out", code="timeout")):
            response = handle_rpc_request({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {
                "name": "search_threads", "arguments": {"query": "body:doorbell"},
            }})
        result = response["result"]
        self.assertTrue(result["isError"])
        self.assertIn("search_threads", result["content"][0]["text"])
        self.assertIn("repo:", result["content"][0]["text"])

    def test_search_threads_enriches_message_numbers_and_auto_local_and_prose(self) -> None:
        state_path = Path(os.environ["FAKE_DELTA_STATE"])
        fake_st = (
            json.loads(state_path.read_text(encoding="utf-8"))
            if state_path.is_file()
            else {
                "contract": {"operation": "contract", "min": 8, "max": 13},
                "orgs": [{"id": "org_1", "name": "Test Org", "current": True}],
                "threads": {},
                "worktrees": [],
                "append_mode": "ok",
                "watch_frames": [],
                "calls": [],
            }
        )
        fake_st["search_hits"] = [
            {
                "id": "thread_doorbell",
                "name": "Respond to casual greeting",
                "matches": [
                    {
                        "field": "assistant",
                        "text": "The Delta **doorbell** works. I know because I just rang it from inside Zed.",
                    }
                ],
            }
        ]
        fake_st["prose_by_id"] = {
            "thread_doorbell": [
                {"number": 1, "role": "user", "text": "hey wassup?"},
                {"number": 9, "role": "assistant", "text": "Hey from Codex!"},
                {
                    "number": 10,
                    "role": "assistant",
                    "text": "The Delta doorbell works. I know because I just rang it from inside Zed.",
                },
            ]
        }
        fake_st["comments_by_id"] = {
            "thread_doorbell": [
                {"number": 1, "author": "alice", "text": "Check timeout handling"},
            ]
        }
        state_path.write_text(json.dumps(fake_st), encoding="utf-8")

        res = self._call("search_threads", {"query": "body:doorbell"})
        self.assertTrue(res["auto_local"])
        hit = res["hits"][0]
        self.assertEqual(hit["matches"][0]["message_number"], 10)
        self.assertEqual(hit["matches"][0]["message_role"], "assistant")
        self.assertEqual(hit["matched_messages"][0]["number"], 10)
        self.assertIn("doorbell", hit["matched_messages"][0]["snippet"])

        after_st = json.loads(state_path.read_text(encoding="utf-8"))
        search_call = [c for c in after_st["calls"] if c[:2] == ["thread", "search"]][-1]
        self.assertIn("--local", search_call)
        n_idx = search_call.index("-n")
        self.assertEqual(search_call[n_idx + 1], "5")

        prose_res = self._call("get_thread_prose", {"thread": "thread_doorbell", "tail": 1})
        self.assertEqual(prose_res["total_entries"], 3)
        self.assertEqual(prose_res["returned_count"], 1)
        self.assertEqual(prose_res["entries"][0]["number"], 10)

        comments_res = self._call("get_thread_prose", {"thread": "thread_doorbell", "format": "comments"})
        self.assertEqual(comments_res["format"], "comments")
        self.assertEqual(comments_res["returned_count"], 1)

    def test_join_thread_reads_nested_producer_next_sequence_and_clears_fencing(self) -> None:
        state_path = Path(os.environ["FAKE_DELTA_STATE"])
        fake_st = (
            json.loads(state_path.read_text(encoding="utf-8"))
            if state_path.is_file()
            else {
                "contract": {"operation": "contract", "min": 8, "max": 13},
                "orgs": [{"id": "org_1", "name": "Test Org", "current": True}],
                "threads": {},
                "worktrees": [],
                "append_mode": "ok",
                "watch_frames": [],
                "calls": [],
            }
        )
        fake_st["threads"]["antigravity:join-seq-1"] = {
            "thread_id": "thread_nested",
            "reference": "thread_nested",
            "records": [],
            "next_sequence": 939,
            "visibility": "private",
        }
        state_path.write_text(json.dumps(fake_st), encoding="utf-8")

        sess = get_or_create_session(
            source="antigravity",
            producer_name="Antigravity",
            external_id="join-seq-1",
            cwd=str(self.tmp_path),
        )
        update_session(
            sess.session_key,
            lambda s: (
                s.fenced_turns.append(37),
                s.superseded_turns.append(31),
            ),
        )

        with patch("delta_bridge.mcp_server.stop_bridge", return_value=None), patch(
            "delta_bridge.mcp_server.ensure_bridge_running",
            return_value=os.getpid(),
        ), patch("delta_bridge.mcp_server.time.sleep", return_value=None):
            joined = self._call(
                "join_thread",
                {"thread": "thread_nested", "session_id": "join-seq-1"},
            )
        self.assertEqual(joined["next_sequence"], 939)
        reloaded = load_session(sess.session_key)
        assert reloaded is not None
        self.assertEqual(reloaded.next_sequence, 939)
        self.assertEqual(reloaded.fenced_turns, [])
        self.assertEqual(reloaded.superseded_turns, [])


if __name__ == "__main__":
    unittest.main()
