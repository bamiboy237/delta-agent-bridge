"""Tests for per-thread participant registry, model switches, and @mention wake-up."""

from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from delta_bridge.mcp_server import handle_rpc_request
from delta_bridge.participants import (
    claim_wake_dispatch,
    extract_mentions,
    extract_ping_meta,
    format_ping_marker,
    format_roster_context,
    list_participants,
    register_participant,
    update_thread_wake_settings,
)
from delta_bridge.remote_view import RemoteView
from delta_bridge.state import drain_inbox, get_or_create_session
from delta_bridge.wake import build_headless_command, run_headless_wake, wake_participant
from tests.fakes import install_fake_delta


class TestParticipantsWake(unittest.TestCase):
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

    def _call_mcp(self, name: str, arguments: dict) -> dict:
        resp = handle_rpc_request(
            {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": name, "arguments": arguments}}
        )
        assert resp is not None
        self.assertFalse(resp["result"]["isError"], resp["result"]["content"][0]["text"])
        return json.loads(resp["result"]["content"][0]["text"])

    def test_stable_identity_across_model_switches_and_roster_formatting(self) -> None:
        p1 = register_participant(
            "thread_abc",
            source="antigravity",
            producer_name="Antigravity",
            external_id="conv-123",
            model="Neon",
        )
        self.assertEqual(p1["handle"], "antigravity")
        self.assertEqual(p1["current_model"], "Neon")
        self.assertIsNone(p1["previous_model"])

        p2 = register_participant(
            "thread_abc",
            source="antigravity",
            producer_name="Antigravity",
            external_id="conv-123",
            model="Hydrogen",
        )
        self.assertEqual(p2["handle"], "antigravity")
        self.assertEqual(p2["external_id"], "conv-123")
        self.assertEqual(p2["current_model"], "Hydrogen")
        self.assertEqual(p2["previous_model"], "Neon")
        self.assertEqual(len(p2["model_history"]), 2)

        register_participant(
            "thread_abc",
            source="zed",
            producer_name="Zed Agent",
            external_id="zed-1",
            model="GPT-6.2-Sol",
        )
        register_participant(
            "thread_abc",
            source="zed",
            producer_name="Zed Agent",
            external_id="zed-1",
            model="GPT-6.2-Terra",
        )

        roster = format_roster_context("thread_abc")
        self.assertIn("@antigravity (Antigravity, model: Hydrogen, previously Neon, wake-capable)", roster)
        self.assertIn("@zed (Zed Agent, model: GPT-6.2-Terra, previously GPT-6.2-Sol, inbox-only)", roster)

    def test_mention_extraction_ignores_emails_and_dedups_aliases(self) -> None:
        register_participant(
            "thread_m",
            source="codex",
            producer_name="Codex CLI",
            external_id="cx-1",
        )
        register_participant(
            "thread_m",
            source="antigravity",
            producer_name="Antigravity",
            external_id="ag-1",
        )
        parts = list_participants("thread_m")["participants"]
        mentions = extract_mentions(
            "Email user@antigravity.com ignored. Hey @Codex-CLI and @codex, ask @antigravity.",
            parts,
        )
        self.assertEqual(mentions, ["codex", "antigravity"])

    def test_hop_limit_and_dedup_guard(self) -> None:
        tid = "thread_guard"
        self.assertEqual(extract_ping_meta("plain message"), (0, None))
        marked = f"Reply\n\n{format_ping_marker(3, 'codex')}"
        self.assertEqual(extract_ping_meta(marked), (3, "codex"))

        # Default auto_wake=False blocks passive mention claims unless require_auto_wake=False
        off_ok, off_reason = claim_wake_dispatch(tid, "msg_off", "antigravity", hop=0)
        self.assertFalse(off_ok)
        self.assertEqual(off_reason, "auto_wake_disabled")

        explicit_ok, _ = claim_wake_dispatch(tid, "msg_explicit", "antigravity", hop=0, require_auto_wake=False)
        self.assertTrue(explicit_ok)

        update_thread_wake_settings(tid, auto_wake=True)
        ok0, _ = claim_wake_dispatch(tid, "msg_1", "antigravity", hop=0)
        self.assertTrue(ok0)
        dup, reason_dup = claim_wake_dispatch(tid, "msg_1", "antigravity", hop=0)
        self.assertFalse(dup)
        self.assertEqual(reason_dup, "already_handled")

        blocked, reason_hop = claim_wake_dispatch(tid, "msg_limit", "antigravity", hop=5)
        self.assertFalse(blocked)
        self.assertIn("hop_limit_reached", reason_hop)

    def test_headless_commands_and_wake_dispatch_modes(self) -> None:
        with patch("delta_bridge.wake.find_harness_bin", side_effect=lambda b: f"/usr/local/bin/{b}"):
            agy_ro = build_headless_command(
                {"source": "antigravity", "external_id": "conv-1"},
                "hello",
                wake_mode="read_only",
            )
            self.assertEqual(agy_ro, ["/usr/local/bin/agy", "--print", "hello", "--mode", "plan", "--conversation", "conv-1"])

            agy_ed = build_headless_command(
                {"source": "antigravity", "external_id": "conv-1"},
                "edit",
                wake_mode="worktree_edit",
            )
            self.assertEqual(agy_ed, ["/usr/local/bin/agy", "--print", "edit", "--mode", "accept-edits", "--conversation", "conv-1"])

            cdx_ro = build_headless_command(
                {"source": "codex", "external_id": "cx-1"},
                "check",
                wake_mode="read_only",
                codex_output_path="/tmp/out.txt",
            )
            self.assertIn('sandbox_mode="read-only"', cdx_ro)
            self.assertIn("resume", cdx_ro)

            cdx_ed = build_headless_command(
                {"source": "codex", "external_id": "cx-1"},
                "patch",
                wake_mode="worktree_edit",
            )
            self.assertIn('sandbox_mode="workspace-write"', cdx_ed)

        # Inbox-only participant (Zed) skips passive wake when auto_wake is off, then queues when enabled
        zed_sess = get_or_create_session(source="zed", producer_name="Zed Agent", external_id="zed-2")
        register_participant(
            "thread_wake",
            source="zed",
            producer_name="Zed Agent",
            external_id="zed-2",
            session_key=zed_sess.session_key,
        )
        res_off = wake_participant(
            "thread_wake",
            "zed",
            sender_label="Antigravity",
            sender_handle="antigravity",
            message_text="@zed thoughts?",
            message_id="m_zed_off",
            hop=0,
        )
        self.assertEqual(res_off["status"], "skipped")
        self.assertEqual(res_off["reason"], "auto_wake_disabled")

        update_thread_wake_settings("thread_wake", auto_wake=True)
        res_zed = wake_participant(
            "thread_wake",
            "zed",
            sender_label="Antigravity",
            sender_handle="antigravity",
            message_text="@zed thoughts?",
            message_id="m_zed",
            hop=0,
        )
        self.assertEqual(res_zed["status"], "queued_inbox")
        inbox = drain_inbox(zed_sess.session_key)
        self.assertEqual(len(inbox), 1)
        self.assertIn("@zed", inbox[0]["model"])

        # Headless wake posts reply back into thread with incremented hop marker
        register_participant(
            "thread_wake",
            source="codex",
            producer_name="Codex CLI",
            external_id="cx-wake",
            cwd=str(self.tmp_path),
        )
        with patch("delta_bridge.wake.run_headless_wake", return_value="Looks clean @antigravity") as run_mock:
            res_codex = wake_participant(
                "thread_wake",
                "codex",
                sender_label="Antigravity",
                sender_handle="antigravity",
                message_text="@codex review please",
                message_id="m_codex",
                hop=1,
            )
        run_mock.assert_called_once()
        self.assertEqual(res_codex["status"], "replied")
        self.assertEqual(res_codex["hop"], 2)
        self.assertEqual(res_codex["wake_mode"], "read_only")

        # Self-mention is skipped
        res_self = wake_participant(
            "thread_wake",
            "codex",
            sender_label="Codex CLI",
            sender_handle="codex",
            message_text="@codex self",
            message_id="m_self",
            hop=0,
        )
        self.assertEqual(res_self["status"], "skipped")
        self.assertEqual(res_self["reason"], "self_mention")

        # @delta dispatches via delta thread send
        res_delta = wake_participant(
            "thread_wake",
            "delta",
            sender_label="Codex CLI",
            sender_handle="codex",
            message_text="Hey Delta agent",
            message_id="m_delta",
            hop=0,
        )
        self.assertEqual(res_delta["status"], "sent_to_delta")

    def test_remote_view_only_emits_last_live_items_after_snapshot(self) -> None:
        rv = RemoteView("antigravity__rv1", "thread_rv")
        rv.handle_frame({"type": "ready"})
        rv.handle_frame(
            {
                "type": "item",
                "item": {
                    "id": "hist_1",
                    "kind": "user_message",
                    "author": {"name": "Alice"},
                    "content": {"text": "@antigravity old message"},
                },
            }
        )
        rv.handle_frame({"type": "live"})
        rv.flush_to_inbox()
        self.assertEqual(rv.last_live_items, [])

        rv.handle_frame(
            {
                "type": "item",
                "item": {
                    "id": "live_1",
                    "kind": "agent_message",
                    "author": {"name": "Codex CLI"},
                    "content": {"text": "@antigravity new live ping"},
                },
            }
        )
        rv.flush_to_inbox()
        self.assertEqual([x["id"] for x in rv.last_live_items], ["live_1"])

    def test_mcp_participant_and_ping_tools(self) -> None:
        reg1 = self._call_mcp(
            "register_participant",
            {"thread": "thread_1", "source": "antigravity", "model": "Neon", "session_id": "ag-mcp-1"},
        )
        self.assertEqual(reg1["participant"]["handle"], "antigravity")
        self.assertEqual(reg1["participant"]["current_model"], "Neon")

        self._call_mcp(
            "register_participant",
            {"thread": "thread_1", "source": "antigravity", "model": "Hydrogen", "session_id": "ag-mcp-1"},
        )
        listed = self._call_mcp("list_thread_participants", {"thread": "thread_1"})
        self.assertIn("previously Neon", listed["roster_summary"])
        self.assertFalse(listed["auto_wake"])
        self.assertEqual(listed["wake_mode"], "read_only")
        self.assertEqual(listed["max_hops"], 5)

        cfg = self._call_mcp(
            "configure_auto_wake",
            {"thread": "thread_1", "wake_mode": "worktree_edit", "max_hops": 4},
        )
        self.assertFalse(cfg["auto_wake"])
        self.assertEqual(cfg["wake_mode"], "worktree_edit")
        self.assertEqual(cfg["max_hops"], 4)

        self._call_mcp(
            "register_participant",
            {"thread": "thread_1", "source": "codex", "model": "gpt-5.4", "session_id": "cx-mcp-1"},
        )
        # Explicit ping_agent works even while passive auto_wake=False; default wait=False starts async
        with patch("delta_bridge.mcp_server.threading.Thread") as thread_cls:
            async_ping = self._call_mcp(
                "ping_agent",
                {
                    "thread": "thread_1",
                    "target": "codex",
                    "message": "Check parser tests async",
                    "source": "antigravity",
                },
            )
        self.assertEqual(async_ping["target"], "codex")
        self.assertEqual(async_ping["wake"]["status"], "wake_started")
        self.assertEqual(async_ping["wake"]["wake_mode"], "worktree_edit")
        thread_cls.return_value.start.assert_called_once()

        # Explicit wait=True runs headless wake synchronously even while passive auto_wake=False
        with patch("delta_bridge.wake.run_headless_wake", return_value="Checked from Codex"):
            ping_res = self._call_mcp(
                "ping_agent",
                {
                    "thread": "thread_1",
                    "target": "codex",
                    "message": "Check parser tests",
                    "source": "antigravity",
                    "wait": True,
                },
            )
        self.assertEqual(ping_res["target"], "codex")
        self.assertEqual(ping_res["wake"]["status"], "replied")
        self.assertEqual(ping_res["wake"]["wake_mode"], "worktree_edit")

        cfg_on = self._call_mcp(
            "configure_auto_wake",
            {"thread": "thread_1", "auto_wake": True},
        )
        self.assertTrue(cfg_on["auto_wake"])

    def test_run_headless_wake_falls_back_to_stateless_when_resume_fails(self) -> None:
        from unittest.mock import MagicMock

        calls = []

        def _fake_run(cmd, **_kwargs):
            calls.append(cmd)
            if "--conversation" in cmd:
                return MagicMock(returncode=1, stderr="conversation locked", stdout="")
            return MagicMock(returncode=0, stdout="Stateless reply ok", stderr="")

        with patch("delta_bridge.wake.find_harness_bin", return_value="/usr/local/bin/agy"), patch(
            "delta_bridge.wake.subprocess.run", side_effect=_fake_run
        ):
            reply = run_headless_wake(
                {"source": "antigravity", "external_id": "conv-locked", "cwd": str(self.tmp_path)},
                "Ping prompt",
                wake_mode="read_only",
            )
        self.assertEqual(reply, "Stateless reply ok")
        self.assertEqual(len(calls), 2)
        self.assertIn("--conversation", calls[0])
        self.assertNotIn("--conversation", calls[1])


if __name__ == "__main__":
    unittest.main()
