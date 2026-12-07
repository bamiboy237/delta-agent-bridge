"""Tests for OpenAI Codex CLI translator and hooks."""

from __future__ import annotations

import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from adapters.codex.hooks import handle_hook
from adapters.codex.translator import translate_codex_delta
from delta_bridge.config import save_repo_policy
from delta_bridge.state import append_inbox_entry, load_session, session_key_for, update_session
from tests.fakes import install_fake_delta


class TestCodexAdapter(unittest.TestCase):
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

    def test_translate_codex_rollout_jsonl(self) -> None:
        rollout = self.tmp_path / "rollout.jsonl"
        lines = [
            {"type": "session_meta", "payload": {"id": "codex-1"}},
            {"type": "response_item", "payload": {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "# AGENTS.md instructions for /Users/king\n\n<INSTRUCTIONS>\nbe concise\n</INSTRUCTIONS>"}]}},
            {"type": "response_item", "payload": {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "<environment_context>\n  <cwd>/repo</cwd>\n</environment_context>"}]}},
            {"type": "response_item", "payload": {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "Refactor parser"}]}},
            {"type": "response_item", "payload": {"type": "reasoning", "summary": [{"type": "summary_text", "text": "Inspecting parser.py"}]}},
            {"type": "response_item", "payload": {"type": "function_call", "name": "shell", "call_id": "call_1", "arguments": json.dumps({"command": "pytest"})}},
            {"type": "response_item", "payload": {"type": "function_call_output", "call_id": "call_1", "output": "2 passed"}},
            {"type": "response_item", "payload": {"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "Done."}]}},
        ]
        rollout.write_text("\n".join(json.dumps(x) for x in lines) + "\n", encoding="utf-8")
        updates, cursor, title = translate_codex_delta(
            str(rollout),
            {},
            global_cfg={"record_detail": "compact", "include_thinking": True, "max_thinking_chars": 2048},
        )
        self.assertEqual(title, "Refactor parser")
        kinds = [u["sessionUpdate"] for u in updates]
        self.assertEqual(
            kinds,
            ["session_info_update", "user_message", "agent_thought", "tool_call_update", "tool_call_update", "agent_message"],
        )
        self.assertEqual(cursor["last_step_index"], 7)

    def test_codex_manual_default_vs_repo_private_spawn(self) -> None:
        repo = self.tmp_path / "codex_repo"
        repo.mkdir()
        subprocess.run(["git", "-C", str(repo), "init", "-q"], check=True)
        rollout = repo / "rollout_mode.jsonl"
        rollout.write_text("", encoding="utf-8")
        with patch("adapters.codex.hooks.ensure_bridge_running", return_value=None) as spawn_mock:
            handle_hook({"hook_event_name": "SessionStart", "session_id": "codex-manual", "cwd": str(repo), "transcript_path": str(rollout)})
            spawn_mock.assert_not_called()
            sess = load_session(session_key_for("codex", "codex-manual"))
            assert sess is not None
            self.assertEqual(sess.producer_name, "Codex CLI")

            save_repo_policy(str(repo), sync_mode="private")
            handle_hook({"hook_event_name": "SessionStart", "session_id": "codex-priv", "cwd": str(repo), "transcript_path": str(rollout)})
            spawn_mock.assert_called_once()

    def test_codex_hooks_lifecycle(self) -> None:
        rollout = self.tmp_path / "rollout.jsonl"
        rollout.write_text("", encoding="utf-8")
        sid = "codex-sess-1"
        base = {"session_id": sid, "cwd": str(self.tmp_path), "transcript_path": str(rollout)}

        with patch("adapters.codex.hooks.ensure_bridge_running", return_value=None), patch(
            "adapters.codex.hooks.stop_bridge", return_value=None
        ):
            start_res = handle_hook({**base, "hook_event_name": "SessionStart"})
            self.assertIn(sid, start_res["hookSpecificOutput"]["additionalContext"])

            key = session_key_for("codex", sid)
            append_inbox_entry(key, {"type": "remote_item", "model": "[Delta] Antigravity: try edge case"})
            prompt_res = handle_hook({**base, "hook_event_name": "UserPromptSubmit", "prompt": "Continue"})
            self.assertIn("try edge case", prompt_res["hookSpecificOutput"]["additionalContext"])

            from delta_bridge.state import load_session

            sess = load_session(key)
            assert sess is not None and sess.active_turn_seq is not None
            update_session(key, lambda s: s.fenced_turns.append(s.active_turn_seq))  # type: ignore[arg-type]
            block_res = handle_hook({**base, "hook_event_name": "PreToolUse"})
            self.assertEqual(block_res["decision"], "block")

            handle_hook({**base, "hook_event_name": "SessionEnd"})
            final_sess = load_session(key)
            assert final_sess is not None
            self.assertIsNone(final_sess.active_turn_seq)


if __name__ == "__main__":
    unittest.main()
