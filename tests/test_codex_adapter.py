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
from delta_bridge.outbox import list_pending_files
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

    def test_instruction_file_terminal_output_is_omitted_in_both_recording_modes(self) -> None:
        rollout = self.tmp_path / "instruction-read.jsonl"
        records = [
            {"type": "user_message", "message": "Please check AGENTS.md."},
            {"type": "function_call", "name": "exec_command", "call_id": "read_rules",
             "arguments": json.dumps({"cmd": "sed -n '1,80p' /repo/AGENTS.md"})},
            {"type": "function_call_output", "call_id": "read_rules",
             "output": "Private instruction fixture"},
            {"type": "function_call", "name": "exec_command", "call_id": "read_docs",
             "arguments": json.dumps({"cmd": "cat /repo/AGENTS.md.example"})},
            {"type": "function_call_output", "call_id": "read_docs", "output": "Public example fixture"},
            {"type": "agent_message", "message": "I checked AGENTS.md."},
        ]
        rollout.write_text("".join(json.dumps(row) + "\n" for row in records), encoding="utf-8")
        for detail in ("compact", "full"):
            with self.subTest(detail=detail):
                updates, _, _ = translate_codex_delta(str(rollout), {}, global_cfg={"record_detail": detail})
                serialized = json.dumps(updates)
                self.assertNotIn("Private instruction fixture", serialized)
                self.assertIn("Instruction file content omitted", serialized)
                self.assertIn("Public example fixture", serialized)
                self.assertIn("Please check AGENTS.md.", serialized)
                self.assertIn("I checked AGENTS.md.", serialized)

    def test_question_reply_records_readable_pairs_from_hook_and_transcript(self) -> None:
        answers = [
            {"question": "Which mode?", "answer": "Compact", "questionItemId": "internal-call-1"},
            {"question": "Any notes?", "answer": "Keep the original wording.\nInclude both answers."},
        ]
        prompt = f"<send_user_message_question_reply>\n{json.dumps(answers)}\n</send_user_message_question_reply>"
        expected = "**Which mode?**\n\nCompact\n\n**Any notes?**\n\nKeep the original wording.\nInclude both answers."
        rollout = self.tmp_path / "questions.jsonl"
        rollout.write_text(json.dumps({"type": "user_message", "message": prompt}) + "\n", encoding="utf-8")
        updates, _, _ = translate_codex_delta(str(rollout), {}, global_cfg={})
        self.assertEqual(updates[-1]["content"][0]["text"], expected)
        self.assertNotIn("internal-call-1", json.dumps(updates))

        common = {"session_id": "questions", "cwd": str(self.tmp_path)}
        with patch("adapters.codex.hooks.ensure_bridge_running", return_value=None):
            handle_hook({**common, "hook_event_name": "SessionStart"})
            handle_hook({**common, "hook_event_name": "UserPromptSubmit", "prompt": prompt})
        records = [
            json.loads(path.read_text(encoding="utf-8"))["update"]
            for _, path in list_pending_files(session_key_for("codex", "questions"))
        ]
        messages = [record for record in records if record["sessionUpdate"] == "user_message"]
        self.assertEqual([message["content"][0]["text"] for message in messages], [expected])
        self.assertNotIn("send_user_message_question_reply", json.dumps(records))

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

    def test_hook_and_transcript_record_each_submission_once_without_image_path(self) -> None:
        repo = self.tmp_path / "recorded-repo"
        repo.mkdir()
        subprocess.run(["git", "-C", str(repo), "init", "-q"], check=True)
        save_repo_policy(str(repo), sync_mode="private")
        rollout = repo / "rollout.jsonl"
        rollout.touch()
        common = {"session_id": "image-prompt", "cwd": str(repo), "transcript_path": str(rollout)}
        caption = "[Image #1] duplicate message?"
        raw = '<image name=[Image #1]\npath="/tmp/private-attachment.png">\n</image>\n' + caption
        row = json.dumps({"type": "response_item", "payload": {
            "type": "message", "role": "user", "content": [{"type": "input_text", "text": raw}],
        }})
        with patch("adapters.codex.hooks.ensure_bridge_running"):
            handle_hook({**common, "hook_event_name": "SessionStart"})
            for delayed in (False, True):
                if delayed:
                    handle_hook({**common, "hook_event_name": "UserPromptSubmit", "prompt": caption})
                with rollout.open("a", encoding="utf-8") as transcript:
                    transcript.write(row + "\n")
                if not delayed:
                    handle_hook({**common, "hook_event_name": "UserPromptSubmit", "prompt": caption})
                handle_hook({**common, "hook_event_name": "Stop"})
        records = [
            json.loads(path.read_text(encoding="utf-8"))["update"]
            for _, path in list_pending_files(session_key_for("codex", "image-prompt"))
        ]
        messages = [record["content"][0]["text"] for record in records if record["sessionUpdate"] == "user_message"]
        self.assertEqual(messages, [caption, caption])
        self.assertNotIn("private-attachment.png", json.dumps(records))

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
            update_session(key, lambda s: setattr(s, "thread_id", "thread_1"))
            rollout.write_text(json.dumps({"type": "user_message", "message": "Continue"}) + "\n", encoding="utf-8")
            append_inbox_entry(key, {"type": "remote_item", "model": "[Delta] Antigravity: try edge case"})
            prompt_res = handle_hook({**base, "hook_event_name": "UserPromptSubmit", "prompt": "Continue"})
            self.assertIn("try edge case", prompt_res["hookSpecificOutput"]["additionalContext"])

            from delta_bridge.state import load_session

            sess = load_session(key)
            assert sess is not None and sess.active_turn_seq is not None
            stale_seq = sess.active_turn_seq
            update_session(key, lambda s: s.fenced_turns.append(stale_seq))
            pre_res = handle_hook({**base, "hook_event_name": "PreToolUse"})
            self.assertNotEqual(pre_res.get("decision"), "block")

            reloaded = load_session(key)
            assert reloaded is not None
            self.assertIsNone(reloaded.active_turn_seq)
            self.assertNotIn(stale_seq, reloaded.fenced_turns)

            handle_hook({**base, "hook_event_name": "SessionEnd"})
            final_sess = load_session(key)
            assert final_sess is not None
            self.assertIsNone(final_sess.active_turn_seq)


if __name__ == "__main__":
    unittest.main()
