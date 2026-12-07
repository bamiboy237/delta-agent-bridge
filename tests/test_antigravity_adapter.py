"""Tests for Antigravity translator and lifecycle hooks."""

from __future__ import annotations

import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from adapters.antigravity.hooks import handle_hook
from adapters.antigravity.translator import extract_user_prompt, translate_transcript_delta
from delta_bridge.config import save_repo_policy
from delta_bridge.outbox import list_pending_files
from delta_bridge.state import append_inbox_entry, load_session, session_key_for, update_session
from tests.fakes import install_fake_delta


class TestAntigravityAdapter(unittest.TestCase):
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

    def test_extract_user_prompt_and_skip_system_echo(self) -> None:
        raw = "<USER_REQUEST>\nFix auth bug\n</USER_REQUEST>\n<ADDITIONAL_METADATA>ignored</ADDITIONAL_METADATA>"
        self.assertEqual(extract_user_prompt(raw), "Fix auth bug")

        transcript = self.tmp_path / "transcript.jsonl"
        rows = [
            {"step_index": 0, "source": "USER_EXPLICIT", "type": "USER_INPUT", "content": raw},
            {"step_index": 1, "source": "SYSTEM_SDK", "type": "SYSTEM_MESSAGE", "content": "<!-- delta-remote-item -->\n[Delta] Alice: hi"},
            {
                "step_index": 2,
                "source": "MODEL",
                "type": "PLANNER_RESPONSE",
                "thinking": "checking files",
                "content": "Looking at auth.py",
                "tool_calls": [{"id": "tc1", "name": "read_file", "args": {"Path": "/repo/auth.py"}}],
            },
            {"step_index": 3, "source": "MODEL", "type": "GENERIC", "content": "line 1\nline 2"},
        ]
        transcript.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")

        updates, cursor, title = translate_transcript_delta(
            str(transcript),
            {},
            global_cfg={"record_detail": "compact", "include_thinking": True, "max_thinking_chars": 2048},
            repo_root="/repo",
        )
        self.assertEqual(title, "Fix auth bug")
        kinds = [u["sessionUpdate"] for u in updates]
        self.assertEqual(
            kinds,
            ["session_info_update", "user_message", "agent_thought", "agent_message", "tool_call_update", "tool_call_update"],
        )
        self.assertEqual(updates[-1]["status"], "completed")
        self.assertIn("synced via Git worktree", updates[-1]["content"][0]["content"]["text"])
        self.assertEqual(cursor["last_step_index"], 3)

    def test_question_reply_inside_user_request_keeps_only_question_and_answer(self) -> None:
        transcript = self.tmp_path / "question.jsonl"
        answer = json.dumps([{"question": "Which editor?", "answer": "Zed", "questionItemId": "internal"}])
        reply = f"<send_user_message_question_reply>{answer}</send_user_message_question_reply>"
        row = {
            "source": "USER_EXPLICIT",
            "type": "USER_INPUT",
            "content": f"<USER_REQUEST>{reply}</USER_REQUEST><ADDITIONAL_METADATA>internal</ADDITIONAL_METADATA>",
        }
        transcript.write_text(json.dumps(row) + "\n", encoding="utf-8")
        updates, _, _ = translate_transcript_delta(str(transcript), {}, global_cfg={})
        self.assertEqual(updates[-1]["content"][0]["text"], "**Which editor?**\n\nZed")
        self.assertNotIn("internal", json.dumps(updates))

    def test_hooks_cache_safe_and_supersession_and_subagent(self) -> None:
        repo = self.tmp_path / "repo"
        repo.mkdir()
        subprocess.run(["git", "-C", str(repo), "init", "-q"], check=True)
        transcript = repo / "transcript.jsonl"
        transcript.write_text("", encoding="utf-8")
        conv_id = "conv-ag-1"
        common = {
            "conversationId": conv_id,
            "cwd": str(repo),
            "transcriptPath": str(transcript),
        }

        with patch("adapters.antigravity.hooks.ensure_bridge_running", return_value=None) as spawn_mock:
            # Default global sync_mode is manual -> SessionStart does not auto-spawn bridge
            manual_out = handle_hook({**common, "hookEventName": "SessionStart"})
            self.assertIn("session_id: conv-ag-1", manual_out["injectSteps"][0]["systemMessage"]["systemMessage"])
            spawn_mock.assert_not_called()

            # Configure repo policy to private -> SessionStart spawns bridge and records turns
            save_repo_policy(str(repo), sync_mode="private")
            start_out = handle_hook({**common, "hookEventName": "SessionStart"})
            self.assertIn("session_id: conv-ag-1", start_out["injectSteps"][0]["systemMessage"]["systemMessage"])
            spawn_mock.assert_called()

            # Empty inbox -> PreInvocation returns {} (cache-safe)
            pre_empty = handle_hook({**common, "hookEventName": "PreInvocation"})
            self.assertEqual(pre_empty, {})

            # Queued remote inbox item -> PreInvocation returns user_markdown + model text
            key = session_key_for("antigravity", conv_id)
            append_inbox_entry(
                key,
                {"type": "remote_item", "model": "[Delta] Bob: please check tests", "user_markdown": "**Bob**: please check tests"},
            )
            pre_with_msg = handle_hook({**common, "hookEventName": "PreInvocation"})
            sys_step = pre_with_msg["injectSteps"][0]["systemMessage"]
            self.assertIn("[Delta] Bob: please check tests", sys_step["systemMessage"])
            self.assertEqual(sys_step["metadata"]["user_markdown"], "**Bob**: please check tests")

            # Add user + planner + invoke_subagent steps
            transcript.write_text(
                "\n".join(
                    [
                        json.dumps({"step_index": 0, "source": "USER_EXPLICIT", "type": "USER_INPUT", "content": "<USER_REQUEST>Run check</USER_REQUEST>"}),
                        json.dumps({"step_index": 1, "source": "MODEL", "type": "PLANNER_RESPONSE", "content": "Spawning helper"}),
                        json.dumps({"step_index": 2, "source": "MODEL", "type": "GENERIC", "content": json.dumps({"conversationId": "sub-conv-99"})}),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            handle_hook(
                {
                    **common,
                    "hookEventName": "PostToolUse",
                    "toolCall": {"id": "tc_sub", "name": "invoke_subagent", "args": {"Role": "Tester", "Prompt": "Run pytest"}},
                }
            )
            from delta_bridge.state import lookup_child_mapping

            child = lookup_child_mapping("sub-conv-99")
            self.assertIsNotNone(child)
            self.assertEqual(child["role"], "Tester")  # type: ignore[index]

            # Mark active turn superseded -> soft handoff clears stale turn instead of denying/terminating
            sess = load_session(key)
            self.assertIsNotNone(sess)
            assert sess is not None and sess.active_turn_seq is not None
            stale_seq = sess.active_turn_seq
            update_session(key, lambda s: s.superseded_turns.append(stale_seq))

            pre_tool = handle_hook({**common, "hookEventName": "PreToolUse", "toolCall": {"id": "tc2", "name": "run_command", "args": {}}})
            self.assertNotEqual(pre_tool.get("decision"), "deny")

            reloaded = load_session(key)
            assert reloaded is not None
            self.assertIsNone(reloaded.active_turn_seq)
            self.assertNotIn(stale_seq, reloaded.superseded_turns)

            pre_inv = handle_hook({**common, "hookEventName": "PreInvocation"})
            self.assertNotIn("terminationBehavior", pre_inv)

            # Subsequent planner output opens a fresh turn automatically
            transcript.write_text(
                transcript.read_text(encoding="utf-8")
                + json.dumps({"step_index": 3, "source": "MODEL", "type": "PLANNER_RESPONSE", "content": "Continuing smoothly"})
                + "\n",
                encoding="utf-8",
            )
            handle_hook({**common, "hookEventName": "PostInvocation"})
            resumed = load_session(key)
            assert resumed is not None and resumed.active_turn_seq is not None
            self.assertGreater(resumed.active_turn_seq, stale_seq)

            # Fenced turn on PostInvocation also uses soft handoff (never terminates)
            fenced_seq = resumed.active_turn_seq
            update_session(key, lambda s: s.fenced_turns.append(fenced_seq))
            post_inv = handle_hook({**common, "hookEventName": "PostInvocation"})
            self.assertEqual(post_inv, {})
            after_fence = load_session(key)
            assert after_fence is not None
            self.assertIsNone(after_fence.active_turn_seq)
            self.assertNotIn(fenced_seq, after_fence.fenced_turns)

            # Stop on clean session
            self.assertGreater(len(list_pending_files(key)), 0)

    def test_hooks_json_omits_pre_tool_use_and_matches_schema(self) -> None:
        hooks_path = Path(__file__).resolve().parent.parent / "hooks.json"
        data = json.loads(hooks_path.read_text(encoding="utf-8"))
        spec = data["delta-bridge"]
        self.assertNotIn("PreToolUse", spec)
        for flat_event in ("SessionStart", "PreInvocation", "PostInvocation", "Stop"):
            self.assertIn(flat_event, spec)
            self.assertIsInstance(spec[flat_event], list)
            self.assertIn("command", spec[flat_event][0])
        self.assertIn("PostToolUse", spec)
        self.assertIn("matcher", spec["PostToolUse"][0])
        self.assertIn("hooks", spec["PostToolUse"][0])


if __name__ == "__main__":
    unittest.main()
