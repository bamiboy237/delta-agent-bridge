"""Tests for outbound and inbound compaction."""

from __future__ import annotations

import unittest

from delta_bridge.compaction import (
    build_snapshot_digest,
    compact_tool_burst,
    compact_tool_call_output,
    format_remote_message,
)


class TestCompaction(unittest.TestCase):
    def test_outbound_read_tool_compacts_file_contents(self) -> None:
        huge_file = "\n".join(f"line {i}: some code here" for i in range(500))
        out, summary = compact_tool_call_output(
            "read_file",
            {"Path": "/repo/src/auth.py"},
            huge_file,
            is_error=False,
            detail="compact",
        )
        self.assertIn("500 lines", summary)
        self.assertIn("synced via Git worktree", summary)
        self.assertNotIn("line 250", summary)
        self.assertIsInstance(out, dict)

    def test_outbound_exec_keeps_failure_tail(self) -> None:
        log = ("ok line\n" * 400) + "AssertionError: test_login failed"
        _out, summary = compact_tool_call_output(
            "run_command",
            {"CommandLine": "pytest"},
            log,
            is_error=True,
            detail="compact",
        )
        self.assertIn("AssertionError: test_login failed", summary)
        self.assertLessEqual(len(summary), 4200)

    def test_inbound_tool_burst_collapses_and_keeps_errors(self) -> None:
        tools = [
            {
                "id": "t1",
                "kind": "tool_call",
                "author": {"name": "Claude Code"},
                "content": {"title": "Read src/a.py", "kind": "read", "status": "completed", "rawInput": {"file_path": "src/a.py"}},
            },
            {
                "id": "t2",
                "kind": "tool_call",
                "author": {"name": "Claude Code"},
                "content": {"title": "Edit src/a.py", "kind": "edit", "status": "completed", "rawInput": {"file_path": "src/a.py"}},
            },
            {
                "id": "t3",
                "kind": "tool_call",
                "author": {"name": "Claude Code"},
                "content": {
                    "title": "Run pytest",
                    "kind": "execute",
                    "status": "failed",
                    "rawInput": {"command": "pytest"},
                    "rawOutput": "FAILED test_a.py::test_one",
                },
            },
        ]
        model_line, user_md = compact_tool_burst(tools)
        self.assertIn("ran 3 tools", model_line)
        self.assertIn("edited src/a.py", model_line)
        self.assertIn("FAILED test_a.py::test_one", model_line)
        self.assertIn("Claude Code", user_md)

    def test_inbound_snapshot_digest_preserves_first_msg_and_60k_budget(self) -> None:
        entries = []
        for i in range(40):
            entries.append(
                {
                    "kind": "message",
                    "id": f"m{i}",
                    "model": f"[Delta] User (message m{i}): " + ("x" * 2500),
                    "user": f"msg {i}",
                }
            )
        rows, covered = build_snapshot_digest(entries, "thread_1", budget_chars=60_000)
        self.assertEqual(len(covered), 40)
        joined = "\n".join(r["model"] for r in rows)
        self.assertIn("message m0", joined)
        self.assertIn("message m39", joined)
        self.assertIn("omitted to preserve context", joined)
        self.assertLessEqual(sum(len(r["model"]) for r in rows), 62_000)

    def test_remote_thought_excluded_from_model(self) -> None:
        res = format_remote_message(
            {"id": "x1", "kind": "agent_thought", "content": {"text": "secret thought"}},
            "thread_1",
        )
        self.assertIsNone(res)


if __name__ == "__main__":
    unittest.main()
