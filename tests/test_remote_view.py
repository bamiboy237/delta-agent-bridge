"""Tests for delta_bridge.remote_view."""

from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path

from delta_bridge.remote_view import RemoteView
from delta_bridge.state import drain_inbox, get_or_create_session


class TestRemoteView(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self.tmp.name)
        self.orig_env = dict(os.environ)
        os.environ["DELTA_BRIDGE_DATA"] = str(self.tmp_path / "data")
        self.sess = get_or_create_session(
            source="antigravity",
            producer_name="Antigravity",
            external_id="conv-rv",
        )

    def tearDown(self) -> None:
        os.environ.clear()
        os.environ.update(self.orig_env)
        self.tmp.cleanup()

    def test_snapshot_dedup_across_reconnect_and_supersession(self) -> None:
        rv = RemoteView(self.sess.session_key, "thread_9")
        frames = [
            {"type": "ready"},
            {
                "type": "item",
                "item": {
                    "id": "i1",
                    "kind": "user_message",
                    "author": {"name": "Alice"},
                    "content": {"text": "Fix the login bug"},
                },
            },
            {
                "type": "item",
                "item": {
                    "id": "i2",
                    "kind": "tool_call",
                    "author": {"name": "Claude Code"},
                    "content": {"title": "Read auth.py", "kind": "read", "status": "completed", "rawInput": {"file_path": "auth.py"}},
                },
            },
            {
                "type": "comment",
                "comment": {
                    "id": "c1",
                    "chain": "c1",
                    "after_id": None,
                    "author": {"name": "Alice"},
                    "text": "Check line 42",
                    "target": {"kind": "file", "path": "auth.py", "regions": [{"first_line": 40, "last_line": 44}]},
                },
            },
            {"type": "live"},
        ]
        for f in frames:
            rv.handle_frame(f)
        count = rv.flush_to_inbox()
        self.assertGreaterEqual(count, 2)
        inbox = drain_inbox(self.sess.session_key)
        combined = "\n".join(e["model"] for e in inbox)
        self.assertIn("Fix the login bug", combined)
        self.assertIn("Check line 42", combined)

        # Reconnect with identical snapshot should emit zero duplicate items
        rv2 = RemoteView(self.sess.session_key, "thread_9")
        for f in frames:
            rv2.handle_frame(f)
        self.assertEqual(rv2.flush_to_inbox(), 0)
        self.assertEqual(drain_inbox(self.sess.session_key), [])

        # Supersession frame
        res = rv2.handle_frame({"type": "producer.turn", "turn": {"state": "superseded", "turn_sequence": 4}})
        self.assertEqual(res["superseded_turn"], 4)


if __name__ == "__main__":
    unittest.main()
