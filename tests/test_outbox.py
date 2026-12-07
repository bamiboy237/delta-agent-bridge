"""Tests for delta_bridge.outbox."""

from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path

from delta_bridge.outbox import (
    delete_confirmed_files,
    enqueue_turn_start,
    enqueue_update,
    list_pending_files,
    pack_batch,
    parse_append_receipts,
)
from delta_bridge.state import get_or_create_session, load_session


class TestOutbox(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self.tmp.name)
        self.orig_env = dict(os.environ)
        os.environ["DELTA_BRIDGE_DATA"] = str(self.tmp_path / "data")
        self.sess = get_or_create_session(
            source="antigravity",
            producer_name="Antigravity",
            external_id="conv-1",
        )

    def tearDown(self) -> None:
        os.environ.clear()
        os.environ.update(self.orig_env)
        self.tmp.cleanup()

    def test_monotonic_enqueue_and_turn_start(self) -> None:
        s1 = enqueue_update(
            self.sess.session_key,
            {"sessionUpdate": "user_message", "messageId": "m1", "content": [{"type": "text", "text": "hello"}]},
        )
        t_seq = enqueue_turn_start(self.sess.session_key)
        s3 = enqueue_update(
            self.sess.session_key,
            {"sessionUpdate": "agent_message", "messageId": "m2", "content": [{"type": "text", "text": "world"}]},
            turn_sequence=t_seq,
        )
        self.assertEqual((s1, t_seq, s3), (1, 2, 3))
        latest = load_session(self.sess.session_key)
        self.assertIsNotNone(latest)
        self.assertEqual(latest.active_turn_seq, 2)  # type: ignore[union-attr]

        pending = list_pending_files(self.sess.session_key)
        self.assertEqual([seq for seq, _ in pending], [1, 2, 3])
        payload, recs, files = pack_batch(pending)
        self.assertEqual(len(recs), 3)
        self.assertEqual(recs[1]["turnSequence"], 2)

        # Simulate partial receipt confirmation + fenced turn on seq 3
        receipts = "\n".join(
            [
                json.dumps({"thread_id": "t1", "sequence": 1, "turn_sequence": None, "disposition": "recorded"}),
                json.dumps({"thread_id": "t1", "sequence": 2, "turn_sequence": 2, "disposition": "duplicate"}),
                json.dumps({"thread_id": "t1", "sequence": 3, "turn_sequence": 2, "disposition": "fenced"}),
            ]
        )
        confirmed, fenced = parse_append_receipts(receipts, "t1", recs)
        self.assertEqual(confirmed, 3)
        self.assertEqual(fenced, [2])
        delete_confirmed_files(files[:confirmed])
        self.assertEqual(list_pending_files(self.sess.session_key), [])


if __name__ == "__main__":
    unittest.main()
