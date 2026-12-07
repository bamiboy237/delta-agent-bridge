"""Tests for delta_bridge.cli."""

from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path

from delta_bridge.cli import (
    DeltaCliError,
    DeltaError,
    append_direct_message,
    check_contract,
    extract_next_sequence,
    org_list,
    org_switch,
    thread_create,
)
from tests.fakes import install_fake_delta


class TestCli(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self.tmp.name)
        self.orig_env = dict(os.environ)

    def tearDown(self) -> None:
        os.environ.clear()
        os.environ.update(self.orig_env)
        self.tmp.cleanup()

    def test_contract_compatible(self) -> None:
        delta_bin, state_path = install_fake_delta(self.tmp_path)
        os.environ["DELTA_BIN"] = str(delta_bin)
        os.environ["FAKE_DELTA_STATE"] = str(state_path)
        res = check_contract()
        self.assertEqual(res, {"min": 8, "max": 13})

    def test_contract_too_old_raises(self) -> None:
        delta_bin, state_path = install_fake_delta(
            self.tmp_path,
            {
                "contract": {"operation": "contract", "min": 1, "max": 7},
                "orgs": [],
                "threads": {},
                "worktrees": [],
                "append_mode": "ok",
                "watch_frames": [],
                "calls": [],
            },
        )
        os.environ["DELTA_BIN"] = str(delta_bin)
        os.environ["FAKE_DELTA_STATE"] = str(state_path)
        with self.assertRaises(DeltaError):
            check_contract()

    def test_org_list_and_switch(self) -> None:
        delta_bin, state_path = install_fake_delta(
            self.tmp_path,
            {
                "contract": {"operation": "contract", "min": 8, "max": 13},
                "orgs": [
                    {"id": "org_1", "name": "Org 1", "current": True},
                    {"id": "org_2", "name": "Org 2", "current": False},
                ],
                "threads": {},
                "worktrees": [],
                "append_mode": "ok",
                "watch_frames": [],
                "calls": [],
            },
        )
        os.environ["DELTA_BIN"] = str(delta_bin)
        os.environ["FAKE_DELTA_STATE"] = str(state_path)
        orgs = org_list()
        self.assertEqual(len(orgs), 2)
        org_switch("org_2")
        orgs_after = org_list()
        cur = [o["id"] for o in orgs_after if o.get("current")]
        self.assertEqual(cur, ["org_2"])

    def test_structured_cli_error(self) -> None:
        delta_bin, state_path = install_fake_delta(
            self.tmp_path,
            {
                "contract": {"operation": "contract", "min": 8, "max": 13},
                "orgs": [],
                "threads": {},
                "worktrees": [],
                "append_mode": "retryable_error",
                "watch_frames": [],
                "calls": [],
            },
        )
        os.environ["DELTA_BIN"] = str(delta_bin)
        os.environ["FAKE_DELTA_STATE"] = str(state_path)
        created = thread_create(source="antigravity", external_id="s1")
        self.assertTrue(created["thread_id"].startswith("thread_"))
        from delta_bridge.cli import thread_append

        with self.assertRaises(DeltaCliError) as ctx:
            thread_append(
                created["thread_id"],
                source="antigravity",
                external_id="s1",
                producer_name="Antigravity",
                jsonl_payload='{"schemaVersion":1,"sequence":1,"update":{"sessionUpdate":"user_message","messageId":"m1","content":[{"type":"text","text":"hi"}]}}\n',
            )
        self.assertTrue(ctx.exception.retryable)
        self.assertEqual(ctx.exception.retry_after_ms, 10)

    def test_extract_next_sequence(self) -> None:
        self.assertEqual(extract_next_sequence({"producer": {"next_sequence": 939}}), 939)
        self.assertEqual(extract_next_sequence({"next_sequence": 12}), 12)
        self.assertEqual(extract_next_sequence({"producer": {"next_sequence": 0}}), 1)
        self.assertEqual(extract_next_sequence({}), 1)
        self.assertEqual(extract_next_sequence(None), 1)

    def test_append_direct_message_wraps_agent_in_fresh_turn(self) -> None:
        delta_bin, state_path = install_fake_delta(self.tmp_path)
        os.environ["DELTA_BIN"] = str(delta_bin)
        os.environ["FAKE_DELTA_STATE"] = str(state_path)
        created = thread_create(source="antigravity", external_id="s_direct")
        tid = created["thread_id"]

        agent_res = append_direct_message(
            tid,
            source="antigravity",
            external_id="s_direct",
            producer_name="Antigravity",
            text="Hello from fresh turn",
            role="agent",
        )
        self.assertEqual(agent_res["turn_sequence"], 1)
        self.assertEqual(agent_res["sequence"], 2)
        self.assertEqual(agent_res["next_sequence"], 4)

        fake_st = json.loads(state_path.read_text(encoding="utf-8"))
        recs = fake_st["threads"]["antigravity:s_direct"]["records"]
        self.assertEqual([r["sequence"] for r in recs], [1, 2, 3])
        self.assertEqual([r["turnSequence"] for r in recs], [1, 1, 1])
        self.assertEqual([r["update"]["sessionUpdate"] for r in recs], ["state_update", "agent_message", "state_update"])
        self.assertEqual(recs[0]["update"]["state"], "running")
        self.assertEqual(recs[2]["update"]["state"], "idle")

        user_res = append_direct_message(
            tid,
            source="antigravity",
            external_id="s_direct",
            producer_name="Antigravity",
            text="User note",
            role="user",
        )
        self.assertEqual(user_res["sequence"], 4)
        self.assertIsNone(user_res["turn_sequence"])
        self.assertEqual(user_res["next_sequence"], 5)


if __name__ == "__main__":
    unittest.main()
