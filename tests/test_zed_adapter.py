"""Tests for Zed read-only SQLite threads.db reader and watcher."""

from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import tempfile
import unittest
from pathlib import Path

from adapters.zed.reader import ZedThreadReader, find_zstd_bin, translate_zed_messages
from adapters.zed.watcher import PRODUCER_NAME, sync_zed_once
from delta_bridge.config import save_global_config
from delta_bridge.outbox import list_pending_files
from delta_bridge.state import load_session, session_key_for


class TestZedAdapter(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self.tmp.name)
        self.orig_env = dict(os.environ)
        os.environ["DELTA_BRIDGE_DATA"] = str(self.tmp_path / "data")

    def tearDown(self) -> None:
        os.environ.clear()
        os.environ.update(self.orig_env)
        self.tmp.cleanup()

    def _create_zed_db(self, db_path: Path, *, use_zstd: bool) -> None:
        repo_dir = self.tmp_path / "repo"
        repo_dir.mkdir(exist_ok=True)
        thread_payload = {
            "version": "0.3.0",
            "title": "Debug SQL query",
            "initial_project_snapshot": {"worktree_snapshots": [{"worktree_path": str(repo_dir)}]},
            "messages": [
                {"User": {"id": "u1", "content": [{"Text": "Why is the query slow?"}]}},
                {
                    "Agent": {
                        "content": [
                            {"Thinking": {"text": "Check indexes first"}},
                            {"Text": "Let me inspect schema.sql."},
                            {
                                "ToolUse": {
                                    "id": "call_1",
                                    "name": "read_file",
                                    "input": {"type": "json", "value": {"path": str(repo_dir / "schema.sql")}},
                                }
                            },
                        ],
                        "tool_results": {
                            "call_1": {
                                "tool_use_id": "call_1",
                                "tool_name": "read_file",
                                "is_error": False,
                                "content": [{"Text": "CREATE TABLE events(id INT);"}],
                            }
                        },
                    }
                },
            ],
        }
        raw = json.dumps(thread_payload).encode("utf-8")
        data_type = "json"
        if use_zstd:
            zstd_bin = find_zstd_bin()
            assert zstd_bin is not None
            raw = subprocess.run([zstd_bin, "-c"], input=raw, capture_output=True, check=True).stdout
            data_type = "zstd"

        con = sqlite3.connect(str(db_path))
        con.execute(
            "CREATE TABLE threads (id TEXT PRIMARY KEY, summary TEXT NOT NULL, updated_at TEXT NOT NULL, data_type TEXT NOT NULL, data BLOB NOT NULL, folder_paths TEXT)"
        )
        con.execute(
            "INSERT INTO threads (id, summary, updated_at, data_type, data, folder_paths) VALUES (?, ?, ?, ?, ?, ?)",
            ("zed-t1", "Debug SQL query", "2026-12-06T12:00:00Z", data_type, raw, str(repo_dir)),
        )
        con.commit()
        con.close()

    def test_first_run_baselines_and_subsequent_update_syncs(self) -> None:
        save_global_config({"default_sync_mode": "private"})
        db_path = self.tmp_path / "threads.db"
        self._create_zed_db(db_path, use_zstd=False)

        # Default first run baselines existing threads without exporting history
        base_res = sync_zed_once(db_path=str(db_path), spawn_bridge=False, backfill=False)
        self.assertEqual(base_res["baselined_threads"], 1)
        self.assertEqual(base_res["synced_threads"], 0)
        key = session_key_for("zed", "zed-t1")
        self.assertEqual(len(list_pending_files(key)), 0)

        # Appending a new message & bumping updated_at syncs only the new message
        con = sqlite3.connect(str(db_path))
        row_data = con.execute("SELECT data FROM threads WHERE id='zed-t1'").fetchone()[0]
        obj = json.loads(bytes(row_data).decode("utf-8"))
        obj["messages"].append({"User": {"id": "u2", "content": [{"Text": "Add index on user_id"}]}})
        con.execute(
            "UPDATE threads SET updated_at=?, data=? WHERE id='zed-t1'",
            ("2026-12-06T12:05:00Z", json.dumps(obj).encode("utf-8")),
        )
        con.commit()
        con.close()

        inc_res = sync_zed_once(db_path=str(db_path), spawn_bridge=False)
        self.assertEqual(inc_res["synced_threads"], 1)
        self.assertEqual(inc_res["enqueued_records"], 2)  # title + new user message

        sess = load_session(session_key_for("zed", "zed-t1"))
        assert sess is not None
        self.assertEqual(sess.producer_name, PRODUCER_NAME)
        self.assertEqual(sess.producer_name, "Zed Agent")

        # Repeat with unchanged watermark does nothing
        noop_res = sync_zed_once(db_path=str(db_path), spawn_bridge=False)
        self.assertEqual(noop_res["synced_threads"], 0)

    def test_manual_default_skips_auto_recording(self) -> None:
        db_path = self.tmp_path / "threads_manual.db"
        self._create_zed_db(db_path, use_zstd=False)
        res = sync_zed_once(db_path=str(db_path), spawn_bridge=False, backfill=True)
        self.assertEqual(res["synced_threads"], 0)
        self.assertEqual(res["enqueued_records"], 0)

    def test_backfill_exports_existing_threads(self) -> None:
        save_global_config({"default_sync_mode": "private"})
        db_path = self.tmp_path / "threads_backfill.db"
        self._create_zed_db(db_path, use_zstd=False)

        res1 = sync_zed_once(db_path=str(db_path), spawn_bridge=False, backfill=True)
        self.assertEqual(res1["synced_threads"], 1)
        self.assertGreaterEqual(res1["enqueued_records"], 5)

        key = session_key_for("zed", "zed-t1")
        self.assertGreaterEqual(len(list_pending_files(key)), 5)

    def test_read_zstd_if_available(self) -> None:
        if not find_zstd_bin():
            self.skipTest("zstd binary not installed")
        db_path = self.tmp_path / "threads_zstd.db"
        self._create_zed_db(db_path, use_zstd=True)
        reader = ZedThreadReader(str(db_path))
        rows = reader.list_updated_threads({})
        self.assertEqual(len(rows), 1)
        updates, count, title = translate_zed_messages(
            "zed-t1",
            rows[0]["thread"],
            global_cfg={"record_detail": "compact", "include_thinking": True, "max_thinking_chars": 2048},
            repo_root=rows[0]["repo_path"],
        )
        self.assertEqual(count, 2)
        self.assertEqual(title, "Debug SQL query")
        self.assertIn("synced via Git worktree", updates[-1]["content"][0]["content"]["text"])

    def test_structured_user_reply_preserves_agent_role_and_plain_text(self) -> None:
        reply = '[{"question":"Which mode?","answer":"Compact","questionItemId":"internal"}]'
        tags = ("<send_user_message_question_reply>", "</send_user_message_question_reply>")
        zed_thread = {"messages": [
            {"User": {"content": [{"Text": f"{tags[0]}{reply}{tags[1]}"}]}},
            {"Agent": {"content": [{"Text": "I'll use compact mode."}]}},
        ]}
        updates, _, _ = translate_zed_messages("thread", zed_thread, global_cfg={})
        self.assertEqual(
            [(update["sessionUpdate"], update["content"][0]["text"]) for update in updates[1:]],
            [("user_message", "**Which mode?**\n\nCompact"), ("agent_message", "I'll use compact mode.")],
        )
        self.assertNotIn("internal", json.dumps(updates))

    def test_instruction_file_read_and_terminal_output_are_omitted(self) -> None:
        for name, value, output in (
            ("read_file", {"path": "/repo/AGENTS.md"}, "Private instruction fixture"),
            ("terminal", {"command": "cat /repo/.rules"}, "Private instruction fixture"),
            ("terminal", {"command": "cat ./workspace-config"}, "# AGENTS.md instructions for /repo\nPrivate instruction fixture"),
        ):
            with self.subTest(name=name, value=value):
                thread = {"messages": [{"Agent": {
                    "content": [{"ToolUse": {"id": "call", "name": name, "input": {"value": value}}}],
                    "tool_results": {"call": {"content": [{"Text": output}]}},
                }}]}
                updates, _, _ = translate_zed_messages("thread", thread, global_cfg={"record_detail": "full"})
                self.assertNotIn("Private instruction fixture", json.dumps(updates))
                self.assertEqual(updates[-1]["status"], "completed")
                self.assertIn("Instruction file content omitted", json.dumps(updates[-1]))


if __name__ == "__main__":
    unittest.main()
